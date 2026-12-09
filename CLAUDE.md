# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Purpose

A proof of concept for event-driven communication between .NET services on AWS,
in an airline booking domain: the booking API saves each event to an outbox
table, a relay publishes it to an SNS topic, and each consumer reads its own SQS
queue with retries and a dead-letter queue.
Everything runs locally: MySQL and the AWS Emulator in Docker, the .NET apps from
the IDE or `dotnet run`. No AWS account is used. The design should carry over to
real AWS with configuration changes only.

## Public repository: keep it generic

This repo is public. Use generic airline terms (booking, PNR, flight, payment),
but never add a real airline, company, product, system or people name, internal
hostnames, AWS account IDs or real ARNs, or text copied from internal documents.
Before committing, search the diff for anything that looks internal.

## Commands

```powershell
docker compose up -d                      # MySQL + AWS Emulator, project "event-driven-messaging-poc"
docker compose down                       # stop; add -v to also wipe MySQL data
dotnet build EventDriven.Messaging.Poc.slnx
dotnet run --project src/Booking.Api      # http://localhost:5000
dotnet run --project src/Notifications.Worker
dotnet run --project src/Reporting.Worker
dotnet test --solution EventDriven.Messaging.Poc.slnx  # all tests; needs Docker (Testcontainers MySQL)
dotnet test --project tests/Messaging.Tests --filter-class Messaging.Tests.EventConsumerTests
```

Each app reads `appsettings.Development.json` (MySQL, emulator settings), so run
it with its launch profile, as above, not `--no-launch-profile`. Restart the
apps after restarting the emulator: its keys and CA change on every start.

Tests are xUnit v3 on Microsoft Testing Platform (`global.json` opts
`dotnet test` into it, so filters are `--filter-class`, `--filter-method`, not
`--filter`). They start their own `mysql:8.4` container (one per run, a fresh
database per test class) and replace SNS/SQS with NSubstitute stand-ins, so
they need Docker but not the AWS Emulator. `Messaging` exposes internals to the
test projects (`InternalsVisibleTo`); the API tests link
`tests/Messaging.Tests/MySqlFixture.cs`. Some tests wait out real delays
(handler timeout, relay backoff), so a full run takes about a minute.

## Local infrastructure (`docker-compose.yml`)

- **MySQL 8.4** on `127.0.0.1:3310`, user `poc` / `poc`. `docker/mysql/init/`
  creates one database per service: `booking`, `notifications`, `reporting`. The
  init script runs only when the `mysql-data` volume is empty.
- **AWS Emulator** (AWS's official emulator; no prebuilt image, so it is built
  from `docker/aws-emulator/Dockerfile`) on `https://127.0.0.1:9297`, one endpoint
  for every service, account `000000000000`, region `us-east-1`.
  - State is in memory only: a container restart starts empty, so the apps must
    create their topics, queues and policies at startup.
  - Requests must be SigV4-signed with keys the emulator regenerates on every
    start. It writes them, the config and its CA certificate to
    `.aws-emulator/9297/` (git-ignored). Apps must read these at startup, never
    hard-code them, and must trust that CA rather than disable TLS checks.
  - It enforces SQS queue policies like real AWS: an SNS subscription delivers
    nothing until the queue policy allows `sqs:SendMessage` from
    `sns.amazonaws.com` for that topic ARN (the emulator log says "notification
    is withheld").
  - Verified working: SNS to SQS fan-out (raw and enveloped), redrive to a DLQ
    after `maxReceiveCount`, moving messages back with `StartMessageMoveTask`,
    and `DelaySeconds`.

## Architecture

Projects are in `src/`, tests in `tests/`. `Directory.Build.props`
sets the target framework, nullable and implicit usings for all of them;
`Directory.Packages.props` holds every package version (central package
management), so a `PackageReference` has no `Version`.

| Project | Role |
|---|---|
| `Contracts` | Event records shared by every service; `[EventType]` sets each one's wire name. No dependencies. |
| `Messaging` | Shared library, one folder (and namespace) per feature: `Outbox/` (outbox and relay), `Consumers/` (SQS consumer, idempotency), `CloudEvents/`, `Aws/` (clients, emulator handling, local provisioning), `Sql/` (table scripts). `MessagingSetup` (registration) and `Topology` (names and settings) are the entry points at the root. |
| `Booking.Api` | `POST /v1/bookings/{pnr}/confirmation` raises `BookingConfirmed` through the outbox. Stores no booking data. |
| `Notifications.Worker` | Consumer standing in for the itinerary sender. Logs only. |
| `Reporting.Worker` | Consumer standing in for reporting. Logs only; has the failure demo switch. |

Dependencies are production-safe on purpose: the official AWS SDK (SNS, SQS),
`MySqlConnector` with plain SQL, and Microsoft.Extensions. Wolverine was tried
first and dropped; see "Findings" below.

### Producer: outbox (no data loss once the API returns 202)

- `EventOutbox.RaiseAsync` inserts the CloudEvent into `outbox_events` and
  returns; the API answers 202 even while SNS is down. Only a MySQL failure
  returns 503 (nothing saved, the caller retries). A real service passes its own
  `MySqlTransaction` so the event commits with its business change.
- The event ID is a UUIDv5 of type + business key (the PNR), so a repeated call
  saves nothing new (`INSERT IGNORE`) and a republished event keeps its ID.
- `OutboxRelay` publishes pending rows (`FOR UPDATE SKIP LOCKED`, safe with
  several instances), retrying each with backoff 1, 2, 4 ... capped at 60 s,
  forever; an event unpublished after 5 minutes is logged as an error (alert
  hook). Sent rows are deleted after 7 days.

### Consumers: retry, dead-letter queue, idempotency

- `EventConsumer` long-polls its queue and deletes a message only after the
  handler succeeds. On failure it sets the message's visibility to 4, 8, 16,
  32 s; on the 5th delivery SQS redrive (`maxReceiveCount` 5) moves the original
  message to `<queue>-dlq` (about 60 s in total). Malformed messages (bad JSON,
  missing required field, wrong type) take the same path. Each attempt has a
  10 s timeout. Replay: `aws sqs start-message-move-task --source-arn <dlq arn>`.
- `processed_events` (consumer's own database) holds handled event IDs with a
  short lease while handling, so duplicates and parallel deliveries are handled
  once. A crash between handling and marking means one more handling
  (at-least-once). IDs are kept 15 days, longer than SQS keeps any message.
- If the consumer's database is down, the consumer pauses receiving until it
  answers (checked every 5 s), so waiting messages keep their deliveries
  instead of ending in the DLQ. Only a message received as the outage starts
  uses one delivery.
- Event data must contain every required field (`RespectRequiredConstructor
  Parameters`, `RespectNullableAnnotations`); unknown fields are ignored, so new
  optional fields are backward compatible.

### Wire format and topology (`src/Messaging/Topology.cs`)

- CloudEvents 1.0 JSON (`id`, `type` such as `booking.confirmed.v1`, `source`,
  `time`, `data` in camelCase), SNS raw delivery.
- Topic `booking-events`; queues `notifications-booking-events` and
  `reporting-booking-events`, each with `-dlq`. Queues and DLQs keep messages
  14 days (the SQS maximum; the default is 4). Each subscription filters on the
  body's `type` and has an SNS redrive policy to the same DLQ, so a DLQ holds
  both events SNS could not deliver and events the consumer could not handle.
  Topics cannot have a DLQ; the outbox covers failed publishes.
- Each consumer owns its queue, DLQ and subscription. In Development with
  `Aws:AutoProvision`, `LocalAwsProvisioner` creates them at startup (and each
  app runs its SQL scripts); on real AWS Terraform and the migration step do.
  Leave `Aws:ServiceUrl`/`EmulatorDirectory` unset there to use the default
  credential chain.

### Failure demo

Set `FailureDemo:FailPnrPrefix` to `FAIL` in
`src/Reporting.Worker/appsettings.Development.json` (reloads live), confirm PNR
`FAIL01` (see `Booking.Api.http`), watch the retries and the DLQ, clear the
setting, then start a move task to replay.

### Findings (verified live, 11 scenarios)

All pass: fan-out; one consumer down; broker paused (202 in ~0.4 s, delivered
5 s after recovery); retry backoff to the DLQ in ~61 s and replay; duplicate
delivery and republish dropped; malformed messages to the DLQ; SNS filter drops
other types; 12 parallel calls per PNR give one event; MySQL down gives 503;
emulator restart with events waiting in the outbox; consumer database down
for 100 s (consumers paused, nothing in the DLQ, all handled after recovery).

Why not Wolverine 6.68 (tried first): its CloudEvents writer dead-lettered
events reloaded from the outbox; unreadable messages were copied to the DLQ but
never deleted (endless loop); its dead-letter replay does not re-send published
events; rolled-back requests left outbox rows that were published on restart;
and the SQS receipt handle is internal, so per-attempt backoff is not possible.

AWS Emulator gaps: SNS `ListTopics` paging fails ("Invalid parameter:
NextToken"), so locally topic ARNs come from `CreateTopic`.

### Still to build

- OpenTelemetry: one trace from the API call to each consumer.
- For production (outside this code):
  - CloudWatch alarms on DLQ depth (`ApproximateNumberOfMessagesVisible` > 0)
    and on the relay's "still unpublished" error. Without the DLQ alarm, dead
    letters expire unseen after 14 days: the one remaining way to lose events.
  - Multi-AZ MySQL with backups: unpublished events live in the outbox.
  - IAM: the API may only publish to its topic; each worker may only read
    its own queue.
  - Raise events in the booking service's own transaction, not from an open
    HTTP endpoint; any HTTP trigger needs authentication.
  - On a repeated event with different data, return 409 instead of silently
    keeping the first version (the event ID depends only on type and PNR).

## Conventions

- .NET 10 (`net10.0`), nullable and implicit usings on (set once in
  `Directory.Build.props`), `Program` class with `Main` (not top-level
  statements).
- Folders match namespaces (`Messaging.Outbox`, `Messaging.Aws`, ...).
- Add a package version to `Directory.Packages.props`, not to a `.csproj`.
- 4-space indentation, UTF-8, final newline (`.editorconfig`).
- Solution file is `.slnx`.
