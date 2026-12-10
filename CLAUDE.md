# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Purpose

A proof of concept for event-driven communication between .NET services on AWS,
in an airline booking domain: the booking API saves each event to an outbox
table, a relay publishes it to an SNS topic, and each consumer reads its own SQS
queue with retries and a dead-letter queue.
Everything runs locally: PostgreSQL and the AWS Emulator in Docker, the .NET apps from
the IDE or `dotnet run`. No AWS account is used. The design should carry over to
real AWS with configuration changes only.

## Public repository: keep it generic

This repo is public. Use generic airline terms (booking, PNR, flight, payment),
but never add a real airline, company, product, system or people name, internal
hostnames, AWS account IDs or real ARNs, or text copied from internal documents.
Before committing, search the diff for anything that looks internal.

## Commands

```powershell
docker compose up -d                      # PostgreSQL + AWS Emulator, project "event-driven-messaging-poc"
docker compose down                       # stop; add -v to also wipe PostgreSQL data
dotnet build EventDriven.Messaging.Poc.slnx
dotnet run --project src/Booking.Api      # http://localhost:5000
dotnet run --project src/Notifications.Worker
dotnet run --project src/Reporting.Worker
dotnet test --solution EventDriven.Messaging.Poc.slnx  # all tests; needs Docker (Testcontainers PostgreSQL)
dotnet test --project tests/Messaging.Tests --filter-class Messaging.Tests.EventConsumerTests
```

Each app reads `appsettings.Development.json` (PostgreSQL, emulator settings), so run
it with its launch profile, as above, not `--no-launch-profile`. Restart the
apps after restarting the emulator: its keys and CA change on every start.

Tests are xUnit v3 on Microsoft Testing Platform (`global.json` opts
`dotnet test` into it, so filters are `--filter-class`, `--filter-method`, not
`--filter`). They start their own `postgres:18-alpine` container (one per run, a fresh
database per test class) and replace SNS/SQS with NSubstitute stand-ins, so
they need Docker but not the AWS Emulator. `Messaging` exposes internals to the
test projects (`InternalsVisibleTo`); the API tests link
`tests/Messaging.Tests/PostgresFixture.cs`. Some tests wait out real delays
(handler timeout, relay backoff), so a full run takes about a minute.

## Local infrastructure (`docker-compose.yml`)

- **PostgreSQL 18** (`postgres:18-alpine`) on `127.0.0.1:5433`, user `poc` /
  `poc` (superuser `postgres` / `postgres`). Version 18 is the newest major
  Aurora PostgreSQL supports (community 19 is out, Aurora does not have it yet),
  so keep local, tests and production on the same major. `docker/postgres/init/`
  creates one database per service, owned by `poc`: `booking`,
  `notifications`, `reporting`. The init script runs only when the
  `postgres-data` volume is empty.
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
| `Contracts` | Event records shared by every service; `[EventType]` sets each one's wire name. `Topics` holds the topic names. No dependencies. |
| `Messaging` | Shared library, one folder (and namespace) per feature: `Outbox/` (outbox and relay), `Consumers/` (SQS consumer, handler map, per-consumer options, idempotency), `CloudEvents/`, `Aws/` (clients, emulator handling, local provisioning), `Sql/` (table scripts). At the root: `MessagingSetup` (registration, `MessagingSchema` for migrations) and `Topology` (settings shared by all services). It holds no topic or queue names. |
| `Booking.Api` | Raises `BookingConfirmed` (`POST /v1/bookings/{pnr}/confirmation`) and `BookingCancelled` (`.../cancellation`) through the outbox, and schedules a delayed `PaymentStatusCheckDue` (`POST /v1/payments/{paymentRef}/status-check`) that it consumes itself, with slower retries. Stores no booking data. |
| `Notifications.Worker` | Consumer standing in for the itinerary sender: both booking events on one queue. Logs only. |
| `Reporting.Worker` | Consumer standing in for reporting: both booking events on one queue. Logs only; has the failure demo switch. |

Dependencies are production-safe on purpose: the official AWS SDK (SNS, SQS),
Npgsql with plain SQL, and Microsoft.Extensions. Wolverine was tried
first and dropped; see "Findings" below.

### Producer: outbox (no data loss once the API returns 202)

- `EventOutbox.RaiseAsync` inserts the CloudEvent into `outbox_events` and
  returns; the API answers 202 even while SNS is down. Only a database failure
  returns 503 (nothing saved, the caller retries). A real service passes its own
  transaction so the event commits with its business change: any
  `NpgsqlTransaction`, directly or from EF Core
  (`Database.CurrentTransaction.GetDbTransaction()`). Tests cover EF Core 10
  with `Npgsql.EntityFrameworkCore.PostgreSQL` 10.x (EF Core 10; its 11.x needs
  EF Core 11).
- `RaiseAsync(..., delay:)` saves the event with a later `due_at`; the relay
  publishes it once due (up to one 5 s poll later). The wait lives in PostgreSQL, so
  it survives restarts and has no 15-minute SQS limit. Used for the payment
  status check.
- Every event gets a new UUIDv7 ID (a booking is confirmed, changed and
  cancelled many times). Retries are recognised by the client's
  `Idempotency-Key` header, which every POST requires: `RaiseAsync(...,
  idempotencyKey: IdempotencyKey.For(key, request))` stores the key and a
  SHA-256 of the request with the row (unique per event type and key). The
  same key again returns the first event (`"isNew": false`); the same key with
  a different request throws `IdempotencyKeyReusedException` (API: 422). Keys
  live as long as the row (7 days after publishing). A republished event
  keeps its ID.
- `OutboxRelay` publishes pending rows (`FOR UPDATE SKIP LOCKED`, safe with
  several instances), retrying each with backoff 1, 2, 4 ... capped at 60 s,
  forever; an event unpublished 5 minutes after it was due is logged as an
  error (alert hook). Sent rows are deleted after 7 days.
- Schema changes to `outbox_events` need a migration on existing databases:
  the scripts are `CREATE TABLE IF NOT EXISTS` only (`due_at` was added this
  way).

### Consumers: retry, dead-letter queue, idempotency

- One queue per service for every event type it handles:
  `AddEventConsumer(queue, h => h.Handle<TEvent, THandler>(topic)...)`.
  `EventConsumer` sends each message to the handler for its `type`, and the
  provisioner subscribes the queue once per topic, filtered to those types.
- `EventConsumer` long-polls its queue and deletes a message only after the
  handler succeeds. On failure it sets the message's visibility to a doubling
  wait; on the last delivery SQS redrive moves the original message to
  `<queue>-dlq`. `ConsumerOptions` (per consumer, checked at startup) sets this:
  defaults 4, 8, 16, 32 s, `MaxReceiveCount` 5 (about 60 s in total), 10 s
  handler timeout, 30 s visibility timeout. The payment check uses 1-minute
  first retry and 6 deliveries in production (configuration). Malformed
  messages (bad JSON, missing required field, type without a handler) take the
  same path. Replay: `aws sqs start-message-move-task --source-arn <dlq arn>`.
- `processed_events` (consumer's own database) holds handled event IDs with a
  short lease while handling, so duplicates and parallel deliveries are handled
  once. A crash between handling and marking means one more handling
  (at-least-once). IDs are kept 15 days, longer than SQS keeps any message.
- Order is not guaranteed. Booking events carry `bookingVersion` (the
  booking's version in the booking service). `EntityVersions`
  (`entity_versions` table, created with every consumer) records the newest
  version per entity; `RecordIfLatestAsync` returns false for an older one.
  Notifications skips stale events (no itinerary after a cancellation);
  Reporting records every event, so it does not use it. Rows not updated for
  15 days are deleted.
- If the consumer's database is down, the consumer pauses receiving until it
  answers (checked every 5 s), so waiting messages keep their deliveries
  instead of ending in the DLQ. Only a message received as the outage starts
  uses one delivery.
- Event data must contain every required field (`RespectRequiredConstructor
  Parameters`, `RespectNullableAnnotations`); unknown fields are ignored, so new
  optional fields are backward compatible.

### Wire format and topology

- CloudEvents 1.0 JSON (`id`, `type` such as `booking.confirmed.v1`, `source`,
  `time`, `data` in camelCase), SNS raw delivery.
- Topics `booking-events` and `payment-events` (`Contracts.Topics`); queues
  `notifications-booking-events`, `reporting-booking-events` and
  `booking-payment-status-checks` (each app's `Program`), each with `-dlq`. Queues and DLQs keep messages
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

Payment check: set `Payments:UnknownStatusRefPrefix` to `UNK` in
`src/Booking.Api/appsettings.Development.json` and schedule a check for
`UNK-0001`. In Development it is due after 20 s, retried after 5, 10 and 20 s,
then dead-lettered to `booking-payment-status-checks-dlq`.

### Findings (verified live, 11 scenarios)

All pass: fan-out; one consumer down; broker paused (202 in ~0.4 s, delivered
5 s after recovery); retry backoff to the DLQ in ~61 s and replay; duplicate
delivery and republish dropped; malformed messages to the DLQ; SNS filter drops
other types; 12 parallel calls per PNR give one event; database down gives 503;
emulator restart with events waiting in the outbox; consumer database down
for 100 s (consumers paused, nothing in the DLQ, all handled after recovery).

Re-run after the reusability changes (live): confirmation and cancellation on
each worker's one queue; delayed check published ~5 s after due; unknown
payment status and the Reporting failure demo each dead-lettered with their own
retry timings, both replayed; a delayed event survived an API restart; workers
never receive payment events.

On PostgreSQL 18 (this branch, live): the same scenarios plus 36 parallel
calls for 3 PNRs (one event each), reporting database unreachable for ~75 s
(paused, nothing in the DLQ, all handled after), whole database down (503),
and a delayed event across an API restart. See report section 6.6.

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
  - Multi-AZ Aurora PostgreSQL with backups: unpublished events live in the outbox.
  - IAM: the API may only publish to its topic; each worker may only read
    its own queue.
  - Raise events in the booking service's own transaction, not from an open
    HTTP endpoint; any HTTP trigger needs authentication.

## Conventions

- .NET 10 (`net10.0`), nullable and implicit usings on (set once in
  `Directory.Build.props`), `Program` class with `Main` (not top-level
  statements).
- Folders match namespaces (`Messaging.Outbox`, `Messaging.Aws`, ...).
- Add a package version to `Directory.Packages.props`, not to a `.csproj`.
- 4-space indentation, UTF-8, final newline (`.editorconfig`).
- Solution file is `.slnx`.
