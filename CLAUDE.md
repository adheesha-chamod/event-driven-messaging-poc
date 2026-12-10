# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Purpose

A proof of concept for event-driven communication between .NET services on AWS,
in an airline booking domain: the booking API saves each event to an outbox
table (Wolverine's outbox), Wolverine publishes it to an SNS topic, and each
consumer reads its own SQS queue with retries and a dead-letter queue.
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
dotnet test --project tests/Messaging.Tests --filter-class Messaging.Tests.TopologyTests
```

Each app reads `appsettings.Development.json` (PostgreSQL, emulator settings), so run
it with its launch profile, as above, not `--no-launch-profile`. Restart the
apps after restarting the emulator: its keys and CA change on every start.

Tests are xUnit v3 on Microsoft Testing Platform (`global.json` opts
`dotnet test` into it, so filters are `--filter-class`, `--filter-method`, not
`--filter`). `Messaging.Tests` needs nothing running (the AWS provisioner
tests use NSubstitute stand-ins). `Booking.Api.Tests` starts its own
`postgres:18-alpine` container (`PostgresFixture`, one per run, a fresh
database per test class) and switches Wolverine's external transports off
(`DisableAllExternalWolverineTransports`), so it needs Docker but not the AWS
Emulator; Wolverine's tracking records what would be sent. `Messaging`
exposes internals to the test projects (`InternalsVisibleTo`). A full run
takes about a minute.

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
| `Contracts` | Event records shared by every service; Wolverine's `[MessageIdentity]` sets each one's wire name (for example `booking.confirmed.v1`), from which its topic name comes. Depends on `WolverineFx` for that attribute only. |
| `Messaging` | Shared library over Wolverine, one folder (and namespace) per feature: `Consumers/` (`ConsumerOptions`), `Aws/` (clients, emulator handling, local provisioning). At the root: `MessagingSetup.AddMessaging` (the one Wolverine setup), `MessagingBuilder` (what a service publishes and consumes), `Topology` (settings shared by all services), `EventNames` (wire name and topic of an event type), `EventJson` (JSON rules for event data) and `EventLog`. It holds no queue names. |
| `Booking.Api` | Raises `BookingConfirmed` (`POST /v1/bookings/{pnr}/confirmation`) and `BookingCancelled` (`.../cancellation`) through Wolverine's EF Core outbox, and schedules a delayed `PaymentStatusCheckDue` (`POST /v1/payments/{paymentRef}/status-check`) that it consumes itself, with slower retries. Its `BookingDbContext` holds only `idempotency_keys`. |
| `Notifications.Worker` | Consumer standing in for the itinerary sender: both booking events on one queue. Logs only. |
| `Reporting.Worker` | Consumer standing in for reporting: both booking events on one queue. Logs only; has the failure demo switch. |

Messaging runs on Wolverine 6.68.1 (`WolverineFx`, `.Postgresql`,
`.AmazonSns`, `.AmazonSqs`, `.EntityFrameworkCore`, `.RuntimeCompilation`)
with the official AWS SDK and Npgsql underneath. The `postgres-db` branch has
the same POC with a hand-written outbox and consumer instead (no Wolverine);
report section 7 compares them.

### Producer: outbox (no data loss once the API returns 202)

- `IdempotentEvents.RaiseAsync` (Booking.Api) adds the idempotency key row,
  calls `IDbContextOutbox<BookingDbContext>.PublishAsync` and
  `SaveChangesAndFlushMessagesAsync`: key and event commit in one
  transaction, then Wolverine sends to SNS. The API answers 202 even while SNS
  is down (Wolverine retries from `wolverine_outgoing_envelopes`). Only a
  database failure returns 503 (nothing saved, the caller retries).
  `BookingDbContext` calls `MapWolverineEnvelopeStorage`, and
  `UseEntityFrameworkCoreTransactions` is set through `MessagingBuilder.Wolverine(...)`.
- Delayed events: `PublishAsync(e, new DeliveryOptions { ScheduleDelay = ... })`.
  Wolverine keeps them in `wolverine_incoming_envelopes` (status
  `Scheduled`) and sends them when due, so the wait survives restarts and has
  no 15-minute SQS limit. Used for the payment status check.
- Every event gets a new UUIDv7 ID (`EnvelopeIdGeneration.GuidV7`) as its
  envelope ID; the envelope also carries the event type, source service and
  sent time. Retries are recognised by the client's `Idempotency-Key` header, which every POST requires: `idempotency_keys`
  stores the key and a SHA-256 of the request (primary key: event type and
  key). The same key again raises nothing (`"isNew": false`); the same key with
  a different request gets 422. Parallel requests with one key: the losers hit
  the primary key, roll back (no event) and answer from the winner's row.
  `IdempotencyKeyCleanup` deletes keys after 7 days.
- Wolverine creates its tables (schema `wolverine`) at startup except in
  Production, where the deployment's migration step must (`resources setup`).
  `idempotency_keys` is created by Booking.Api in Development
  (`BookingDbContext.CreateTablesSql`).

### Consumers: retry, dead-letter queue, idempotency

- One queue per service for every event type it handles:
  `AddMessaging("Db", m => m.Consume(queue, e => e.Receive<TEvent>()...))`.
  Handlers are plain Wolverine handlers in the app (`XxxHandler.Handle(TEvent,
  Envelope)`), found by convention. `MessagingBuilder` allows one queue per
  service, because Wolverine's retry policy is set once per service.
- Durable inbox: the listener saves each message to
  `wolverine_incoming_envelopes` and then deletes it from SQS; duplicates (same
  envelope ID) are dropped. Handled IDs are kept 15 days
  (`KeepAfterMessageHandling`), longer than SQS keeps any message.
- On failure Wolverine retries from its inbox: `ScheduleRetry(4, 8, 16, 32 s)`
  then `MoveToErrorQueue` to `<queue>-dlq` (`ConsumerOptions`: `MaxAttempts`
  5, `FirstRetryDelay` 4 s doubling, `HandlerTimeout` 10 s). Each retry can
  start up to ~5 s late (Wolverine's scheduled-message poll), so the DLQ is
  reached after ~77 s, not 60. The payment check uses a 1-minute first retry
  and 6 attempts in production (configuration). The queue's SQS redrive
  (`Topology.MaxReceiveCount` 10) is only a safety net.
- Dead letters: Wolverine moves a failed event to the queue's SQS DLQ
  (`DefaultDeadLetterQueueName`; without it every queue shares
  `wolverine-dead-letter-queue`), then `EnableDeadLetterQueueRecovery` drains
  the DLQ within seconds into `wolverine_dead_letters` (PostgreSQL) with the
  exception type and message. Events SNS could not deliver and SQS's own
  redrive land in the same DLQ and are drained too. Read them with SQL (the
  event data is plain JSON inside `body`); replay with
  `UPDATE wolverine.wolverine_dead_letters SET replayable = true WHERE ...`
  (or `IDeadLetters.ReplayMatchingAsync`): Wolverine handles the event again
  with its original ID within about 10 s. The row's `message_type` is the
  wire name (`booking.confirmed.v1`); a malformed message's is `unknown`.
- Malformed messages (a body that is not a Wolverine envelope, which only a
  non-Wolverine sender can produce) go to the DLQ and the dead-letter table
  as `unknown`, but Wolverine 6.68.1 does not delete the original from the
  queue (`SqsListener.pollOnceAsync`), so it is dead-lettered again on every
  receive until SQS's redrive moves it after `MaxReceiveCount` receives.
  Accepted, not worked around: IAM lets only SNS send to the queues. Report
  upstream. Event data missing a required field fails deserialization and is
  dead-lettered.
- Order is not guaranteed, and the POC does not handle it (out of scope).
  Events carry IDs and key facts; a consumer that needs the latest state
  fetches it from the owning service, as the target design says.
- Event data must contain every required field
  (`RespectRequiredConstructorParameters`, `RespectNullableAnnotations`);
  unknown fields are ignored, so new optional fields are backward compatible.

### Wire format and topology

- Wolverine's own format, no custom serializer or mapper: SNS and SQS carry
  Wolverine's envelope (headers plus the event data as camelCase JSON),
  base64-encoded, with SNS raw delivery. Not readable by non-Wolverine
  consumers; every consumer in the target design is a .NET service (the
  external notification platform through our adapter). Each event's message
  type on the wire is its `[MessageIdentity]` name, not its .NET name
  (`RegisterMessageType` alone does not do this: it only adds an alias for
  receiving).
- One SNS topic per event type, named after it (`EventNames.TopicOf`:
  `booking-confirmed-v1`, `booking-cancelled-v1`,
  `payment-status-check-due-v1`), so no filter policies; a breaking change
  (`.v2`) gets a new topic. Queues `notifications-booking-events`,
  `reporting-booking-events` and `booking-payment-status-checks` (each app's
  `Program`), each with `-dlq`. Queues and DLQs keep messages 14 days (the SQS
  maximum; the default is 4). Each subscription has an SNS redrive policy to
  the queue's DLQ. Topics cannot have a DLQ; the outbox covers failed
  publishes.
- Each consumer owns its queue, DLQ and subscription. With
  `Aws:AutoProvision` (Development), `LocalAwsProvisioner` creates them at
  startup, with raw delivery, queue policies and retention Wolverine's own
  provisioning does not set; on real AWS Terraform does. Wolverine never
  provisions SQS; locally it may create SNS topics only because the emulator
  cannot page `ListTopics`.
  Leave `Aws:ServiceUrl`/`EmulatorDirectory` unset there to use the default
  credential chain.

### Failure demo

Set `FailureDemo:FailPnrPrefix` to `FAIL` in
`src/Reporting.Worker/appsettings.Development.json` (reloads live), confirm PNR
`FAIL01` (see `Booking.Api.http`), watch the retries and the DLQ, clear the
setting, then replay it from `wolverine_dead_letters` (`replayable = true`).

Payment check: set `Payments:UnknownStatusRefPrefix` to `UNK` in
`src/Booking.Api/appsettings.Development.json` and schedule a check for
`UNK-0001`. In Development it is due after 20 s, retried after 5, 10 and 20 s,
then dead-lettered (to `booking-payment-status-checks-dlq`, then the
booking database's `wolverine_dead_letters`).

### Findings (verified live on this branch, Wolverine 6.68.1)

Native format (re-run after dropping the CloudEvents code): fan-out of
confirmation and cancellation; failure demo dead-lettered in ~76 s as
`booking.confirmed.v1`, read with SQL and replayed with `replayable = true`; payment check handled when due,
unknown status dead-lettered; broker paused (202) and the API killed with an
event and a delayed check waiting, both sent ~60 s after restart; malformed
messages dead-lettered but repeated (see Consumers). From the earlier run,
unchanged code paths: same key gives `isNew:false`, different request 422; 12
parallel calls with one key give one event; booking database down gives 503;
reporting database down for 85 s, all events handled after. Report sections 5
and 7 have the details.

No Wolverine work-arounds remain. Normal configuration that must stay:
`DefaultDeadLetterQueueName` (else all queues share one DLQ) and
`EnableDeadLetterQueueRecovery`.

AWS Emulator gaps: SNS `ListTopics` paging fails ("Invalid parameter:
NextToken"), so locally Wolverine creates topics (`AutoProvision`) to get
their ARNs.

### Still to build

- OpenTelemetry: one trace from the API call to each consumer.
- For production (outside this code):
  - Alarms on dead letters: the DLQ is drained within seconds, so not on its
    depth but on `NumberOfMessagesSent` > 0 (Wolverine's sends), SNS
    `NumberOfNotificationsRedrivenToDlq` > 0, and Wolverine's
    `wolverine-dead-letter-queue` metric through OpenTelemetry. Also on the
    age of rows in `wolverine_outgoing_envelopes`. Dead letters stay in
    `wolverine_dead_letters` until replayed or deleted.
  - Multi-AZ Aurora PostgreSQL with backups: unpublished events live in the outbox.
  - IAM: the API may only publish to its topic; each worker may only read
    its own queue.
  - Raise events in the booking service's own transaction, not from an open
    HTTP endpoint; any HTTP trigger needs authentication.

## Conventions

- .NET 10 (`net10.0`), nullable and implicit usings on (set once in
  `Directory.Build.props`), `Program` class with `Main` (not top-level
  statements).
- Folders match namespaces (`Messaging.Consumers`, `Messaging.Aws`, ...).
- Add a package version to `Directory.Packages.props`, not to a `.csproj`.
- 4-space indentation, UTF-8, final newline (`.editorconfig`).
- Solution file is `.slnx`.
