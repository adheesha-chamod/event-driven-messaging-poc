# Event-Driven Messaging POC

A proof of concept for event-driven communication between .NET services on AWS
(SNS and SQS), in an airline booking domain. A booking API raises a "booking
confirmed" event, and two worker services receive it.

Everything runs on your machine: MySQL and an AWS emulator run in Docker, and
the .NET services run with `dotnet run` or from your IDE. No AWS account is
needed.

The results, the alternatives compared and the cost estimate are in the
[POC report](docs/poc-report.md).

## Branches

The POC was built in steps, one branch each. Every branch runs on its own,
with its own README, tests and report.

| Branch | Database | Messaging | Status |
|---|---|---|---|
| [`main`](https://github.com/adheesha-chamod/event-driven-messaging-poc/tree/main) | MySQL 8.4 | Hand-written library (official AWS SDK, plain SQL outbox and consumer), CloudEvents on the wire | First result; same code as `mysql-db` |
| [`mysql-db`](https://github.com/adheesha-chamod/event-driven-messaging-poc/tree/mysql-db) | MySQL 8.4 | Same as `main` | Kept as the MySQL baseline |
| [`postgres-db`](https://github.com/adheesha-chamod/event-driven-messaging-poc/tree/postgres-db) | PostgreSQL 18 | The hand-written library moved to PostgreSQL; a new UUIDv7 per event and an `Idempotency-Key` header per request | Fallback if Wolverine is ruled out |
| [`wolverine`](https://github.com/adheesha-chamod/event-driven-messaging-poc/tree/wolverine) | PostgreSQL 18 | [Wolverine](https://wolverinefx.net/) 6.68.1 with its own outbox, inbox, retries and message format; dead letters read and replayed from PostgreSQL | **Recommended**: no custom wire code and no work-arounds |

To try a branch, check it out and follow its README:

```powershell
git switch wolverine
```

The `wolverine` branch's report explains how the POC got from one branch to
the next, and why Wolverine failed on MySQL but works on PostgreSQL.

## Prerequisites

| Tool | Version | Used for |
|---|---|---|
| [.NET SDK](https://dotnet.microsoft.com/download/dotnet/10.0) | 10.0 | Building, running and testing the services |
| [Docker Desktop](https://www.docker.com/products/docker-desktop/) (or Docker Engine with Compose v2) | Recent | MySQL, the AWS emulator, and the tests' throwaway database |
| [AWS CLI v2](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html) | Optional | Looking at queues and replaying failed messages |
| An HTTP client | Optional | Sending requests: the `.http` file works in Visual Studio, Rider and VS Code (REST Client) |

These local ports must be free: **3310** (MySQL), **9297** (AWS emulator) and
**5000** (booking API).

## Get started

1. Start MySQL and the AWS emulator:

   ```powershell
   docker compose up -d
   ```

   The first start builds the emulator image, which takes a few minutes. Check
   that both containers are running (MySQL shows `healthy`):

   ```powershell
   docker compose ps
   ```

2. Build the solution:

   ```powershell
   dotnet build EventDriven.Messaging.Poc.slnx
   ```

## Run

Start each service in its own terminal, from the repository root:

```powershell
dotnet run --project src/Booking.Api
```

```powershell
dotnet run --project src/Notifications.Worker
```

```powershell
dotnet run --project src/Reporting.Worker
```

On first start each service creates its own database tables, topics and queues,
so no setup script is needed. The booking API listens on `http://localhost:5000`.

Run the services with their launch profile, as above (not with
`--no-launch-profile`), so they pick up their local settings.

> **Restart the services whenever you restart the AWS emulator.** The emulator
> starts empty and creates new access keys each time.

## Try it

Confirm a booking with the requests in
[`src/Booking.Api/Booking.Api.http`](src/Booking.Api/Booking.Api.http), or from
PowerShell:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:5000/v1/bookings/ABC123/confirmation -ContentType application/json -Body '{"bookingId":"0b1f6d2e-6a4f-4f8e-9a51-3d1c2b7e8f90","totalAmount":125.5,"currency":"USD","passengerCount":2}'
```

What to expect:

- The API answers **202 Accepted** with the event's ID.
- Within a second or two, the Notifications worker logs
  `Sending itinerary for booking ABC123` and the Reporting worker logs
  `Recorded sale for booking ABC123`.
- Sending the same request again returns the same event ID with
  `"isNew": false`, and the workers log nothing new.
- An invalid request (for example a PNR that isn't 6 upper-case letters or
  digits) returns **400**.
- Cancelling the booking (`POST /v1/bookings/ABC123/cancellation`, in the
  `.http` file) reaches both workers on the same queues as the confirmation.
- Scheduling a payment status check (`POST /v1/payments/PAY-1001/status-check`)
  returns its `dueAt`. The booking API handles it about 20 seconds later (5
  minutes outside Development).

### Try a failure

1. In `src/Reporting.Worker/appsettings.Development.json`, set
   `"FailPnrPrefix": "FAIL"`. The worker picks this up without a restart.
2. Confirm booking `FAIL01` (there's a request for it in the `.http` file).
3. Watch the Reporting worker retry after 4, 8, 16 and 32 seconds, then move the
   message to its dead-letter queue, about a minute after the request. The
   Notifications worker handles the same booking normally.
4. Set `"FailPnrPrefix"` back to `""`.
5. Replay the failed message with the AWS CLI (see below):

   ```powershell
   aws sqs start-message-move-task --source-arn arn:aws:sqs:us-east-1:000000000000:reporting-booking-events-dlq
   ```

   The Reporting worker now records the sale.

The payment status check fails the same way: set
`"UnknownStatusRefPrefix": "UNK"` in
`src/Booking.Api/appsettings.Development.json` and schedule a check for
`UNK-0001`. It is retried after 5, 10 and 20 seconds (its own settings), then
moved to `booking-payment-status-checks-dlq`.

### Use the AWS CLI with the emulator

The emulator writes its access keys and certificate to `.aws-emulator/9297/`
each time it starts. Point the AWS CLI at them in your terminal, from the
repository root:

```powershell
$dir = "$PWD\.aws-emulator\9297"; $env:AWS_ENDPOINT_URL = "https://127.0.0.1:9297"; $env:AWS_SHARED_CREDENTIALS_FILE = "$dir\emulator_credentials"; $env:AWS_CONFIG_FILE = "$dir\config"; $env:AWS_CA_BUNDLE = "$dir\ca.pem"; $env:AWS_REGION = "us-east-1"; $env:AWS_DISABLE_HOST_PREFIX_INJECTION = "true"; $env:AWS_PAGER = ""
```

Then, for example, list the queues or count the messages in a dead-letter
queue:

```powershell
aws sqs list-queues
```

```powershell
aws sqs get-queue-attributes --queue-url https://127.0.0.1:9297/000000000000/reporting-booking-events-dlq --attribute-names ApproximateNumberOfMessages
```

## Test

Docker must be running: the tests start their own MySQL container and don't
use the one from `docker compose`. They don't need the AWS emulator.

Run all tests:

```powershell
dotnet test --solution EventDriven.Messaging.Poc.slnx
```

Run one test project:

```powershell
dotnet test --project tests/Messaging.Tests
```

Run one test class:

```powershell
dotnet test --project tests/Messaging.Tests --filter-class Messaging.Tests.EventConsumerTests
```

The first run downloads the `mysql:8.4` image. A full run takes about a minute,
because some tests wait out real retry delays and timeouts.

| Project | Covers |
|---|---|
| `tests/Messaging.Tests` | Event format and IDs, retry settings and their checks, saving and publishing events (including SNS outages, delayed events, and EF Core 10 transactions with Oracle's MySQL provider), receiving events (several types on one queue, success, duplicates, failures and retries, malformed messages, timeouts, database outages), and local queue setup |
| `tests/Booking.Api.Tests` | The booking API: confirmation (accepted, repeated and parallel requests, validation errors, SNS down, database down), cancellation, and scheduling a payment status check |

## Stop and clean up

Stop the services with `Ctrl+C` in each terminal, then stop the containers:

```powershell
docker compose down
```

To also delete the MySQL data:

```powershell
docker compose down -v
```

## Repository layout

| Path | Contents |
|---|---|
| `src/Booking.Api` | The booking API |
| `src/Notifications.Worker`, `src/Reporting.Worker` | The two worker services |
| `src/Contracts` | The shared event definitions |
| `src/Messaging` | Shared messaging code used by all three services |
| `tests/` | Automated tests |
| `docker/`, `docker-compose.yml` | Local MySQL and AWS emulator |

## Troubleshooting

| Problem | Fix |
|---|---|
| A service fails at startup with a TLS, certificate or signature error | The AWS emulator was restarted. Restart the services. |
| A service can't find its connection string or emulator settings | Run it with its launch profile (`dotnet run --project ...`), not `--no-launch-profile`. |
| `docker compose up` reports a port already in use | Free port 3310, 9297 or 5000, or stop the other program using it. |
| Tests fail with a Docker error | Start Docker Desktop and run the tests again. |
| The build fails with "file is locked" | Stop the running services first, then build. |
