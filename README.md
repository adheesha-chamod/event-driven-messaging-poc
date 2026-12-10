# Event-Driven Messaging POC

A proof of concept for event-driven communication between .NET services on AWS
(SNS and SQS), in an airline booking domain. A booking API raises "booking
confirmed" and "booking cancelled" events, which two worker services receive,
and schedules a delayed payment status check that it handles itself.
Messaging runs on [Wolverine](https://wolverinefx.net/) with its PostgreSQL
outbox and inbox.

Everything runs on your machine: PostgreSQL and an AWS emulator run in Docker, and
the .NET services run with `dotnet run` or from your IDE. No AWS account is
needed.

The results, the alternatives compared and the cost estimate are in the
[POC report](docs/poc-report.md).

## Prerequisites

| Tool | Version | Used for |
|---|---|---|
| [.NET SDK](https://dotnet.microsoft.com/download/dotnet/10.0) | 10.0 | Building, running and testing the services |
| [Docker Desktop](https://www.docker.com/products/docker-desktop/) (or Docker Engine with Compose v2) | Recent | PostgreSQL, the AWS emulator, and the tests' throwaway database |
| [AWS CLI v2](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html) | Optional | Looking at the topics and queues |
| An HTTP client | Optional | Sending requests: the `.http` file works in Visual Studio, Rider and VS Code (REST Client) |

These local ports must be free: **5433** (PostgreSQL), **9297** (AWS emulator) and
**5000** (booking API).

## Get started

1. Start PostgreSQL and the AWS emulator:

   ```powershell
   docker compose up -d
   ```

   The database is PostgreSQL 18 (`postgres:18-alpine`), the newest major
   version Aurora PostgreSQL supports, so the same SQL runs on AWS.

   The first start builds the emulator image, which takes a few minutes. Check
   that both containers are running (PostgreSQL shows `healthy`):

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
Invoke-RestMethod -Method Post -Uri http://localhost:5000/v1/bookings/ABC123/confirmation -ContentType application/json -Headers @{ 'Idempotency-Key' = [guid]::NewGuid() } -Body '{"bookingId":"0b1f6d2e-6a4f-4f8e-9a51-3d1c2b7e8f90","totalAmount":125.5,"currency":"USD","passengerCount":2}'
```

What to expect:

- The API answers **202 Accepted** with the event type and `"isNew": true`.
- Within a second or two, the Notifications worker logs
  `Sending itinerary for booking ABC123` and the Reporting worker logs
  `Recorded sale for booking ABC123`.
- Every POST needs an `Idempotency-Key` header; without one the API returns
  **400**. Retrying with the same key returns `"isNew": false`, and the
  workers log nothing new. The same key with a
  different request returns **422**. A new key is a new event, even for the
  same booking.
- Events can arrive out of order; the POC does not handle this (see
  CLAUDE.md).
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
3. Watch the Reporting worker retry after 4, 8, 16 and 32 seconds (each up to
   about 5 seconds later), then move the event to its dead-letter queue, about
   75 seconds after the request. Wolverine then copies it from there into the
   `wolverine_dead_letters` table of the reporting database, with the error.
   The Notifications worker handles the same booking normally.
4. Look at the dead letter; the event data is plain JSON inside `body`:

   ```powershell
   docker compose exec postgres psql -U poc -d reporting -c "SELECT id, exception_message, convert_from(substring(body FROM position('\x7b22'::bytea IN body)), 'UTF8') AS data FROM wolverine.wolverine_dead_letters"
   ```

5. Set `"FailPnrPrefix"` back to `""`.
6. Replay it:

   ```powershell
   docker compose exec postgres psql -U poc -d reporting -c "UPDATE wolverine.wolverine_dead_letters SET replayable = true"
   ```

   Within about 10 seconds the Reporting worker records the sale.

The payment status check fails the same way: set
`"UnknownStatusRefPrefix": "UNK"` in
`src/Booking.Api/appsettings.Development.json` and schedule a check for
`UNK-0001`. It is retried after 5, 10 and 20 seconds (its own settings), then
moved to `booking-payment-status-checks-dlq` and from there to the booking
database's `wolverine_dead_letters`.

### Use the AWS CLI with the emulator

The emulator writes its access keys and certificate to `.aws-emulator/9297/`
each time it starts. Point the AWS CLI at them in your terminal, from the
repository root:

```powershell
$dir = "$PWD\.aws-emulator\9297"; $env:AWS_ENDPOINT_URL = "https://127.0.0.1:9297"; $env:AWS_SHARED_CREDENTIALS_FILE = "$dir\emulator_credentials"; $env:AWS_CONFIG_FILE = "$dir\config"; $env:AWS_CA_BUNDLE = "$dir\ca.pem"; $env:AWS_REGION = "us-east-1"; $env:AWS_DISABLE_HOST_PREFIX_INJECTION = "true"; $env:AWS_PAGER = ""
```

Then, for example, list the topics (one per event type) and the queues:

```powershell
aws sns list-topics
```

```powershell
aws sqs list-queues
```

The dead-letter queues are usually empty: Wolverine moves failed messages from
them into the database within seconds. Messages on the queues are Wolverine
envelopes, base64-encoded, so read events in the service logs or, once failed,
in `wolverine_dead_letters`.

## Test

Docker must be running: the tests start their own PostgreSQL container and don't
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
dotnet test --project tests/Messaging.Tests --filter-class Messaging.Tests.TopologyTests
```

The first run downloads the `postgres:18-alpine` image.

| Project | Covers |
|---|---|
| `tests/Messaging.Tests` | JSON rules for event data (required fields, unknown fields), event names and topics, retry settings and their checks, topology and local queue setup |
| `tests/Booking.Api.Tests` | The booking API with Wolverine's outbox on PostgreSQL: confirmation (published event, repeated and parallel requests, validation errors, database unavailable), cancellation, and scheduling a payment status check |

## Stop and clean up

Stop the services with `Ctrl+C` in each terminal, then stop the containers:

```powershell
docker compose down
```

To also delete the PostgreSQL data:

```powershell
docker compose down -v
```

## Repository layout

| Path | Contents |
|---|---|
| `src/Booking.Api` | The booking API |
| `src/Notifications.Worker`, `src/Reporting.Worker` | The two worker services |
| `src/Contracts` | The shared event definitions |
| `src/Messaging` | Shared messaging setup (Wolverine with SNS, SQS and PostgreSQL) used by all three services |
| `tests/` | Automated tests |
| `docker/`, `docker-compose.yml` | Local PostgreSQL and AWS emulator |

## Troubleshooting

| Problem | Fix |
|---|---|
| A service fails at startup with a TLS, certificate or signature error | The AWS emulator was restarted. Restart the services. |
| A service can't find its connection string or emulator settings | Run it with its launch profile (`dotnet run --project ...`), not `--no-launch-profile`. |
| `docker compose up` reports a port already in use | Free port 5433, 9297 or 5000, or stop the other program using it. |
| Tests fail with a Docker error | Start Docker Desktop and run the tests again. |
| The build fails with "file is locked" | Stop the running services first, then build. |
