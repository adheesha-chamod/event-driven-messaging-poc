# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Purpose

A proof of concept for event-driven communication between .NET services on AWS,
in an airline booking domain: the booking service saves a booking and its event
in one database transaction (outbox), a relay publishes the event to an SNS
topic, and each consumer reads its own SQS queue with a dead-letter queue.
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
dotnet run --project Booking.Api          # http://localhost:5000
dotnet run --project Notifications.Worker
dotnet run --project Reporting.Worker
```

There is no test project yet.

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

| Project | Role |
|---|---|
| `Contracts` | Event types shared by every service. The only project the others reference. |
| `Booking.Api` | ASP.NET Core API. Confirms bookings and publishes events through the outbox. |
| `Notifications.Worker` | Consumer that stands in for the customer-message sender (itinerary). Logs only. |
| `Reporting.Worker` | Consumer that records each confirmed booking as a sales row. |

The projects are still empty templates. The planned design:

- **Broker:** SNS topic fanning out to one SQS queue per consumer, each with a
  DLQ. A slow or stopped consumer must not affect the others or the API.
- **Outbox:** the API returns success once the booking and outbox row are saved;
  publishing happens afterwards, so the API keeps working while the bus is down.
  Evaluating Wolverine (`WolverineFx` with its MySQL, EF Core, Amazon SNS and SQS
  packages) is one of the POC's goals; a hand-written outbox table plus a
  `BackgroundService` relay is the fallback.
- **Event envelope:** unique ID, type, version and timestamp; carries IDs and key
  facts only (PNR, amounts, status), never card data. Consumers skip IDs they
  have already processed. New fields are additive so older consumers keep working.
- **Failures:** retry with backoff, then DLQ, with a way to replay into the main
  queue.
- **Tracing:** OpenTelemetry, one trace from the API call to each consumer.

Scenarios the POC must demonstrate: a confirmed booking reaching both consumers;
one consumer down while the other keeps working; bus down with outbox rows
waiting; duplicate delivery handled once; poison message to DLQ and replay; a v2
event read by a v1 consumer; one trace end to end; a delayed payment status check
(SQS delivery delay) that retries with growing delays and ends in the DLQ.

## Conventions

- .NET 10 (`net10.0`), nullable and implicit usings on, `Program` class with
  `Main` (not top-level statements).
- 4-space indentation, UTF-8, final newline (`.editorconfig`).
- Solution file is `.slnx`.
