# Proof of Concept Report: Event-Driven Messaging on AWS (SNS and SQS)

| | |
|---|---|
| **Status** | Draft for review |
| **Date** | 10 December 2026 |
| **Prepared by** | Adheesha Chamod |
| **Reviewers** | _(names)_ |
| **Code** | This repository, branch `wolverine` ([README](../README.md) explains how to run it) |

> **Branches.** This report describes the `wolverine` branch: Wolverine 6.68.1
> on PostgreSQL 18 with Wolverine's own message format. The `postgres-db`
> branch has the same POC on a hand-written library (no Wolverine) and its own
> report. Section 7 explains how the POC got from one to the other.

---

## 1. Executive summary

**Goal.** Prove that .NET services can exchange business events through AWS
in a way that is ready for production: no event is lost, failures are retried
and then set aside for replay, duplicates are handled once, and one slow or
failed consumer never affects the others or the caller.

**What was built.** A booking API that raises "booking confirmed" and
"booking cancelled" events, and two worker services that receive both on one
queue each. The API also schedules a delayed payment status check that it
handles itself. Events go through Wolverine's transactional outbox in
PostgreSQL, one Amazon SNS topic per event type and one Amazon SQS queue per
consuming service, each with a dead-letter queue (DLQ). Everything ran locally
against an AWS emulator and PostgreSQL 18.

**Result.** All success criteria were met (section 3).

- **14 scenarios** were checked, 13 of them live. All pass; one (malformed
  messages) shows a known Wolverine defect that loses nothing (section 5).
- **54 automated tests** pass, against a real PostgreSQL 18 database.
- **Cost** is low: about **$5 a month at 1 million events**, and about
  **$42 a month at 10 million**, at AWS list prices, once the queue polling
  wait is raised to 20 s (section 10).

**Main findings.**

1. **SNS + SQS (standard) is the recommended option.** It meets every
   requirement and costs far less than a broker that runs all the time.
   FIFO, EventBridge, Kafka (MSK) and RabbitMQ (Amazon MQ) were compared
   (section 8).
2. **Wolverine works when used as designed.** On PostgreSQL, with its own
   message format, it meets every criterion with no work-arounds, and the
   shared library is about 700 lines of configuration. The defects found in
   the first trial came from MySQL driver limits and from our own choices
   (CloudEvents on the wire, replay through SQS), not from the target design
   (section 7).
3. **Messages on SNS and SQS are not human-readable.** Wolverine sends a
   binary envelope. Queue health is watched in the AWS console and
   CloudWatch; event content is read in the service logs and in Wolverine's
   PostgreSQL tables, with free tools (section 6).
4. **The POC ran on an emulator, not on real AWS.** A short check on a real
   AWS sandbox account is the most important next step (section 12).

**Decisions needed** from reviewers are listed in section 11.

---

## 2. Background and objectives

The target platform is moving to an event-driven design: services share facts
(such as "booking confirmed") through an event bus, instead of calling each
other directly. The agreed rules for the event bus are:

- An event is saved together with the change it describes, so it is never lost.
- Each subscriber has its own queue, so one slow subscriber never blocks the
  others or the booking.
- Each event has a unique ID, type, version and time, and carries only IDs and
  key facts.
- Subscribers skip an event they have already processed.
- Failed messages are retried with growing delays, then go to a dead-letter
  queue, raise an alert and can be replayed.

### Objectives

| # | Objective |
|---|---|
| O1 | Show that no accepted event is lost, even while the broker or a consumer is down. |
| O2 | Show retries with exponential backoff, a maximum wait of about one minute, then a dead-letter queue and replay. |
| O3 | Show that duplicates (repeated requests, redeliveries, replays) are handled once. |
| O4 | Show that consumers are isolated from each other and from the caller. |
| O5 | Choose libraries that can go to production unchanged. |
| O6 | Compare the alternatives and estimate the cost. |

### Scope

| In scope | Out of scope |
|---|---|
| Publishing, delivery, retries, DLQ, replay, idempotency | Real business logic (the workers only log) |
| Three event types, two consumers, one delayed event | The full event catalogue |
| Local run with PostgreSQL and an AWS emulator | Real AWS, Terraform, CI/CD |
| Failure testing and automated tests | Load and performance testing |
| Cost estimate at list prices | Security hardening, authentication, tracing, event ordering |

---

## 3. Success criteria and results

| # | Criterion | Result |
|---|---|---|
| S1 | An event accepted by the API (HTTP 202) is delivered to every consumer, even if SNS or a consumer was down at the time. | **Met** (scenarios 4, 9, 11) |
| S2 | A failing event is retried with growing waits (4, 8, 16, 32 s), then moved to the DLQ after about one minute. | **Met**: in the DLQ 76 s after the request; each retry can start up to 5 s late (section 4.2) |
| S3 | An event in the DLQ can be replayed and is then handled once. | **Met** (scenario 6) |
| S4 | Repeated requests, redeliveries and parallel requests produce one event and one handling. | **Met** (scenarios 1, 2, 3, 12) |
| S5 | A malformed or unexpected message never reaches the handler and ends in the DLQ. | **Met**, with copies repeated until SQS removes the original (scenario 13, defect W2) |
| S6 | A failure in one consumer has no effect on the other consumer or on the API. | **Met** (scenarios 5, 11) |
| S7 | All dependencies are production-grade and supported. | **Met**: Wolverine 6.68.1 (open source, MIT), official AWS SDK, Npgsql, EF Core 10 |

---

## 4. Solution tested

### 4.1 Flow

```mermaid
flowchart TB
    client([Caller]) -->|"POST confirmation"| api[Booking API]
    api -->|"202 Accepted"| client
    api -->|"1 save key + event<br/>(one transaction)"| outbox[("Wolverine outbox table<br/>booking database (PostgreSQL)")]
    outbox -->|"2 Wolverine sends"| sns{{"Amazon SNS topic<br/>booking-confirmed-v1"}}
    sns -->|"3 SNS copies"| q1
    sns -->|"3 SNS copies"| q2

    subgraph notifications["Notifications service"]
        direction TB
        q1[["Amazon SQS queue<br/>notifications-booking-events"]] -->|"4 Wolverine receives,<br/>saves to its inbox table"| w1[Worker handler]
        w1 -.->|"5 Wolverine moves it<br/>after 5 failed attempts"| d1[["Amazon SQS DLQ<br/>notifications-booking-events-dlq"]]
        d1 -.->|"6 Wolverine drains it"| t1[("Wolverine dead-letter table<br/>notifications database")]
        t1 -.->|"7 Wolverine replays"| w1
    end

    subgraph reporting["Reporting service"]
        direction TB
        q2[["Amazon SQS queue<br/>reporting-booking-events"]] -->|"4 Wolverine receives,<br/>saves to its inbox table"| w2[Worker handler]
        w2 -.->|"5 Wolverine moves it<br/>after 5 failed attempts"| d2[["Amazon SQS DLQ<br/>reporting-booking-events-dlq"]]
        d2 -.->|"6 Wolverine drains it"| t2[("Wolverine dead-letter table<br/>reporting database")]
        t2 -.->|"7 Wolverine replays"| w2
    end
```

**What is what.** Amazon SNS and SQS (the topic, queues and DLQs) are the AWS
services that carry the messages. Wolverine is the .NET library inside each
service: it writes the outbox, sends to SNS, receives from SQS, retries, moves
failures to the DLQ, drains it into PostgreSQL and replays. The tables are in
each service's own PostgreSQL database. Solid arrows are the normal path,
dotted arrows the failure path. A cancellation takes the same path through
the topic `booking-cancelled-v1`, into the same two queues. The payment status
check has its own topic `payment-status-check-due-v1`, queue
`booking-payment-status-checks` and DLQ `booking-payment-status-checks-dlq`,
all used by the booking service alone.

1. The API saves the idempotency key and the event in Wolverine's **outbox**
   in one PostgreSQL transaction, and answers **202**. It does not wait for
   AWS. Wolverine then sends the event to SNS, retrying until SNS accepts it.
2. Each event type has its own **SNS topic**. SNS copies each event to every
   subscribed queue (fan-out).
3. Each consuming service has one **SQS queue** for all the events it handles.
4. Wolverine saves each message in the service's **inbox** table, deletes it
   from SQS and runs the handler. A message whose ID is already in the inbox
   is dropped as a duplicate.
5. On failure Wolverine retries from its inbox after 4, 8, 16 and 32 seconds.
   After the 5th failed attempt it moves the message to the queue's **DLQ**.
6. Wolverine drains the DLQ within seconds into the `wolverine_dead_letters`
   table of that service's own database, with the error.
7. Setting `replayable = true` on a row makes Wolverine handle the event again,
   with its original ID.

Steps 4 to 7 are the same for every consuming service: each has its own
queue, DLQ, dead-letter table and replay, so a failure in one never touches
the others.

### 4.2 Retry timeline for one failing event

| Attempt | Fails at | Then waits | Next attempt at |
|---|---|---|---|
| 1 | 0 s | 4 s | 4 s |
| 2 | 4 s | 8 s | 12 s |
| 3 | 12 s | 16 s | 28 s |
| 4 | 28 s | 32 s | 60 s |
| 5 | 60 s | none | Moved to the DLQ |

Wolverine checks for due retries about every 5 seconds, so each retry can
start up to 5 s late: the DLQ was reached after 76 s in the live test. Retry
settings are per consuming service; the payment status check uses 5, 10 and
20 s locally, and a 1-minute first retry with 6 attempts in production.

### 4.3 Key design choices

| Choice | Why |
|---|---|
| **Transactional outbox** | Publishing to a broker cannot be part of a database transaction. Saving the event with the change, then publishing it in the background, is the standard way to never lose an event or publish one for a change that was rolled back.<sup>[[1]](#appendix-c-sources)</sup> |
| **A new UUIDv7 per event, and an `Idempotency-Key` header per request** | Every event has its own ID,<sup>[[2]](#appendix-c-sources)</sup> so real repeats (a second change or refund on one booking) are never dropped. A client's retry is recognised by its `Idempotency-Key`<sup>[[3]](#appendix-c-sources)</sup>: the key is saved in the same transaction as the event, so a retry, even in parallel, raises nothing new. The same key with a different request gets 422. |
| **One SNS topic per event type, one SQS queue per consuming service** | Each consumer gets its own copy, its own retry state and its own DLQ. Adding a consumer never changes the producer. No filter policies are needed; a breaking change (`.v2`) gets a new topic. |
| **Durable inbox** | SNS and SQS deliver at least once. The inbox drops a message whose ID it has already seen (handled IDs are kept 15 days, longer than SQS keeps any message). |
| **Retries from the inbox, then DLQ and dead-letter table** | Wolverine's retry policy gives the growing waits. Dead letters land in PostgreSQL, where they can be queried and replayed, and stay until someone acts. |
| **Wolverine's own message format** | No custom wire code to own or upgrade. Each event is known on the wire by a fixed name (`booking.confirmed.v1`), not its .NET class name. Every consumer in the target design is a .NET service; the external notification platform is reached through our own adapter. |
| **Strict reading, unknown fields ignored** | A message missing a required field is rejected instead of handled with empty values. New optional fields do not break old consumers. |
| **Raw delivery** | Queues receive the message itself, not an SNS wrapper.<sup>[[4]](#appendix-c-sources)</sup> |

### 4.4 Technology

| Area | Used |
|---|---|
| Runtime | .NET 10 (LTS, supported until November 2028)<sup>[[5]](#appendix-c-sources)</sup> |
| Messaging | Wolverine 6.68.1 (`WolverineFx`, `.AmazonSns`, `.AmazonSqs`, `.Postgresql`, `.EntityFrameworkCore`); 7.0 is still a release candidate<sup>[[6]](#appendix-c-sources)</sup> |
| AWS | Official AWS SDK for .NET v4 (SNS, SQS), used by Wolverine |
| Database | PostgreSQL 18, the newest major Aurora PostgreSQL supports (19 is out, but not on Aurora yet), supported until November 2030<sup>[[7]](#appendix-c-sources)[[8]](#appendix-c-sources)</sup> |
| Data access | Npgsql 10.0.4 and its EF Core 10 provider. Wolverine's PostgreSQL support uses the same Npgsql driver, so the outbox and the business change share one connection and transaction<sup>[[9]](#appendix-c-sources)[[10]](#appendix-c-sources)</sup> |
| Local AWS | A local AWS emulator in Docker (SNS, SQS, SigV4, queue policies) |
| Tests | xUnit v3, Testcontainers (PostgreSQL), NSubstitute |

The shared messaging library is about 700 lines: the Wolverine setup, local
queue provisioning, retry settings and JSON rules. Each service owns its queue
and topic names.

---

## 5. Test results

### 5.1 Live scenarios

Run by hand against the running services, emulator and PostgreSQL. "Trial"
says which run it comes from (section 7): trial 3 is the current code;
scenarios marked trial 2 cover code paths that did not change since.

| # | Scenario | Observed | Trial | Result |
|---|---|---|---|---|
| 1 | Confirm a booking, then repeat it with the same key | Second call returns `"isNew": false`; nothing new published | 2 | Pass |
| 2 | Same key, different request | 422, nothing published | 2 | Pass |
| 3 | 12 parallel requests with one key | All 202, one `"isNew": true`, each worker handled the event once | 2 | Pass |
| 4 | Confirm and cancel a booking | Both events reached both workers | 3 | Pass |
| 5 | Reporting handler keeps failing | Retried at about 4, 8, 16, 32 s, in the dead-letter table 76 s after the request; Notifications unaffected | 3 | Pass |
| 6 | Read the dead letter with SQL, then replay it | Event data read as plain JSON; handled about 11 s after `replayable = true`, with its original ID | 3 | Pass |
| 7 | Payment status check, due 20 s later | Handled when due | 3 | Pass |
| 8 | Payment status stays unknown | Retried after 5, 10, 20 s, then dead-lettered to the booking database | 3 | Pass |
| 9 | SNS paused, then the API killed with an event in the outbox and a check scheduled; SNS resumed and API restarted | 202 in under 0.1 s; both sent about 60 s after the restart, none lost | 3 | Pass |
| 10 | Booking database down | 503 in 0.35 s, nothing saved; the next request after recovery was delivered once | 2 | Pass |
| 11 | Reporting database down for 85 s | Worker stopped taking messages (events stayed in SQS, DLQ empty); Notifications handled them; all handled 12 s after recovery | 2 | Pass |
| 12 | The same message sent twice to a queue | Handled once; the copy dropped by the inbox | 2 | Pass |
| 13 | Malformed messages (not a Wolverine envelope) | In the DLQ and the dead-letter table, but not deleted from the queue, so dead-lettered again on every receive until SQS's redrive removed it (W2) | 3 | Pass with defect |
| 14 | Invalid request (bad PNR, amount, currency, missing key) | 400, nothing saved | Tests | Pass |

### 5.2 Automated tests

**54 tests, all passing** (about 45 s for a full run). The API tests start
their own PostgreSQL container and record what Wolverine would send instead of
calling AWS.

| Area | Examples of what is covered |
|---|---|
| Event data | camelCase JSON, round trip, every missing required field, null and wrong-type fields rejected, unknown fields ignored, non-ASCII text |
| Names and topology | Wire name and topic per event type, one subscription per topic, duplicate or clashing names rejected, one queue per service |
| Retry settings | Each delay, invalid settings rejected at startup, retention outlives every message |
| Local setup | Queue policy allows every topic the queue reads; raw delivery and DLQ redrive on each subscription |
| Booking API | 202 and the event sent to its topic, repeat and parallel calls, 422, validation, database down, cancellation, scheduled payment check |

---

## 6. Operations: watching queues and reading events

SQS is a queue, not a log like Kafka: a message stays only until its consumer
deletes it, which with Wolverine's inbox is within milliseconds. So there is
no stream of past messages to browse, and tools such as AKHQ (Kafka) have no
SQS equivalent. Each need is met differently:

| Need | Where | Tool (no licence needed) |
|---|---|---|
| Queue and topic health: counts, rates, age of oldest message | SQS and SNS | **AWS console and CloudWatch**: the equivalent of the RabbitMQ management dashboard (table below) |
| The content of every event handled | Service logs: each handler logs the event data as JSON | **CloudWatch Logs Insights** (search by PNR, event ID or type) |
| Events waiting to be sent (SNS down) | `wolverine_outgoing_envelopes` | Any PostgreSQL client: psql, pgAdmin, DBeaver, or the RDS Query Editor |
| Events being handled or waiting to retry | `wolverine_incoming_envelopes` | Same |
| Failed events, with the error | `wolverine_dead_letters` (the DLQ is drained into it) | Same; the event data is plain JSON inside `body` (the README has the query). Replay with `replayable = true` |

**AWS console compared with the RabbitMQ dashboard**

| RabbitMQ dashboard | AWS |
|---|---|
| Queues, exchanges and bindings | SQS console (queues) and SNS console (topics and subscriptions) |
| Ready and unacked counts | Messages available, in flight and delayed, per queue |
| Message rates and graphs | Each queue's Monitoring tab, or one CloudWatch dashboard for all queues and topics |
| "Get messages" | "Send and receive messages", then "Poll for messages"; polled messages stay visible to consumers<sup>[[11]](#appendix-c-sources)</sup> |
| Moving messages out of a DLQ | "Start DLQ redrive"<sup>[[12]](#appendix-c-sources)</sup> (not our replay path: Wolverine replays from its table) |
| Alerts | CloudWatch alarms |

Two limits: a polled message shows Wolverine's base64 envelope, not JSON, and
our DLQs are usually empty because Wolverine drains them. The console is for
health; the logs and the tables are for content.

**Dead-letter tooling, from least to most effort**

1. **SQL and a runbook.** A database view that decodes `body` makes dead
   letters a normal table in any PostgreSQL client.
2. **An admin endpoint.** Wolverine's `WolverineFx.Http` package (free, MIT)
   adds REST endpoints to list, replay and delete dead letters
   (`MapDeadLettersEndpoints`).<sup>[[13]](#appendix-c-sources)</sup> It needs
   authentication.
3. **CritterWatch**, the monitoring console from Wolverine's makers
   (JasperFx), sold separately.<sup>[[14]](#appendix-c-sources)</sup> Not
   evaluated.

**Alarms.** Because the DLQ is drained within seconds, an alarm on its depth
would rarely fire. Alarm instead on:

- the DLQ's `NumberOfMessagesSent` above zero (it counts Wolverine's sends to
  the DLQ, but not SQS's own redrive<sup>[[15]](#appendix-c-sources)</sup>);
- SNS `NumberOfNotificationsRedrivenToDlq` above zero (SNS could not
  deliver)<sup>[[16]](#appendix-c-sources)</sup>;
- Wolverine's `wolverine-dead-letter-queue` metric, through OpenTelemetry
  (this covers SQS's own redrive too, once drained);
- the age of the oldest row in `wolverine_outgoing_envelopes` (SNS down or
  credentials broken).

---

## 7. How the POC got here: Wolverine trials

### 7.1 History

| Trial | Setup | Outcome |
|---|---|---|
| 1 | Wolverine 6.68.0 on **MySQL** (EF Core 10, Oracle's provider), CloudEvents on the wire, replay through SQS | Five defects (W1–W5). Wolverine dropped; a hand-written library (official AWS SDK, plain SQL, about 1,600 lines) met every criterion instead. |
| — | Database decision changed to **PostgreSQL** | The hand-written library moved to PostgreSQL 18 and passed all its tests and scenarios (branch `postgres-db`). |
| 2 | Wolverine 6.68.1 on PostgreSQL, CloudEvents kept | All criteria met, with three work-arounds in our code (W1, W6, W7). |
| 3 | Wolverine 6.68.1 on PostgreSQL, **its own message format** | All criteria met, no work-arounds (this branch). |

**Why trial 1 failed.** On .NET 10 the only EF Core 10 provider for MySQL is
Oracle's, which uses a different driver (MySql.Data) from Wolverine's MySQL
support (MySqlConnector). The outbox row then likely did not join the
business transaction (W4). PostgreSQL removes this: EF Core and Wolverine
share Npgsql. The other defects came from Wolverine's CloudEvents support and
from using SQS's own retry and replay instead of Wolverine's.

**Why trial 3 dropped CloudEvents.** The target design asks for an outbox, one
queue per subscriber, events with a unique ID, type, version and time,
duplicates skipped, growing retries, a DLQ, an alert and replay. It does not
ask for a standard wire format, and all its consumers are .NET services. Every
work-around in trial 2 existed only to keep CloudEvents on the wire or to
replay through SQS.

### 7.2 Defects found, and where they stand

| # | Found | Cause | Status in trial 3 |
|---|---|---|---|
| W1 | Wolverine's CloudEvents writer fails for events reloaded from the outbox (after a restart). | Wolverine bug, still in 6.68.1 | Not used: Wolverine's own format. Restart with waiting events passes (scenario 9). |
| W2 | A message Wolverine cannot read is copied to the DLQ but not deleted from the queue. | Wolverine bug, still in 6.68.1 | **Open.** Each bad message is dead-lettered about 11 times until SQS's redrive (10 receives) removes it. Nothing is lost. Only a non-Wolverine sender can produce one, and IAM lets only SNS send to the queues. To be reported upstream. |
| W3 | Wolverine's replay hands events to local handlers, not back to the broker. | Wolverine design | Not an issue: failed publishes stay in the outbox and are retried; consumer dead letters should be handled locally. |
| W4 | Outbox rows of rolled-back transactions were published (22 extra events). | Likely the MySQL driver mismatch | Not seen on PostgreSQL: 12 parallel requests, 11 rolled back, one event. |
| W5 | The SQS receipt handle is internal, so per-message visibility backoff is impossible. | Wolverine design | Not needed: retries come from Wolverine's inbox, with the same waits. |
| W6 | Dead letters are written to SQS in Wolverine's binary format. | Wolverine design | Used as designed: drained into `wolverine_dead_letters`, read with SQL. |
| W7 | A dead letter replayed through SQS is dropped as a duplicate. | Wolverine design | Not used: Wolverine's own replay works (scenario 6). |
| W8 | Wolverine finds SNS topics by listing them, which the emulator cannot page. | Emulator gap | Locally only, Wolverine creates the topics. Not an issue on AWS. |
| W9 | Every queue shares `wolverine-dead-letter-queue` by default. | Wolverine default | Configured: each queue uses its own DLQ. |

### 7.3 Trade-offs of Wolverine

- **Messages are not human-readable on SNS and SQS**, and only Wolverine
  applications can read them. A future non-.NET consumer would need its own
  endpoint in a standard format. Section 6 covers reading events.
- **Timing.** Retries can start up to 5 s late. After a crash, events waiting
  in the outbox are sent once Wolverine declares the dead instance stale:
  about 60 s after the restart. Nothing is lost.
- **The API does not return the event ID**: Wolverine assigns it when sending.
- **Wolverine adds its own tables and background agents** (node registry,
  leader election, durability) to each service database. In production the
  deployment's migration step must create the tables.
- **The shared event contracts reference Wolverine**, for the attribute that
  names each event on the wire.
- **The team must learn and upgrade a framework.** Version 7 was not tested.

---

## 8. Alternatives considered

### 8.1 Comparison

| | **SNS + SQS standard** (chosen) | SNS + SQS FIFO | EventBridge + SQS | Kafka (Amazon MSK) | RabbitMQ (Amazon MQ) |
|---|---|---|---|---|---|
| Fan-out to many consumers | Yes | Yes (FIFO queues only) | Yes (rules) | Yes (consumer groups) | Yes (exchanges) |
| Retries, backoff, DLQ, replay | Built in (with Wolverine) | Built in | Needs SQS per consumer as well | Build it yourself | Built in |
| Ordering | No | Per group key (for example per booking) | No | Per partition | Per queue |
| Replay of past events (history) | No (DLQ only) | Archive and replay<sup>[[17]](#appendix-c-sources)</sup> | **Archive and replay**<sup>[[18]](#appendix-c-sources)</sup> | **Yes** (retention) | No |
| Delayed delivery | Outbox (no limit); SQS up to 15 min<sup>[[19]](#appendix-c-sources)</sup> | Outbox; SQS up to 15 min | Outbox, or EventBridge Scheduler<sup>[[20]](#appendix-c-sources)</sup> | Outbox | Outbox, or a plugin |
| Management UI | AWS console and CloudWatch (no message browsing) | Same | Same | MSK console for the cluster; third-party tools (for example AKHQ) for messages | Built-in management UI |
| Throughput | Practically unlimited | 300–4,500 calls/s per queue in London<sup>[[21]](#appendix-c-sources)</sup> | High (account quotas) | Very high | Depends on broker size |
| Servers to run | None | None | None | Brokers (or Serverless) | Brokers |
| High availability | Built in, across zones | Built in | Built in | 3+ brokers | 3-node cluster |
| Cost at 1M events/month (section 10) | **≈ $5** | ≈ $6 | ≈ $6 | ≈ $450–550 | ≈ $350 (HA cluster) |

### 8.2 Notes on each option

- **SNS + SQS standard (chosen).** Meets every requirement with nothing to
  run. Messages are delivered at least once and in no guaranteed order; both
  are handled in the design (the inbox, and G1 for ordering).
- **SNS + SQS FIFO.** Gives strict order per booking and removes duplicates
  sent within five minutes of each other.<sup>[[22]](#appendix-c-sources)</sup>
  But a failing event **blocks every later event for the same booking** until
  it reaches the DLQ, throughput is capped per queue, and FIFO topics can only
  feed FIFO queues. Only worth it if a consumer truly needs strict order.
- **EventBridge.** A good fit if the platform later needs replay of past
  events, routing across AWS accounts, SaaS integrations or a schema registry.
  It does not replace SQS: each consumer still needs its own queue for retries
  and its DLQ.
- **Kafka (MSK).** The best option for ordered, high-volume streams and
  replaying history. Too much for this volume: it costs hundreds of dollars a
  month before any traffic.
- **RabbitMQ (Amazon MQ or self-hosted).** Lower latency and a built-in
  dashboard, but a broker to size, patch and monitor, and high availability
  needs a 3-node cluster. For asynchronous events the latency difference does
  not matter.

---

## 9. Open issues, limitations and gaps

### 9.1 Limitations of this POC

| # | Limitation | Risk | Proposed action |
|---|---|---|---|
| L1 | **Ran on an emulator, not real AWS.** The emulator matched AWS in everything tested (signing, queue policies, redrive), but it is not AWS. | Medium | One-day check on a real AWS sandbox account. |
| L2 | **No load or performance test.** | Low at expected volumes | Short load test during the sandbox check. |
| L3 | **At-least-once handling.** If a consumer crashes after handling but before Wolverine records it, the event is handled again. This is true of any broker. | Low | Handlers that must run exactly once write their result in the same transaction as Wolverine's inbox record. |
| L4 | **Wolverine defect W2** (section 7.2). | Low | Report upstream; re-check on each upgrade. |
| L5 | **The trigger endpoints have no authentication.** They exist only to drive the POC. | N/A in POC | In production, events are raised inside the owning service, and any HTTP endpoint needs authentication. |
| L6 | **No tracing.** | Medium for operations | Wire Wolverine's OpenTelemetry support to an exporter: one trace from the request to every consumer. |

### 9.2 Requirements not yet covered

These come from the target architecture and the event rules. None needs a
different AWS service, but each needs a decision or a small addition.

| # | Requirement | Gap | Suggested approach |
|---|---|---|---|
| G1 | **Order of events for one booking** (held, confirmed, changed, cancelled) | Standard queues do not keep order. | Events carry IDs and key facts; a consumer that needs the latest state fetches it from the owning service. Where that is not enough, add a version taken from the booking record. Use FIFO only for a consumer that cannot do either. |
| G2 | **"Every service refreshes its cache" on reference-data changes** | A queue delivers each message to **one** instance of a service, not all of them. | Use short cache lifetimes, or a broadcast channel for cache clean-up. |
| G3 | **Delayed checks** (for example a payment status check minutes later, with growing delays) | **Covered.** Wolverine keeps scheduled events in PostgreSQL until due, with no 15-minute SQS limit; accuracy is about 5 s. | For a very large number of far-future timers, EventBridge Scheduler<sup>[[20]](#appendix-c-sources)</sup> remains an option. |
| G4 | **Alert when an event fails** | No alarms yet. | The alarms in section 6. |
| G5 | **Recovery targets and a standby region** | SNS and SQS are regional. | Keep the outbox in the replicated database: after a failover, the standby sends whatever was not sent. Agree how in-flight queue messages are treated. |
| G6 | **Events carry only IDs and key facts** (never card data or tokens) | Followed by the POC events, but not enforced. | Add it to the event review checklist and to contract tests. |
| G7 | **Event contracts and versions** | Contracts are C# records with a wire name. | Publish a JSON Schema per event type and add contract tests; breaking changes get a new version (`.v2`) and a new topic. |
| G8 | **Encryption and least-privilege access** | Not configured in the POC. | Encrypt topics and queues; the API may only publish to its topics, and each worker may only read its own queue and DLQ. |
| G9 | **Scaling on queue length** | Not tested. | Scale consumers on queue depth and message age. |

---

## 10. Cost analysis

### 10.1 Unit prices

AWS list prices for **EU (London)**, from the AWS Price List API<sup>[[23]](#appendix-c-sources)</sup>
on 9 December 2026, in USD, excluding tax.

| Service | Price |
|---|---|
| SQS standard | $0.40 per million requests<sup>[[24]](#appendix-c-sources)</sup> |
| SQS FIFO | $0.50 per million requests<sup>[[24]](#appendix-c-sources)</sup> |
| SNS standard: publish | $0.50 per million requests<sup>[[25]](#appendix-c-sources)</sup> |
| SNS standard: delivery to SQS | No delivery charge<sup>[[26]](#appendix-c-sources)</sup> |
| SNS FIFO | $0.36 per million publishes + $0.0204 per GB; $0.012 per million subscriber messages + $0.0012 per GB<sup>[[25]](#appendix-c-sources)</sup> |
| EventBridge custom events | $1.00 per million events; delivery to targets in the same account is free<sup>[[27]](#appendix-c-sources)</sup> |
| Amazon MQ for RabbitMQ | 3-node `mq.m7g.medium` cluster $0.4744 per hour; single `mq.m7g.medium` $0.1581 per hour; storage $0.116 per GB-month<sup>[[28]](#appendix-c-sources)</sup> |
| Amazon MSK (US East example prices) | `kafka.m7g.large` $0.204 per broker-hour; Serverless $0.75 per cluster-hour plus partition and data charges<sup>[[29]](#appendix-c-sources)</sup> |
| Free tier (every account) | First 1 million SQS requests<sup>[[30]](#appendix-c-sources)</sup> and 1 million SNS requests<sup>[[26]](#appendix-c-sources)</sup> each month |

A request covers up to 64 KB, and up to 10 messages per batch.<sup>[[30]](#appendix-c-sources)</sup>
Events here are well under 1 KB.

### 10.2 Assumptions

- Each event has **3 subscribers** on average.
- Each delivered message costs **3 SQS requests**: send (from SNS), receive and
  delete. Wolverine receives in batches of up to 10, so this errs on the high
  side.
- **12 consumer instances** (for example 6 services × 2 for availability). Each
  polls its queue and, for dead-letter recovery, its DLQ: **24 listeners**.
  An empty receive waits up to the listener's wait time.<sup>[[31]](#appendix-c-sources)</sup>
  - Wolverine's default wait is **5 s**: about **11.9 million requests a month**
    whatever the traffic.
  - With the wait raised to **20 s** (the SQS maximum): about **3.1 million**.
    The tables below assume this setting, which the POC does not set yet.
- Failed messages add a few requests each; at a low failure rate this is
  negligible.
- **Not included:** CloudWatch alarms and logs, KMS keys for encryption, data
  transfer outside the region, and the PostgreSQL database (needed by any
  option).

**Replace the volumes below with real figures** once the event catalogue and
traffic are known. The cost grows in a straight line with events.

### 10.3 Monthly cost of SNS + SQS standard

| Volume | SNS requests | SQS requests | SNS cost | SQS cost | **Total** | With free tier |
|---|---|---|---|---|---|---|
| 100,000 events | 0.1 M | 4.0 M | $0.05 | $1.59 | **$1.64** | $1.19 |
| 1 million events | 1 M | 12.1 M | $0.50 | $4.83 | **$5.33** | $4.43 |
| 10 million events | 10 M | 93.1 M | $5.00 | $37.23 | **$42.23** | $41.33 |

With Wolverine's default 5 s wait, each figure is about $3.50 higher (for
example $8.84 at 1 million events).

### 10.4 Comparison with the alternatives (monthly)

| Option | 100,000 events | 1 million events | 10 million events | Notes |
|---|---|---|---|---|
| **SNS + SQS standard** | **$1.64** | **$5.33** | **$42.23** | Pay per use only |
| SNS + SQS FIFO | $2.03 | $6.43 | $50.50 | About 20% more |
| EventBridge + SQS | $1.69 | $5.83 | $47.23 | Archive and replay are extra |
| Amazon MQ RabbitMQ, 3-node `m7g.medium` | ≈ $350 | ≈ $350 | ≈ $350+ | Fixed cost; larger brokers at high volume |
| Amazon MQ RabbitMQ, single `m7g.medium` | ≈ $117 | ≈ $117 | ≈ $117+ | **No high availability**: not for production |
| Amazon MSK, 3 × `kafka.m7g.large` | ≈ $450 | ≈ $450 | ≈ $450+ | US East example price, plus storage |
| Amazon MSK Serverless | ≈ $550 | ≈ $550 | ≈ $550+ | US East example price, plus partitions and data |

**Conclusion.** At any realistic volume for this platform, SNS + SQS costs
tens of dollars a month or less, while any option with brokers costs hundreds
before the first event. Operating cost (patching, sizing, monitoring, on-call
for a broker) is not in these figures and widens the gap further.

---

## 11. Recommendations

1. **Adopt SNS + SQS standard queues**: one topic per event type, one queue
   and DLQ per consuming service.
2. **Use Wolverine 6.68.1 with PostgreSQL storage and its own message
   format**, set up as in this POC's shared library. The hand-written library
   on branch `postgres-db` is the fallback if Wolverine is ruled out.
3. **Read events through logs and Wolverine's tables, watch queues in the AWS
   console and CloudWatch** (section 6). Start with SQL and a runbook for
   dead letters; add the admin endpoint if support staff need to replay
   without database access.
4. **Set up the alarms in section 6 before go-live.**
5. **Handle ordering only where a consumer needs it** (G1).
6. **Keep EventBridge as the upgrade path** if replay of past events or
   cross-account routing becomes a requirement.

### Decisions needed from reviewers

| # | Decision | Recommendation |
|---|---|---|
| D1 | Event bus product | SNS + SQS standard |
| D2 | Messaging library | Wolverine with its own message format; hand-written library as fallback |
| D3 | Wire format | Wolverine's own (not human-readable; all consumers are .NET) |
| D4 | Dead-letter tooling | SQL and a runbook first; admin endpoint if needed; CritterWatch not required |
| D5 | How to keep order per booking | Fetch current state from the owning service; version only where needed |
| D6 | How to refresh caches on every instance | Short cache lifetimes or a broadcast channel |
| D7 | Who owns the dead-letter alarms and replay | Operations, with a runbook |

---

## 12. Next steps

| # | Step | Size |
|---|---|---|
| 1 | **Run the POC against a real AWS sandbox account**, repeating the scenarios in section 5 and a short load test. | 1–2 days |
| 2 | Terraform module for a topic, and for a consumer's queue, DLQ, subscription (raw delivery, redrive), queue policy and alarms. | 2–3 days |
| 3 | Add OpenTelemetry tracing and metrics (Wolverine, AWS SDK, Npgsql) with an exporter to CloudWatch. | 1–2 days |
| 4 | Dead-letter runbook for operations, with a readable view over `wolverine_dead_letters`. | 0.5 day |
| 5 | Raise the SQS listener wait to 20 s and confirm the request count. | 0.5 day |
| 6 | Create Wolverine's tables in the deployment's migration step, not at startup. | 0.5 day |
| 7 | JSON Schema and contract tests per event type. | 1–2 days |
| 8 | Report W2 to the Wolverine project with a reproduction. | 0.5 day |

---

## Appendix A. How to reproduce

The [README](../README.md) lists the prerequisites and the commands to start
the local stack, run the services, try the failure walkthrough and run the
automated tests.

## Appendix B. Glossary

| Term | Meaning |
|---|---|
| SNS | Amazon Simple Notification Service: a publish/subscribe service that pushes each message to every subscriber. Stores nothing. |
| SQS | Amazon Simple Queue Service: a queue that stores each message until a consumer deletes it. |
| Fan-out | One message sent in, one copy delivered to each subscriber. |
| DLQ | Dead-letter queue: holds messages that failed too many times, for inspection and replay. |
| Outbox | A table where the event is saved in the same transaction as the business change; it is sent afterwards. |
| Inbox | A table where a consumer saves each received message before handling it, so duplicates are dropped and retries survive restarts. |
| Envelope | Wolverine's wrapper around a message: ID, type, source, time and other headers, plus the event data. |
| Idempotency | Handling the same event twice has the same effect as handling it once. |
| At-least-once | Every message is delivered, but some may be delivered more than once. |
| Redrive | SQS or SNS moving a message to the DLQ after too many failed deliveries. |
| CloudEvents | An open standard format for describing events, used in trials 1 and 2. |

## Appendix C. Sources

Facts taken from the web are marked with numbered notes and listed below,
accessed on 9 or 10 December 2026. Prices come from the AWS Price List API
offer files for EU (London); the public pricing pages show the same rates.
Everything else in this report (test results, timings, the Wolverine defects)
comes from running this POC.

1. AWS Prescriptive Guidance, "Transactional outbox pattern": <https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html>
2. IETF, RFC 9562, "Universally Unique IDentifiers (UUIDs)": <https://www.rfc-editor.org/rfc/rfc9562>
3. IETF, "The Idempotency-Key HTTP Header Field" (Internet-Draft): <https://datatracker.ietf.org/doc/draft-ietf-httpapi-idempotency-key-header/>
4. AWS, "Amazon SNS raw message delivery": <https://docs.aws.amazon.com/sns/latest/dg/sns-large-payload-raw-message-delivery.html>
5. .NET release metadata (support end dates): <https://builds.dotnet.microsoft.com/dotnet/release-metadata/releases-index.json>
6. NuGet, WolverineFx packages (versions and target frameworks): <https://www.nuget.org/packages/WolverineFx>
7. PostgreSQL, "Versioning policy": <https://www.postgresql.org/support/versioning/>
8. AWS, "Release calendars for Aurora PostgreSQL": <https://docs.aws.amazon.com/AmazonRDS/latest/AuroraPostgreSQLReleaseNotes/aurorapostgresql-release-calendar.html>
9. Npgsql, "Compatibility notes": <https://www.npgsql.org/doc/compatibility.html>
10. NuGet, Npgsql.EntityFrameworkCore.PostgreSQL (versions and dependencies): <https://www.nuget.org/packages/Npgsql.EntityFrameworkCore.PostgreSQL>
11. AWS, "Receiving and deleting a message in Amazon SQS" (console): <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/step-receive-delete-message.html>
12. AWS, "Configuring a dead-letter queue redrive in Amazon SQS": <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-configure-dead-letter-queue-redrive.html>
13. Wolverine documentation, "Dead Letter Storage": <https://wolverinefx.net/guide/durability/dead-letter-storage.html>
14. CritterWatch (JasperFx): <https://critterwatch.jasperfx.net>
15. AWS, "Available CloudWatch metrics for Amazon SQS": <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-available-cloudwatch-metrics.html>
16. AWS, "Monitoring Amazon SNS topics using CloudWatch": <https://docs.aws.amazon.com/sns/latest/dg/sns-monitoring-using-cloudwatch.html>
17. AWS, "Amazon SNS FIFO topics": <https://docs.aws.amazon.com/sns/latest/dg/sns-fifo-topics.html>
18. AWS, "Archiving and replaying events in Amazon EventBridge": <https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-archive.html>
19. AWS, "Amazon SQS delay queues": <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-delay-queues.html>
20. AWS, "What is Amazon EventBridge Scheduler?": <https://docs.aws.amazon.com/scheduler/latest/UserGuide/what-is-scheduler.html>
21. AWS, "Amazon SQS message quotas" (FIFO throughput by region, retention): <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html>
22. AWS, "Exactly-once processing in Amazon SQS": <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues-exactly-once-processing.html>
23. AWS, "Using the AWS Price List bulk API": <https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/using-the-aws-price-list-bulk-api.html>
24. AWS Price List API, Amazon SQS, EU (London): <https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSQueueService/current/eu-west-2/index.json>
25. AWS Price List API, Amazon SNS, EU (London): <https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonSNS/current/eu-west-2/index.json>
26. AWS, "Amazon SNS pricing" (free tier, no charge for deliveries to SQS): <https://aws.amazon.com/sns/pricing/>
27. AWS Price List API, Amazon EventBridge, EU (London): <https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSEvents/current/eu-west-2/index.json>
28. AWS Price List API, Amazon MQ, EU (London): <https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonMQ/current/eu-west-2/index.json>
29. AWS, "Amazon MSK pricing" (US East example prices): <https://aws.amazon.com/msk/pricing/>
30. AWS, "Amazon SQS pricing" (free tier, 64 KB request size, batches): <https://aws.amazon.com/sqs/pricing/>
31. AWS, "Amazon SQS short and long polling": <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-short-and-long-polling.html>
