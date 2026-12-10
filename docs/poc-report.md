# Proof of Concept Report: Event-Driven Messaging on AWS (SNS and SQS)

| | |
|---|---|
| **Status** | Draft for review |
| **Date** | 9 December 2026 |
| **Prepared by** | Adheesha Chamod |
| **Reviewers** | _(names)_ |
| **Code** | This repository ([README](../README.md) explains how to run it) |

> **Database note (branch `postgres-db`).** Sections 1–12 record the evaluation
> on MySQL, kept as it was run. On this branch the code runs on PostgreSQL 18;
> section 6.6 covers that change and its test results.
>
> **Wolverine note (branch `wolverine`).** This branch runs the same POC on
> Wolverine 6.68.1 with PostgreSQL 18 instead of the hand-written library.
> Section 6.7 covers the setup, what still needed work-arounds, and the
> results.

---

## 1. Executive summary

**Goal.** Prove that .NET services can exchange business events through AWS
in a way that is ready for production: no event is lost, failures are retried
and then set aside for replay, duplicates are handled once, and one slow or
failed consumer never affects the others or the caller.

**What was built.** A booking API that raises "booking confirmed" and
"booking cancelled" events, and two worker services that receive both on one
queue each. The API also schedules a delayed payment status check that it
handles itself. Events go through a transactional
outbox, an Amazon SNS topic and one Amazon SQS queue per consumer, each with a
dead-letter queue (DLQ). Everything ran locally against an AWS emulator and
MySQL.

**Result.** All success criteria were met.

- **18 scenarios** were run live and all passed, including a broker
  outage, a consumer outage, a database outage, malformed messages, duplicate
  and parallel requests, replay from the DLQ, several event types on one
  queue, and delayed events.
- **136 automated tests** cover the same behaviour and all pass, including
  the outbox inside an EF Core 10 transaction.
- **Cost** is low: about **$5 a month at 1 million events**, and about
  **$42 a month at 10 million**, at AWS list prices (section 10).

**Main findings.**

1. **SNS + SQS (standard) is the recommended option.** It meets every
   requirement and costs far less than a broker that runs all the time.
   FIFO, EventBridge, Kafka (MSK) and RabbitMQ (Amazon MQ) were compared
   (section 7).
2. **Wolverine should not be used** for this. It was tried first and showed
   five defects that break the delivery guarantees (section 6). The POC uses
   the official AWS SDK and plain SQL instead: about 1,350 lines of shared code,
   comments included.
3. **The POC ran on an emulator, not on real AWS.** One short check on a real
   AWS sandbox account is the most important next step (section 10).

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
| One event type (`booking.confirmed.v1`), two consumers | The full event catalogue |
| Local run with MySQL and an AWS emulator | Real AWS, Terraform, CI/CD |
| Failure testing and automated tests | Load and performance testing |
| Cost estimate at list prices | Security hardening, authentication, tracing |

---

## 3. Success criteria and results

| # | Criterion | Result |
|---|---|---|
| S1 | An event accepted by the API (HTTP 202) is delivered to every consumer, even if SNS or a consumer was down at the time. | **Met** (scenarios 2, 3, 11) |
| S2 | A failing event is retried after 4, 8, 16 and 32 seconds, then moved to the DLQ after about one minute. | **Met**: in the DLQ 61 s after the request (scenario 5) |
| S3 | An event in the DLQ can be replayed and is then handled once. | **Met** (scenario 6) |
| S4 | Repeated requests, redeliveries and parallel requests produce one event and one handling. | **Met** (scenarios 1, 6, 8, 9) |
| S5 | A malformed or unexpected message never reaches the handler and ends in the DLQ. | **Met** (scenario 7) |
| S6 | A failure in one consumer has no effect on the other consumer or on the API. | **Met** (scenarios 2, 5) |
| S7 | All dependencies are production-grade and supported. | **Met**: official AWS SDK, MySqlConnector, Microsoft.Extensions |

---

## 4. Solution tested

### 4.1 Flow

```mermaid
flowchart LR
    client([Caller]) -->|"POST confirmation"| api[Booking API]
    api -->|"1 save event<br/>(same transaction)"| outbox[("Outbox table<br/>MySQL")]
    api -->|202 Accepted| client
    outbox -->|"2 read pending events"| relay[Outbox relay]
    relay -->|"3 publish"| sns{{SNS topic<br/>booking-events}}
    sns -->|"4 copy, filtered by type"| q1[[Notifications queue]]
    sns -->|"4 copy, filtered by type"| q2[[Reporting queue]]
    q1 -->|"5 receive"| w1[Notifications worker]
    q2 -->|"5 receive"| w2[Reporting worker]
    q1 -.->|after 5 failed deliveries| d1[[Notifications DLQ]]
    q2 -.->|after 5 failed deliveries| d2[[Reporting DLQ]]
    d1 -.->|replay| q1
    d2 -.->|replay| q2
    w1 <-->|"6 check and record ID"| p1[("Processed events<br/>own database")]
    w2 <-->|"6 check and record ID"| p2[("Processed events<br/>own database")]
```

1. The API saves the event in an **outbox table** in its own database, in the
   same transaction as the business change, and answers **202**. It does not
   wait for AWS.
2. A background **relay** reads unsent events and publishes them to SNS. If
   SNS is down it retries with growing delays (1 s, 2 s, 4 s … up to 60 s)
   until SNS accepts the event. It never drops an event.
3. **SNS** copies each event to every subscribed queue whose filter matches the
   event type (fan-out).
4. Each **SQS queue** holds its copy until its worker has handled it. The
   worker deletes a message only after success.
5. On failure the message is hidden for 4, 8, 16, then 32 seconds. After the
   5th failed delivery SQS moves it to that queue's **DLQ**, where it stays 14
   days and can be moved back to replay it.
6. Each worker records handled event IDs in its own database, so a duplicate is
   recognised and skipped.

### 4.2 Retry timeline for one failing event

| Delivery | Fails at | Then waits | Next delivery at |
|---|---|---|---|
| 1 | 0 s | 4 s | 4 s |
| 2 | 4 s | 8 s | 12 s |
| 3 | 12 s | 16 s | 28 s |
| 4 | 28 s | 32 s | 60 s |
| 5 | 60 s | none | Moved to the DLQ |

### 4.3 Key design choices

| Choice | Why |
|---|---|
| **Transactional outbox** | Publishing to a broker cannot be part of a database transaction. Saving the event with the change, then publishing it in the background, is the standard way to never lose an event or publish one for a change that was rolled back.<sup>[[1]](#appendix-c-sources)</sup> |
| **Deterministic event ID** (UUID v5<sup>[[2]](#appendix-c-sources)</sup> of event type + business key) | A retried request produces the same ID, so it is saved once, and a republished event keeps its ID, so consumers skip it. |
| **SNS topic, one SQS queue per consumer** | Each consumer gets its own copy, its own retry state and its own DLQ. Adding a consumer never changes the producer. |
| **Per-message backoff in the consumer** | SQS only retries at a fixed interval by default (the queue's visibility timeout).<sup>[[3]](#appendix-c-sources)</sup> The consumer changes each failed message's visibility to give 4, 8, 16, 32 s. |
| **Idempotency table per consumer** | SNS and SQS deliver at least once. The table, with a short lease while handling, makes duplicates and parallel deliveries harmless. |
| **CloudEvents 1.0 JSON** | An open, language-neutral event format.<sup>[[4]](#appendix-c-sources)</sup> Any consumer can read it, not only .NET. |
| **Strict reading, unknown fields ignored** | A message missing a required field is rejected instead of handled with empty values. New optional fields do not break old consumers. |
| **Raw delivery and filter on event type** | Queues receive the event itself, not an SNS wrapper,<sup>[[5]](#appendix-c-sources)</sup> and only the types each consumer handles.<sup>[[6]](#appendix-c-sources)</sup> |

### 4.4 Technology

| Area | Used |
|---|---|
| Runtime | .NET 10 |
| AWS | Official AWS SDK for .NET v4 (SNS, SQS) |
| Database | MySQL 8.4 with MySqlConnector (plain SQL, no ORM) |
| Local AWS | A local AWS emulator in Docker (SNS, SQS, SigV4, queue policies) |
| Tests | xUnit v3, Testcontainers (MySQL), NSubstitute |

---

## 5. Test results

### 5.1 Live scenarios

Run by hand against the running services, emulator and MySQL.

| # | Scenario | Expected | Observed | Result |
|---|---|---|---|---|
| 1 | Confirm a booking; then send the same request again | Both consumers handle it once; the repeat returns the same event ID and publishes nothing | As expected | Pass |
| 2 | One consumer stopped while an event is raised | The other consumer handles it; the stopped one handles it after restart | As expected | Pass |
| 3 | SNS paused (broker down) while an event is raised | API still answers 202; relay retries; delivered after SNS returns | 202 in 0.36 s; delivered 5 s after SNS returned | Pass |
| 4 | Invalid request (bad PNR, amount, currency) | 400, nothing saved | As expected | Pass |
| 5 | Consumer handler keeps failing | Retries after 4, 8, 16, 32 s, then DLQ; other consumer unaffected | Retries exactly at those delays; in the DLQ 61 s after the request | Pass |
| 6 | Replay from the DLQ after fixing the cause; then deliver it again | Handled once; the second copy is skipped as a duplicate | As expected | Pass |
| 7 | Malformed messages: bad JSON, missing field, null field, wrong type | Never handled; each ends in the DLQ | All four in the DLQ after 5 deliveries | Pass |
| 8 | 12 parallel requests for the same booking, 3 bookings | One event per booking | 12 × 202, exactly 1 new event per booking | Pass |
| 9 | Event republished from the outbox | Consumers skip it | Skipped as duplicate | Pass |
| 10 | API database down | API answers 503 (nothing saved, caller retries) | As expected; normal again once MySQL returned | Pass |
| 11 | Emulator restarted with events waiting in the outbox | Events delivered after restart, none lost | Both waiting events delivered | Pass |
| 12 | Consumer database down for 100 s (longer than the retry window) | Consumer pauses; no message used up or sent to the DLQ; all handled after recovery | Paused, DLQs empty, all 3 events handled once | Pass |
| 13 | Cancel a booking (second event type on the same topic) | Both consumers handle it on the queue they use for confirmations | As expected | Pass |
| 14 | Schedule a payment status check, due 20 s later | Not published before it is due; handled once after | Published 24.9 s after the request (relay polls every 5 s) | Pass |
| 15 | Payment status stays unknown | Retried with the payment queue's own waits (5, 10, 20 s, 4 deliveries), then DLQ | As expected; in the DLQ about 37 s after it was due (5 + 10 + 20 s of waits) | Pass |
| 16 | Scenario 5 again, at the same time as 15 | Reporting keeps its own waits (4, 8, 16, 32 s, 5 deliveries) | As expected | Pass |
| 17 | Replay both DLQs after fixing the causes | Both handled once | As expected | Pass |
| 18 | API stopped while a delayed check waits; restarted after it is due | Check still published and handled | Published and handled within seconds of the restart | Pass |

> Scenario 12 was added after a gap was found (section 8.1). Scenarios 13–18
> were added with the changes for reuse across services (section 8.5). The
> workers never received a payment event (the subscription filters held).

### 5.2 Automated tests

**136 tests, all passing** (about 76 s for a full run). They start their own
MySQL container and replace SNS and SQS with test doubles.

| Area | Examples of what is covered |
|---|---|
| Event format | Reference UUID v5 values, round trip, every malformed case, unknown fields ignored, non-ASCII text |
| Retry rules | Each backoff delay, total one minute, per-consumer settings, settings SQS cannot apply rejected at startup, retention outlives every message |
| Outbox and relay | Saving, repeat and parallel saves, rollback and commit (MySqlConnector, and EF Core 10 with Oracle's provider), delayed events, SNS failure then recovery, clean-up by age, database down |
| Consumer | Success, several event types on one queue, duplicate, failure at every delivery, handler timeout, malformed messages, type without a handler, in-progress and crashed deliveries, database outage |
| Local setup | One subscription per topic with its type filter; queue policy allows every topic the queue reads |
| Booking API | 202, repeat and parallel calls, validation, SNS down, database down, cancellation, scheduled payment check |

---

## 6. Wolverine evaluation

### 6.1 What Wolverine is

Wolverine<sup>[[7]](#appendix-c-sources)</sup> is an open-source .NET framework
for handling commands and messages, inside one service and between services.
Instead of calling a broker's SDK directly, a service writes plain handler
methods, and Wolverine does the rest:

| Wolverine feature | What it does | How this POC does it instead |
|---|---|---|
| Message handlers | Finds handler methods by convention and generates the code that calls them. Can also act as an in-process mediator. | `IEventHandler<T>` and a small `EventConsumer` |
| Transports | Sends and receives messages over brokers such as AWS SNS and SQS, RabbitMQ, Azure Service Bus and Kafka, behind one API. | Official AWS SDK for SNS and SQS |
| Transactional outbox and inbox | Saves outgoing messages in the service's database in the same transaction as the business change, then sends them; records received messages. | `EventOutbox`, `OutboxRelay` and `processed_events` (plain SQL) |
| Error handling policies | Retries, delayed retries, requeue and moving to a dead-letter queue, set per exception type. | SQS visibility backoff (by default 4, 8, 16, 32 s; set per consumer) and SQS redrive to the DLQ |
| Scheduled messages | Sends a message at a later time. | Delayed events in the outbox: saved with a due time, published when due, no upper limit |
| Message formats | Serializes messages, including a CloudEvents envelope. | `CloudEvent` class |

So Wolverine would have covered most of this POC with configuration instead
of code, which is why it was proposed first and tried before the final design
(version 6.68).

### 6.2 What was found

Testing showed defects that break the guarantees this POC must prove. All five
were found and reproduced in this POC, not taken from other sources.

| # | Defect found | Impact |
|---|---|---|
| W1 | Its CloudEvents writer fails on events that were reloaded from the outbox (for example after a restart), so those events were dead-lettered instead of published. | **Events lost from the normal path** after any restart while events were waiting. |
| W2 | A message it could not read was copied to the DLQ but never deleted from the queue, so it came back every 2 minutes forever. | Endless loop, a growing DLQ and wasted processing. |
| W3 | Its dead-letter replay puts published events back as incoming messages instead of re-sending them. | Replay does not work for failed publishes. |
| W4 | When the database transaction rolled back (a concurrency conflict), the outbox rows were left behind and published on the next restart: 22 duplicate events in one test. | **Events published for changes that never happened.** |
| W5 | The SQS receipt handle is internal, so the visibility of a failed message cannot be changed. | No per-message exponential backoff (4, 8, 16, 32 s) is possible. |

Smaller issues: version 6 needs an extra runtime-compilation package to start;
it creates its own extra dead-letter queue unless that is turned off; and
outbox rows saved with one serializer setting cannot be read after the setting
changes.

### 6.3 Why it failed

**Not the database, and not mainly our code.** The live tests found one bug in
our own code (parallel confirmations of one booking each published an event).
It was fixed before the defects above were confirmed. The causes are:

| Defect | Cause | How sure |
|---|---|---|
| W1 | **A bug in Wolverine.** Its CloudEvents writer needs the original message object in memory. An event reloaded from the outbox has only the stored JSON, so the writer fails. | Confirmed in the Wolverine 6.68 source code |
| W2 | **Wolverine's design.** It copies an unreadable message to its own dead-letter store but does not delete it from the SQS queue. | Reproduced |
| W3 | **Wolverine's design.** Its replay sends the event to local handling, not back to the broker. | Reproduced |
| W4 | **Not confirmed; likely a driver mismatch.** Wolverine's MySQL outbox uses the MySqlConnector driver, while the EF Core provider used here (Oracle's) uses a different driver, MySql.Data. The outbox row may then not join the business transaction (section 6.4). | Reproduced (22 extra events); cause not proven |
| W5 | **Wolverine's design.** The SQS receipt handle is internal, so a message's visibility cannot be changed. | Confirmed |

The database played no part in W1, W2, W3 or W5. MySQL could only be involved
in W4, through the EF Core provider.

**Were the wrong versions used?** No. The POC used the latest stable releases
at the time: Wolverine 6.68.0, .NET 10 and EF Core 10. The constraint is in
the MySQL providers for EF Core. Microsoft does not ship one, and only two
exist:

| EF Core provider for MySQL | Latest stable | EF Core versions | MySQL driver |
|---|---|---|---|
| Pomelo (`Pomelo.EntityFrameworkCore.MySql`) | 9.0.0 | 9 only | MySqlConnector, the same as Wolverine |
| Oracle (`MySql.EntityFrameworkCore`), used by this POC | 10.0.12 | 8, 9 and 10 | MySql.Data, different from Wolverine |

With .NET 10 and EF Core 10, Oracle's provider was the only choice. W1, W2,
W3 and W5 do not depend on any version or provider choice.

**What the POC missed.** When choosing Oracle's provider, the POC did not
check that it uses a different driver from Wolverine's MySQL support. Checking
this before testing would have flagged the W4 risk early. Any future
evaluation should check that the EF Core provider and the messaging library
use the same database driver.

**Why a widely used library failed here.** Every part of this design is
standard practice: the transactional outbox, SNS fan-out to one SQS queue per
consumer with DLQs, CloudEvents (an open standard), idempotent consumers and
MySQL 8. What is less common is this combination *among Wolverine's users*,
and the failure cases this POC tested on purpose:

- **A less common combination for Wolverine.** As far as we know, Wolverine is
  used most with PostgreSQL or SQL Server and its own message format. This POC
  used SNS and SQS with CloudEvents, MySQL through Oracle's EF Core provider
  (the more popular MySQL provider, Pomelo, had no EF Core 10 release), and the
  new .NET 10 and EF Core 10. Fewer users run this mix, so its bugs are found
  later.
- **Failure tests, not exotic ones.** Restarts with events waiting in the
  outbox, rollbacks under contention and malformed messages all happen in
  production, and a delivery guarantee must hold in exactly those cases. They
  are rare in day-to-day traffic, so bugs there can go unnoticed.
- **Stricter rules than its defaults.** Per-message backoff (4, 8, 16, 32 s,
  a documented SQS technique) and using the SQS DLQ for every failure are
  requirements of this design. W2, W3 and W5 are mismatches with Wolverine's design, not bugs.
- **Not reported or retested.** The defects were not reported to the Wolverine
  project, and version 7 (a release candidate at the time) was not tested.

### 6.4 If Wolverine is used: compatible setup

Checked on 9 December 2026 against NuGet, the Wolverine documentation and its
issue tracker.

**Versions**

| Component | Version to use | Notes |
|---|---|---|
| .NET | 10 (LTS) | Supported until November 2028. .NET 9 support ended on 10 November 2026.<sup>[[8]](#appendix-c-sources)</sup> |
| `WolverineFx` | 6.68.1 (latest stable) | Targets .NET 9 and 10. Version 7.0 is still a release candidate (7.0.0-rc.9) and targets .NET 10 and 11.<sup>[[9]](#appendix-c-sources)</sup> |
| `WolverineFx.AmazonSqs`, `WolverineFx.AmazonSns` | 6.68.1 | Same version as `WolverineFx`. |
| `WolverineFx.MySql` | 6.68.1 | Needs MySQL 8.0+ (or MariaDB 10.5+). Uses the **MySqlConnector** driver.<sup>[[10]](#appendix-c-sources)</sup> |
| `WolverineFx.EntityFrameworkCore` | 6.68.1 | On .NET 10 it needs EF Core 10.<sup>[[9]](#appendix-c-sources)</sup> |
| `WolverineFx.RuntimeCompilation` | 6.68.1 | Required since version 6 for Wolverine to start. |

**The MySQL driver problem.** For the outbox to be safe, the business change
and the outbox row must use the same connection and transaction, so EF Core
and Wolverine must use the same MySQL driver:

- Wolverine's MySQL support uses **MySqlConnector**, and its documentation
  examples use the **Pomelo** EF Core provider, which uses the same
  driver.<sup>[[10]](#appendix-c-sources)</sup> But Pomelo's latest stable
  release is 9.0.0, which works only with **EF Core 9**.<sup>[[11]](#appendix-c-sources)</sup>
- Oracle's provider (`MySql.EntityFrameworkCore` 10.0.x) supports **EF Core
  10**, but uses a different driver, **MySql.Data**.<sup>[[12]](#appendix-c-sources)</sup>
  This POC used it, which is the likely cause of W4.

So on .NET 10 there is today **no combination of EF Core, MySQL and Wolverine
that shares one driver**. The options are:

| Option | Works? | Trade-off |
|---|---|---|
| Wait for a Pomelo release for EF Core 10 | Not yet | No release date. |
| Wolverine's MySQL outbox **without EF Core**: write business data with MySqlConnector (for example with Dapper) in the same transaction | Yes, in principle; not tested here | Drops EF Core for services that raise events. |
| PostgreSQL instead of MySQL (Wolverine's most used path) | Yes, in principle; not tested here | Changes the database choice. |
| .NET 9 with EF Core 9 and Pomelo 9 | No | .NET 9 is out of support. |

**What else is needed, whatever the versions** (to avoid W1 to W5):

- **Message format (W1):** use Wolverine's own message format, or a custom
  CloudEvents writer that builds the message from the stored JSON, as this POC
  did. Wolverine's own format can only be read by Wolverine applications.
- **Dead letters (W2):** turn off Wolverine's own SQS dead-letter handling
  (`DisableAllNativeDeadLetterQueues()`) and give each queue an SQS redrive
  policy, so SQS moves failed messages itself.<sup>[[13]](#appendix-c-sources)</sup>
- **Replay (W3):** replay with SQS's own message move task, not Wolverine's
  replay.
- **Backoff (W5):** use Wolverine's retry policies instead of the per-message
  4, 8, 16, 32 s timing, and agree that change.
- **Re-test before adopting:** run scenarios 3, 5, 6, 7, 9, 11 and 12 on the
  chosen versions, and report W1 and W4 to the Wolverine project.

**No release is known to fix W1 to W5.** A search of the Wolverine issue
tracker found no issue matching them.<sup>[[14]](#appendix-c-sources)</sup>
They may be fixed under other titles, so only a re-test can confirm it.

### 6.5 Recommendation

Do not use Wolverine for the event bus. W1 and W4 alone break "no lost events"
and "no events for rolled-back changes", and W5 rules out the agreed retry
timing. The replacement is the official AWS SDK with plain SQL: about 1,500
lines of shared code (comments included), covered by tests, with no
third-party framework risk.

The trade-off is that the team owns this code, and features Wolverine would
have given for free (other brokers, in-process mediator, scheduled messages)
are not included. None of them is needed for the event bus. If Wolverine is
reconsidered later: report W1 and W4 with reproductions, find the cause of W4,
and re-test a newer version against scenarios 3, 5, 6, 7 and 11 first.

### 6.6 PostgreSQL instead of MySQL (tested 10 December 2026)

The database decision has since changed to PostgreSQL, which removes the driver mismatch behind W4
(section 6.4). Before trying Wolverine again, the POC's own library was moved
to PostgreSQL and tested, so a Wolverine trial would start from a working
baseline.

**Versions chosen** (checked against official sources on 10 December 2026)

| Part | Version | Why |
|---|---|---|
| PostgreSQL | **18** (`postgres:18-alpine`, 18.7) | PostgreSQL has no LTS releases; each major version is supported for five years, 18 until November 2030.<sup>[[30]](#appendix-c-sources)</sup> Version 19 was released on 19 November 2026, but Aurora PostgreSQL's newest major is 18 (18.3 and later), so 18 keeps local, tests and production the same.<sup>[[31]](#appendix-c-sources)</sup> |
| Npgsql (driver) | 10.0.4 | Targets .NET 10; supports every PostgreSQL version still in support.<sup>[[32]](#appendix-c-sources)</sup> |
| Npgsql EF Core provider | 10.0.4 | Built for EF Core 10. Version 11.0.0 needs EF Core 11, so it does not fit the target stack.<sup>[[33]](#appendix-c-sources)</sup> |
| Wolverine's PostgreSQL support | `WolverineFx.Postgresql` 6.68.1 | Uses Npgsql 9.0.4 or later (through `Weasel.Postgresql` 9.51.2), so it resolves to the same Npgsql 10.0.4 as EF Core: **one driver**. Not tested yet. |

**What changed in the code.** Only the database layer: the driver
(MySqlConnector to Npgsql), the table scripts (`timestamptz`, `text`, partial
indexes), and SQL syntax (`INSERT IGNORE` to `ON CONFLICT DO NOTHING`,
`UTC_TIMESTAMP(6)` to `clock_timestamp()`, and `DELETE ... LIMIT` to a
sub-select). `FOR UPDATE SKIP LOCKED` works the same. The services, events,
AWS setup and retry rules did not change. One check was made driver-neutral:
Npgsql reports a finished transaction differently from MySqlConnector, and
the outbox now rejects it the same way for both.

**Results**

- **Automated tests:** 136 of 136 pass against PostgreSQL 18, including the
  outbox inside an EF Core 10 transaction with the Npgsql provider (commit,
  rollback, and the row unseen before commit).
- **Live scenarios:** all pass. Confirm and repeat; cancel on the shared
  queues; delayed check published 22 s after the request (due after 20 s);
  36 parallel requests for 3 bookings (all 202, one event per booking); both
  failure demos to their DLQs with their own retry timing, then replayed;
  the reporting database unreachable for about 75 s (consumer paused, DLQ
  empty, all 3 events handled after recovery); the whole database down (503
  in 0.04 s, nothing saved); and a delayed check waiting across an API restart.

**For production on Aurora PostgreSQL:** pick 18 as the engine major and move
to 19 when Aurora offers it; the code uses only standard PostgreSQL features.
Size connection pools for several service instances (each instance opens its
own pool; consider RDS Proxy if instance counts grow).

**Event IDs and ordering (also on this branch).** Two gaps found when
checking the design against the requirements were addressed before the
Wolverine step:

- **Every event has its own ID** (a UUIDv7). The deterministic ID of section 8
  (type + booking) would have dropped real repeats: a second change, a second
  payment or refund, or a passenger cancelled after a flight change for the
  same booking. Retries are now recognised by the client's `Idempotency-Key`
  header (IETF draft "The Idempotency-Key HTTP Header Field"<sup>[[34]](#appendix-c-sources)</sup>),
  which every POST requires. It is stored with the outbox row in the same
  insert, so parallel retries still give one event. A key reused for a
  different request gets 422, which also closes L4.
- **Ordering: tried, then removed.** A per-booking version in each booking
  event (`bookingVersion`, as G1 suggests) with a stale-event check in the
  consumer worked, but no requirement asks for ordering, and the target
  design has events carry IDs and key facts with consumers fetching current
  state from the owning service, which makes late events harmless. It also
  needs the version to come from the booking record, not the caller. It was
  removed to keep the POC to its brief; G1 stays open for the real build.

**Next:** repeat the Wolverine trial on this baseline (section 6.4 lists the
work-arounds W1, W2, W3 and W5 still need).

### 6.7 Wolverine on PostgreSQL (trial 2, 10 December 2026, branch `wolverine`)

The hand-written outbox, relay, consumer and `processed_events` were
replaced by Wolverine 6.68.1 (latest stable; 7.0 is a release candidate)
with its PostgreSQL storage. Everything else stayed: the same events, topics,
queues, DLQs, CloudEvents format, Idempotency-Key rules and retry timings.

**Setup**

| Concern | How it is done with Wolverine |
|---|---|
| Outbox (producer) | `IDbContextOutbox<BookingDbContext>` (EF Core 10, Npgsql 10.0.4): the idempotency key row and the event commit in one transaction; Wolverine then sends to SNS and retries from `wolverine_outgoing_envelopes`. One Npgsql driver for both. |
| Delayed events | `DeliveryOptions.ScheduleDelay`; kept in `wolverine_incoming_envelopes` until due. |
| Inbox (consumer) | Durable inbox: each message is saved, then deleted from SQS; duplicates by envelope ID are dropped. Handled IDs kept 15 days. |
| Retries | `ScheduleRetry(4, 8, 16, 32 s)` from the inbox, then `MoveToErrorQueue` to `<queue>-dlq`. Set per service from `ConsumerOptions`. |
| Wire format | Our own Wolverine serializer and SNS/SQS mapper (about 200 lines) write plain CloudEvents with no Wolverine headers. |
| Handlers | Plain Wolverine handler classes, found by convention. |
| AWS resources | Unchanged: Terraform on AWS, `LocalAwsProvisioner` locally (Wolverine does not set filter policies, queue policies or retention). |

The shared library went from about 1,600 lines plus SQL scripts to about 975
lines; the idempotency code (about 240 lines) moved into the booking service,
where the HTTP concern belongs.

**The earlier defects, re-checked**

| # | Status in 6.68.1 | What this branch does |
|---|---|---|
| W1 | **Still present.** Reproduced: Wolverine's `CloudEventsMapper` throws "Message is null" for an envelope that has only its stored body. Its output also has `"source": null`, which breaks the CloudEvents spec. | Our serializer stores the whole CloudEvent as the envelope body, so a reloaded envelope is sent exactly as saved. |
| W2 | Avoided. | The mapper never throws: a body that is not a CloudEvent is marked `unreadable`, has no handler, and goes to the DLQ through Wolverine's normal path, which deletes it from the queue. |
| W3 | Not used. | Replay is the SQS move task. |
| W4 | **Not seen.** With PostgreSQL, EF Core and Wolverine share Npgsql. 12 parallel requests with one key gave one event; the 11 rolled-back requests sent nothing. | |
| W5 | Avoided. | Retries come from Wolverine's inbox (`ScheduleRetry`), not SQS visibility. |

**New problems found and fixed**

| # | Problem | Fix |
|---|---|---|
| W6 | Wolverine writes dead letters to SQS in its own binary envelope format (base64, with the stack trace and local file paths), not the original message. An SQS move task cannot replay that, and non-.NET tools cannot read it. | The DLQ endpoint uses our mapper: the dead letter is the original CloudEvent, with `exception-type`, `exception-message` and `failed-at` as message attributes. |
| W7 | **A replayed dead letter is silently dropped.** Wolverine records a dead-lettered event as handled in its inbox, so the replayed copy (same ID) is discarded as a duplicate. | A replayed copy carries `failed-at`; the mapper gives it its own inbox ID, derived from the event ID and `failed-at`, so it is handled once (copies of the same replay still share that ID). The listener must request that attribute explicitly. |
| W8 | Wolverine looks up SNS topics by listing them, which the AWS Emulator cannot page. | Locally only, Wolverine may create topics (idempotent). Not an issue on AWS. |
| W9 | It still initialises its default `wolverine-dead-letter-queue` unless the default DLQ name is changed. | Default DLQ name set to the service's own DLQ. |

**Behaviour changes against the hand-written library**

- Retries start up to about 5 s late (Wolverine polls scheduled messages), so
  the failure demo reaches the DLQ after about 77 s instead of 61 s.
- After a crash, events waiting in the outbox are sent only once Wolverine
  declares the dead instance stale (two missed health checks): about 70 s
  after the restart, against 5 s with the hand-written relay. Nothing is lost.
- The API no longer returns the event ID: Wolverine assigns it when sending,
  and the outbox API does not expose it.
- Wolverine adds its own tables and background agents (node registry, leader
  election, durability agent) to each service database.

**Live results** (all pass)

- Fan-out: one confirmation and one cancellation reached both workers as
  plain CloudEvents; retry with the same key gave `"isNew": false`; the same
  key with another request gave 422.
- 12 parallel requests with one key: all 202, one `"isNew": true`, each
  worker handled the event once.
- Duplicate delivery (the same CloudEvent sent twice to a queue): handled
  once, the second discarded by the inbox.
- Malformed messages (not JSON; missing required fields; unknown type): all
  in the DLQ with the original body and the reason, none left in the queue.
- Reporting failure demo: retried at about 4, 8, 16 and 32 s, dead-lettered
  after 77 s as the original CloudEvent, replayed with a move task and handled
  (after fixing W7).
- Payment check: the normal check handled about 20 s after scheduling; the
  unknown-status check retried after 5, 10 and 20 s and was dead-lettered.

- Broker paused, then the API killed with events waiting: with the emulator
  paused, a confirmation answered 202 in 0.75 s and a payment check was
  scheduled; the API was killed with both in its tables. After the emulator
  resumed and the API restarted, the confirmation reached both workers (W1
  fixed: the reloaded event was sent unchanged) and the delayed check ran
  after the restart.
- Booking database unreachable: 503 in 0.35 s, nothing saved; the next
  request after recovery was accepted and delivered once.
- Reporting database unreachable for 85 s: the worker stopped taking
  messages (3 events stayed in its SQS queue, DLQ empty) while Notifications
  handled them; all 3 were handled 12 s after recovery.
- Workers never received payment events (SNS filter policies).

**Automated tests:** 89 of 89 pass (Wolverine's own tracking for what the
API sends, a real PostgreSQL 18 database per test class).

**Verdict.** On PostgreSQL, Wolverine meets every success criterion of this
POC, with two work-arounds that stay in the shared library (the CloudEvents
serializer and mapper, W1 and W6, and the replay ID, W7). It removes the
hand-written outbox, relay and consumer, and adds a framework the team must
learn and upgrade. W1 and W7 should be reported to the Wolverine project and
re-checked on each upgrade; the tests in `CloudEventWireTests` cover both.

---

## 7. Alternatives considered

### 7.1 Comparison

| | **SNS + SQS standard** (chosen) | SNS + SQS FIFO | EventBridge + SQS | Kafka (Amazon MSK) | RabbitMQ (Amazon MQ) |
|---|---|---|---|---|---|
| Fan-out to many consumers | Yes | Yes (FIFO queues only) | Yes (rules) | Yes (consumer groups) | Yes (exchanges) |
| Retries, backoff, DLQ, replay | Built in | Built in | Needs SQS per consumer as well | Build it yourself | Built in |
| Ordering | No | Per group key (for example per booking) | No | Per partition | Per queue |
| Replay of past events (history) | No (DLQ only) | Archive and replay<sup>[[15]](#appendix-c-sources)</sup> | **Archive and replay**<sup>[[16]](#appendix-c-sources)</sup> | **Yes** (retention) | No |
| Delayed delivery | Up to 15 min<sup>[[17]](#appendix-c-sources)</sup> | Up to 15 min (queue level) | Up to 15 min via SQS; longer with Scheduler<sup>[[18]](#appendix-c-sources)</sup> | Build it yourself | Delayed-message plugin |
| Throughput | Practically unlimited | 300–4,500 calls/s per queue in London<sup>[[19]](#appendix-c-sources)</sup> | High (account quotas) | Very high | Depends on broker size |
| Servers to run | None | None | None | Brokers (or Serverless) | Brokers |
| High availability | Built in, across zones | Built in | Built in | 3+ brokers | 3-node cluster |
| Cost at 1M events/month (section 10) | **≈ $5** | ≈ $6 | ≈ $5 | ≈ $450–550 | ≈ $350 (HA cluster) |

### 7.2 Notes on each option

- **SNS + SQS standard (chosen).** Meets every requirement with nothing to
  run. Messages are delivered at least once and in no guaranteed order; both
  are handled in the design (idempotency, and section 9 for ordering).
- **SNS + SQS FIFO.** Gives strict order per booking and removes duplicates
  sent within five minutes of each other.<sup>[[20]](#appendix-c-sources)</sup> But a failing event **blocks every later event for the
  same booking** until it reaches the DLQ, throughput is capped per queue, and
  FIFO topics can only feed FIFO queues. Only worth it if a consumer truly
  needs strict order and cannot compare versions (section 9).
- **EventBridge.** A good fit if the platform later needs replay of past
  events, routing across AWS accounts, SaaS integrations or a schema registry.
  It does not replace SQS: each consumer still needs its own queue for retries
  and its DLQ. Moving later would change only the relay and the provisioning,
  not the consumers.
- **Kafka (MSK).** The best option for ordered, high-volume streams and
  replaying history. Too much for this volume: it costs hundreds of dollars a
  month before any traffic, and retries and DLQs must be built by hand.
- **RabbitMQ (Amazon MQ or self-hosted).** Lower latency and longer delays
  with a plugin. But it is a broker to size, patch and
  monitor, and high availability needs a 3-node cluster. For asynchronous
  events, the latency difference does not matter. Compared with a single-node
  broker, SQS also removes a single point of failure.

---

## 8. Issues found and fixed during the POC

| # | Issue | Fix | Verified by |
|---|---|---|---|
| 8.1 | If a consumer's own database was down, every waiting message used up its retries and went to the DLQ after about a minute. | The consumer now pauses receiving until its database answers again, so waiting messages keep their retries. | Scenario 12; automated tests |
| 8.2 | Queues kept messages for only 4 days (the SQS default<sup>[[19]](#appendix-c-sources)</sup>), so a consumer down for longer would lose events. | Queues now keep messages for 14 days, the SQS maximum, the same as the DLQs. | Queue settings checked live |
| 8.3 | An event with an invalid `time`, or an empty `id` or `type`, was not rejected the same way as other malformed events. | Now rejected as malformed: retried, then sent to the DLQ. | Automated tests |
| 8.4 | A publish timeout was logged as "task was canceled", which hides the cause. | Now logged as "SNS did not answer within 5 seconds". | Scenario 3 re-run |
| 8.5 | The library was shaped for this POC only. Checked against the target architecture, it lacked: (a) the outbox accepted only a MySqlConnector transaction, so it could not join an EF Core 10 transaction (Oracle's provider uses the MySql.Data driver; the same mismatch as Wolverine's W4); (b) one event type per queue, while a service such as reporting receives several; (c) no delayed events for the payment status check; (d) one fixed retry timing for every consumer; (e) topic and queue names inside the shared library. | (a) The outbox takes any `DbTransaction`. (b) One queue per service with a handler per event type, and one filtered subscription per topic. (c) `RaiseAsync(..., delay)` stores a due time in the outbox. (d) Retry settings per consumer, checked at startup. (e) Each service owns its names. The table scripts are also public, for a service's own migrations. **Breaking:** the outbox table gained a `due_at` column, so existing databases need a migration. | Scenarios 13–18; automated tests, including EF Core 10 commit and rollback |

Not built, because nothing in the target architecture needs it: support for
other brokers or databases, sagas, a schema registry, or a package feed for the
library (a project reference is enough until a second repository uses it).
Reference-data cache refresh on every instance (G2) is better served by short
cache lifetimes than by adding broadcast to the library.

---

## 9. Open issues, limitations and gaps

### 9.1 Limitations of this POC

| # | Limitation | Risk | Proposed action |
|---|---|---|---|
| L1 | **Ran on an emulator, not real AWS.** The emulator matched AWS in everything tested (signing, queue policies, redrive, move tasks), but it is not AWS. | Medium | One-day check on a real AWS sandbox account (section 10). |
| L2 | **No load or performance test.** | Low at expected volumes | Short load test during the sandbox check. |
| L3 | **At-least-once handling.** If a consumer crashes after handling but before recording it, the event is handled again. This is true of any broker. | Low | Handlers that must run exactly once write their result in the same transaction as the record. |
| L4 | **Repeated request with different data.** The event ID depends only on the type and booking, so a second request with different amounts returns 202 and the first version is kept. | Low | Return 409 Conflict when the data differs. |
| L5 | **The trigger endpoint has no authentication.** It exists only to drive the POC. | N/A in POC | In production, events are raised inside the owning service, and any HTTP endpoint needs authentication. |
| L6 | **No tracing.** | Medium for operations | Add OpenTelemetry: one trace from the request to every consumer. |

### 9.2 Requirements not yet covered

These come from the target architecture and the event rules. None needs a
different AWS service, but each needs a decision or a small addition.

| # | Requirement | Gap | Suggested approach |
|---|---|---|---|
| G1 | **Order of events for one booking** (held, confirmed, changed, cancelled) | Standard queues do not keep order. | Add a version number per booking to each event; consumers ignore anything older than what they have seen. Use FIFO only for a consumer that cannot do this. |
| G2 | **"Every service refreshes its cache" on reference-data changes** | A queue delivers each message to **one** instance of a service, not all of them. | Use short cache lifetimes, or a broadcast channel for cache clean-up. |
| G3 | **Delayed checks** (for example a payment status check minutes later, with growing delays) | **Covered** (section 8.5). SQS delays are limited to 15 minutes,<sup>[[17]](#appendix-c-sources)</sup> so the delay is kept in the outbox instead, with no limit. Accuracy is about 5 s (the relay's poll). | For a very large number of far-future timers, EventBridge Scheduler<sup>[[18]](#appendix-c-sources)</sup> remains an option. |
| G4 | **Alert when an event fails** | No alarms yet. | CloudWatch alarms on DLQ depth, on the age of the oldest message, and on the relay's "still unpublished" error. Without the DLQ alarm, failed events expire unseen after 14 days: the **one remaining way to lose events**. |
| G5 | **Recovery targets and a standby region** | SNS and SQS are regional. | Keep the outbox in the replicated database: after a failover, the standby relay publishes whatever was not sent. Agree how in-flight queue messages are treated. |
| G6 | **Events carry only IDs and key facts** (never card data or tokens) | Followed by the POC event, but not enforced. | Add it to the event review checklist and to contract tests. |
| G7 | **Event contracts and versions** | Contracts are C# records only. | Publish a JSON Schema per event type and add contract tests; breaking changes get a new version (`.v2`). |
| G8 | **Encryption and least-privilege access** | Not configured in the POC. | Encrypt topics and queues; each service may only publish to its topics or read its own queue. |
| G9 | **Scaling on queue length** | Not tested. | Scale consumers on queue depth and message age. |

---

## 10. Cost analysis

### 10.1 Unit prices

AWS list prices for **EU (London)**, from the AWS Price List API<sup>[[21]](#appendix-c-sources)</sup> on
9 December 2026, in USD, excluding tax.

| Service | Price |
|---|---|
| SQS standard | $0.40 per million requests<sup>[[22]](#appendix-c-sources)</sup> |
| SQS FIFO | $0.50 per million requests<sup>[[22]](#appendix-c-sources)</sup> |
| SNS standard: publish | $0.50 per million requests<sup>[[23]](#appendix-c-sources)</sup> |
| SNS standard: delivery to SQS | No delivery charge<sup>[[24]](#appendix-c-sources)</sup> |
| SNS FIFO | $0.36 per million publishes + $0.0204 per GB; $0.012 per million subscriber messages + $0.0012 per GB<sup>[[23]](#appendix-c-sources)</sup> |
| EventBridge custom events | $1.00 per million events; delivery to targets in the same account is free<sup>[[25]](#appendix-c-sources)</sup> |
| Amazon MQ for RabbitMQ | 3-node `mq.m7g.medium` cluster $0.4744 per hour; single `mq.m7g.medium` $0.1581 per hour; storage $0.116 per GB-month<sup>[[26]](#appendix-c-sources)</sup> |
| Amazon MSK (US East example prices) | `kafka.m7g.large` $0.204 per broker-hour; Serverless $0.75 per cluster-hour plus partition and data charges<sup>[[27]](#appendix-c-sources)</sup> |
| Free tier (every account) | First 1 million SQS requests<sup>[[28]](#appendix-c-sources)</sup> and 1 million SNS requests<sup>[[24]](#appendix-c-sources)</sup> each month |

A request covers up to 64 KB, and up to 10 messages per batch.<sup>[[28]](#appendix-c-sources)</sup> Events here are
well under 1 KB.

### 10.2 Assumptions

- Each event has **3 subscribers** on average.
- Each delivered message costs **3 SQS requests**: send (from SNS), receive and
  delete. This counts SNS's delivery as an SQS request, so it errs on the high
  side.
- **12 consumer instances** (for example 6 services × 2 for availability) each
  long-poll every 20 seconds while idle:<sup>[[29]](#appendix-c-sources)</sup> about **1.56 million requests a month**
  whatever the traffic.
- Failed messages add one request per retry; at a low failure rate this is
  negligible.
- **Not included:** CloudWatch alarms and logs, KMS keys for encryption, data
  transfer outside the region, and the MySQL database (needed by any option).

**Replace the volumes below with real figures** once the event catalogue and
traffic are known. The cost grows in a straight line with events.

### 10.3 Monthly cost of SNS + SQS standard

| Volume | SNS requests | SQS requests | SNS cost | SQS cost | **Total** | With free tier |
|---|---|---|---|---|---|---|
| 100,000 events | 0.1 M | 2.5 M | $0.05 | $0.98 | **$1.03** | $0.58 |
| 1 million events | 1 M | 10.6 M | $0.50 | $4.22 | **$4.72** | $3.82 |
| 10 million events | 10 M | 91.6 M | $5.00 | $36.62 | **$41.62** | $40.72 |

### 10.4 Comparison with the alternatives (monthly)

| Option | 100,000 events | 1 million events | 10 million events | Notes |
|---|---|---|---|---|
| **SNS + SQS standard** | **$1.03** | **$4.72** | **$41.62** | Pay per use only |
| SNS + SQS FIFO | $1.27 | $5.70 | $49.98 | About 20% more |
| EventBridge + SQS | $1.08 | $5.22 | $46.62 | Archive and replay are extra |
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

1. **Adopt SNS + SQS standard queues** with the transactional outbox, one queue
   and DLQ per consumer, and the idempotency table, as built in this POC.
2. **Do not use Wolverine**; use the shared messaging library from this POC
   (official AWS SDK, plain SQL).
3. **Handle ordering only where a consumer needs it** (G1): fetch current
   state from the owning service, or add a per-booking version taken from
   the booking record. Use FIFO only if a consumer truly needs strict order.
4. **Set up alarms before go-live** (G4): DLQ depth above zero, oldest message
   age, and the relay's "still unpublished" error.
5. **Use the outbox's delayed events for scheduled checks** (G3); no extra
   AWS service is needed.
6. **Keep EventBridge as the upgrade path** if replay of past events or
   cross-account routing becomes a requirement.

### Decisions needed from reviewers

| # | Decision | Recommendation |
|---|---|---|
| D1 | Event bus product | SNS + SQS standard |
| D2 | Messaging library | Shared library from this POC; drop Wolverine |
| D3 | How to keep order per booking | Version number in each event |
| D4 | How to refresh caches on every instance | Short cache lifetimes or a broadcast channel |
| D5 | Who owns the DLQ alarms and replay | Operations, with a runbook |

---

## 12. Next steps

| # | Step | Size |
|---|---|---|
| 1 | **Run the POC against a real AWS sandbox account**, repeating scenarios 1–18 and a short load test. | 1–2 days |
| 2 | Terraform module for a topic, and for a consumer's queue, DLQ, subscription, policy and alarms. | 2–3 days |
| 3 | Add OpenTelemetry tracing across the outbox, SNS, SQS and consumers. | 1–2 days |
| 4 | Add a per-booking version to events, and 409 for conflicting repeats. | 1 day |
| 5 | JSON Schema and contract tests per event type. | 1–2 days |
| 6 | DLQ replay runbook for operations. | 0.5 day |
| 7 | Migration for the outbox's new `due_at` column in each service that raises events (`MessagingSchema` gives the scripts). | 0.5 day |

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
| Outbox | A table where the event is saved in the same transaction as the business change; a relay publishes it afterwards. |
| Idempotency | Handling the same event twice has the same effect as handling it once. |
| At-least-once | Every message is delivered, but some may be delivered more than once. |
| Visibility timeout | How long a received SQS message stays hidden from other consumers. |
| Redrive | SQS moving a message to the DLQ after too many deliveries. |
| CloudEvents | An open standard format for describing events. |

## Appendix C. Sources

Facts taken from the web are marked with numbered notes and listed below. All
were accessed on 9 December 2026. Prices come from the AWS Price List API
offer files for EU (London); the public pricing pages show the same rates.
Everything else in this report (test results, timings, the Wolverine defects)
comes from running this POC.

1. AWS Prescriptive Guidance, "Transactional outbox pattern": <https://docs.aws.amazon.com/prescriptive-guidance/latest/cloud-design-patterns/transactional-outbox.html>
2. IETF, RFC 9562, "Universally Unique IDentifiers (UUIDs)": <https://www.rfc-editor.org/rfc/rfc9562>
3. AWS, "Amazon SQS visibility timeout": <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html>
4. CNCF, "CloudEvents specification": <https://github.com/cloudevents/spec>
5. AWS, "Amazon SNS raw message delivery": <https://docs.aws.amazon.com/sns/latest/dg/sns-large-payload-raw-message-delivery.html>
6. AWS, "Amazon SNS message filtering": <https://docs.aws.amazon.com/sns/latest/dg/sns-message-filtering.html>
7. Wolverine (JasperFx): <https://wolverinefx.net/>
8. .NET release metadata (support end dates): <https://builds.dotnet.microsoft.com/dotnet/release-metadata/releases-index.json>
9. NuGet, WolverineFx packages (versions and target frameworks): <https://www.nuget.org/packages/WolverineFx>
10. Wolverine documentation, "MySQL Integration": <https://wolverinefx.net/guide/durability/mysql.html>
11. NuGet, Pomelo.EntityFrameworkCore.MySql (supported EF Core versions): <https://www.nuget.org/packages/Pomelo.EntityFrameworkCore.MySql>
12. NuGet, MySql.EntityFrameworkCore (Oracle; depends on MySql.Data): <https://www.nuget.org/packages/MySql.EntityFrameworkCore>
13. Wolverine documentation, "SQS dead letter queues": <https://wolverinefx.net/guide/messaging/transports/sqs/deadletterqueues.html>
14. Wolverine issue tracker: <https://github.com/JasperFx/wolverine/issues>
15. AWS, "Amazon SNS FIFO topics": <https://docs.aws.amazon.com/sns/latest/dg/sns-fifo-topics.html>
16. AWS, "Archiving and replaying events in Amazon EventBridge": <https://docs.aws.amazon.com/eventbridge/latest/userguide/eb-archive.html>
17. AWS, "Amazon SQS delay queues": <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-delay-queues.html>
18. AWS, "What is Amazon EventBridge Scheduler?": <https://docs.aws.amazon.com/scheduler/latest/UserGuide/what-is-scheduler.html>
19. AWS, "Amazon SQS message quotas" (FIFO throughput by region, retention): <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/quotas-messages.html>
20. AWS, "Exactly-once processing in Amazon SQS": <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/FIFO-queues-exactly-once-processing.html>
21. AWS, "Using the AWS Price List bulk API": <https://docs.aws.amazon.com/awsaccountbilling/latest/aboutv2/using-the-aws-price-list-bulk-api.html>
22. AWS Price List API, Amazon SQS, EU (London): <https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSQueueService/current/eu-west-2/index.json>
23. AWS Price List API, Amazon SNS, EU (London): <https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonSNS/current/eu-west-2/index.json>
24. AWS, "Amazon SNS pricing" (free tier, no charge for deliveries to SQS): <https://aws.amazon.com/sns/pricing/>
25. AWS Price List API, Amazon EventBridge, EU (London): <https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AWSEvents/current/eu-west-2/index.json>
26. AWS Price List API, Amazon MQ, EU (London): <https://pricing.us-east-1.amazonaws.com/offers/v1.0/aws/AmazonMQ/current/eu-west-2/index.json>
27. AWS, "Amazon MSK pricing" (US East example prices): <https://aws.amazon.com/msk/pricing/>
28. AWS, "Amazon SQS pricing" (free tier, 64 KB request size, batches): <https://aws.amazon.com/sqs/pricing/>
29. AWS, "Amazon SQS short and long polling": <https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-short-and-long-polling.html>
30. PostgreSQL, "Versioning policy": <https://www.postgresql.org/support/versioning/>
31. AWS, "Release calendars for Aurora PostgreSQL": <https://docs.aws.amazon.com/AmazonRDS/latest/AuroraPostgreSQLReleaseNotes/aurorapostgresql-release-calendar.html>
32. Npgsql, "Compatibility notes": <https://www.npgsql.org/doc/compatibility.html>
33. NuGet, Npgsql.EntityFrameworkCore.PostgreSQL (versions and dependencies): <https://www.nuget.org/packages/Npgsql.EntityFrameworkCore.PostgreSQL>
34. IETF, "The Idempotency-Key HTTP Header Field" (Internet-Draft): <https://datatracker.ietf.org/doc/draft-ietf-httpapi-idempotency-key-header/>
