# Event services

Four services that share no database and talk through NATS JetStream. A robot reports readings and mission progress
over HTTP, operators create and assign missions over REST, alerts are raised from the readings, and the console
rebuilds its view from the events. The interesting part is what happens when a piece of this dies in the middle of
its work.

In <!--v:chaos.all_trials-->95<!--/v--> failure trials (<!--v:chaos.scenarios-->16<!--/v--> kinds of fault, <!--v:chaos.all_events-->249,731<!--/v--> events and <!--v:chaos.all_missions-->11,418<!--/v--> missions sent) the final state was
compared with a record kept by the load generator: <!--v:chaos.lost-->0<!--/v--> events lost, <!--v:chaos.duplicates-->0<!--/v--> duplicate effects, <!--v:chaos.order-->0<!--/v--> ordering errors.
The stack sustains <!--v:load.telemetry_rate-->1,250<!--/v--> readings/s at <!--v:load.telemetry_p50-->28 ms<!--/v--> median and <!--v:load.telemetry_p99-->157 ms<!--/v--> p99 from the scheduled send to the
committed effect, and <!--v:load.missions_rate-->75<!--/v--> mission events/s in every trial with every one flushed to disk twice on the way.

## Scope

The vehicles are simulated and everything, load generator included, runs on one laptop: one node per broker, one
instance per database. Every number here is printed by `scripts/events/report.py` from the files in `results/events/`.

## Architecture

```mermaid
flowchart LR
  V[vehicles] -- "POST /v1/telemetry, /v1/progress" --> I[ingest]
  O[operator / web page] -- "create, assign, cancel, query" --> D[dispatch]
  subgraph T["nats-telemetry (flush every 1 s)"]
    TS[(TELEMETRY)]
    TD[(DLQ_TELEMETRY)]
  end
  subgraph C["nats-core (flush before every ack)"]
    PS[(PROGRESS)]
    MS[(MISSIONS)]
    AS[(ALERTS)]
    CD[(DLQ)]
  end
  I --> TS --> A[alerts]
  I --> PS --> D
  D --- DDB[(dispatch-db)]
  D -- outbox --> MS --> A
  A --- ADB[(alerts-db)]
  A -- outbox --> AS --> D
  MS --> W[console]
  AS --> W
```

| service | owns | does |
|---|---|---|
| `ingest` | nothing | authenticates and validates, publishes, answers 202 after the broker has acknowledged every event |
| `dispatch` | missions, history, idempotency keys, outbox, inbox | mission REST API and state machine; applies progress reports and fault alerts |
| `alerts` | robot state, robot timeline, alerts, outbox, inbox | current state per robot; opens and clears alerts |
| `console` | nothing (rebuilt from the streams at start) | the existing API; serves the mission and alert view to the web page |

A fault reading shows the whole loop: ingest publishes it, alerts opens an alert, dispatch fails the robot's active
mission because of the alert, and alerts and the console both receive the mission change.

## Guarantees

**Every accepted event has its database effect once** (effectively-once effects). Delivery is at least once: the
broker and the clients both repeat themselves, and the receiving transaction makes the repeats harmless.

| step | mechanism | what a crash there leaves |
|---|---|---|
| client to ingest | the client chooses the event id and repeats the same request until it is answered | at worst a second copy with the same id |
| ingest to broker | 202 follows the broker's acknowledgement; a full or absent broker gives 503 | nothing accepted that is not stored |
| broker to database | effect and inbox row (event id) in one transaction, acknowledgement after the commit | redelivery, which finds the inbox row |
| database to broker | state change and outbox row in one transaction; a relay publishes and then marks | a second copy with the same id |
| two operators, one mission | `UPDATE ... WHERE version = $n`, version from `If-Match` | one wins, the other gets 412 |

**Order.** Each robot's mission events carry a counter assigned under a row lock in dispatch. The consumer applies
`last + 1` and nothing else, so order survives redelivery, overlapping relays and shuffled streams. Progress events
are ordered per mission. Readings are not held back: the newest one wins, older ones are counted.

**A missing event.** If event 7 of a robot is in the dead-letter stream, events 8 and up of that robot are stored in
`holdback` and acknowledged. Other robots carry on. After 10 s the robot counts as blocked: the
`roc_events_holdback_blocked_keys` metric rises and the `EventKeyBlocked` alert fires. Then one of three things
happens, and each has a test:

1. the dead letter is replayed, the gap fills, and the held events are applied in order;
2. an operator skips the gap (`POST /v1/admin/holdback/{scope}/{key}/skip`);
3. after 15 minutes it is skipped automatically.

A skip is written to `gap_skips`, logged, counted and raised as an alert. If the missing event turns up later, it goes
into the history and totals and leaves the newer state alone.

**How long duplicates are recognised.** Inbox rows are kept for longer than the longest way back: 3 days for readings
(stream 1 day + dead-letter stream 1 day), 45 days for everything else (at most 7 + 30 days). Start-up fails if the
configured windows break that rule. An event older than the window is dead-lettered instead of applied, and ingest
refuses readings stamped more than a day ago. The broker's own duplicate detection covers 2 minutes; it saves work and
nothing depends on it.

**Durability.** The core broker runs with `sync_interval: always`, so an acknowledged mission, alert or progress event
has been flushed to disk. PostgreSQL runs with its default synchronous commit. The telemetry broker flushes once a
second: a killed process loses nothing, because the data is already in the kernel's page cache, while a power cut or
kernel crash can lose about the last second of acknowledged readings. The SIGKILL experiments below exercise process
death. They say nothing about power loss, which was not tested. There is one copy of each stream, so a lost disk is a
lost stream.

## Why NATS JetStream, and why two servers

It has what this design needs in one small server: durable pull consumers with explicit acknowledgement and delayed
negative acknowledgement, per-message redelivery counts, per-account subject permissions, streams that refuse
publishers when full, and an Alpine image of a few tens of MB. Kafka's partitions would give per-key order for free, at the
price of head-of-line blocking per partition and a much larger footprint; RabbitMQ has no replayable log to rebuild
the console from.

NATS acknowledges a write after it reaches the page cache and flushes every two minutes by default, which
[its documentation](https://docs.nats.io/reference/config/jetstream/sync_interval) states and
[Jepsen's NATS 2.12.1 report](https://jepsen.io/analyses/nats-2.12.1) demonstrates. Flushing every write fixes that and has
a price, measured by `scripts/events/bench_broker.py` over <!--v:broker.repeats-->5<!--/v--> repeats, median (min to max). A 4 KB `fdatasync`
on the same disk takes <!--v:broker.fsync-->p50 2.33 ms, p99 5.09 ms<!--/v-->.

<!--v:broker.table-->
| sync_interval | retention | publish/s | consume and ack/s |
|---|---:|---:|---:|
| `always` | interest | 442 (434 to 446) | 431 (152 to 445) |
| `always` | limits | 414 (402 to 429) | 38,418 (35,098 to 41,339) |
| `1s` | interest | 30,835 (29,592 to 30,940) | 41,569 (41,046 to 42,823) |
| `1s` | limits | 31,613 (25,877 to 31,981) | 43,029 (30,492 to 44,626) |
<!--/v-->

The server flushes once per message, with no group commit. With interest retention every acknowledgement deletes a
message, which is one more flush, so consuming becomes as slow as publishing. That led to the split: missions, alerts
and progress go through a server that always flushes and keeps messages by age, readings through one that flushes every
second and deletes on acknowledgement. A reading is replaced by the next one 100 ms later; a mission change is not.

## Failure experiments

`scripts/events/chaos.py` runs <!--v:chaos.vehicles-->20<!--/v--> vehicles through the public APIs, injects one fault while events are flowing, removes it,
waits until every queue is empty and compares. The table has <!--v:chaos.per_scenario-->5<!--/v--> trials per fault. The load generator writes each event to a ledger before sending it and
runs outside every service; `check.py` compares the ledger with the databases, the console view and the dead-letter
streams. Network faults use `tc netem` inside the service's network namespace, on the interface to the broker.
The vehicles met <!--v:chaos.unanswered-->12,422<!--/v--> refused, timed-out or reset requests during the faults and repeated each until it was answered.

<!--v:chaos.table-->
| fault | trials passed | events sent | lost | duplicate effects | out of order | peak backlog | recovery (s) | backlog drained (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| SIGKILL ingest | 5/5 | 14,861 | 0 | 0 | 0 | 614 (455 to 750) | 1.36 (1.15 to 1.38) | 2.21 (1.84 to 2.9) |
| SIGKILL dispatch | 5/5 | 13,698 | 0 | 0 | 0 | 219 (53 to 405) | 1.53 (1.51 to 1.8) | 1.8 (1.72 to 5.56) |
| SIGKILL alerts | 5/5 | 12,932 | 0 | 0 | 0 | 1,117 (939 to 1,205) | 2.57 (1.5 to 2.71) | 3.86 (3.34 to 7.64) |
| SIGKILL console | 5/5 | 12,979 | 0 | 0 | 0 | 9 (7 to 357) | kept running | 0.02 (0 to 0.04) |
| SIGKILL core broker | 5/5 | 14,336 | 0 | 0 | 0 | 360 (47 to 706) | 0.64 (0.51 to 0.87) | 0.82 (0.51 to 1.03) |
| SIGKILL telemetry broker | 5/5 | 12,322 | 0 | 0 | 0 | 384 (121 to 874) | 0.84 (0.36 to 1.02) | 1.44 (0.69 to 6.37) |
| SIGKILL dispatch database | 5/5 | 13,376 | 0 | 0 | 0 | 64 (35 to 432) | 1.66 (1.59 to 1.75) | 2.11 (1.7 to 6.65) |
| SIGKILL alerts database | 5/5 | 13,574 | 0 | 0 | 0 | 1,124 (988 to 1,590) | 1.8 (1.57 to 2.81) | 7.47 (4.49 to 8.09) |
| 100 ms ±20 ms and 5% loss, dispatch to core broker | 5/5 | 11,690 | 0 | 0 | 0 | 41 (15 to 355) | kept running | 0.06 (0.01 to 0.54) |
| 100 ms ±20 ms and 5% loss, alerts to telemetry broker | 5/5 | 12,793 | 0 | 0 | 0 | 151 (52 to 424) | kept running | 0.48 (0.43 to 2.54) |
| partition, ingest from telemetry broker | 5/5 | 14,945 | 0 | 0 | 0 | 1,089 (958 to 1,572) | 1.02 (0.89 to 4.63) | 2.86 (2.52 to 9.22) |
| partition, dispatch from core broker | 5/5 | 13,429 | 0 | 0 | 0 | 199 (104 to 378) | 1.19 (0.47 to 1.43) | 2.65 (1.44 to 3.82) |
| partition, alerts from core broker | 5/5 | 12,319 | 0 | 0 | 0 | 323 (234 to 432) | 0.52 (0.48 to 2.31) | 3.13 (2.1 to 4.09) |
| backlog shuffled, 50% duplicated | 5/5 | 13,637 | 0 | 0 | 0 | 2,975 (2,547 to 3,097) | 0.89 (0.02 to 1.02) | 5.97 (4.41 to 7.94) |
| poison event, dead-lettered and replayed | 5/5 | 12,531 | 0 | 0 | 0 | 16 (9 to 555) | 0.01 (0.01 to 0.05) | 0.01 (0.01 to 0.05) |
| slow consumer (+20 ms per robot-state write) | 5/5 | 12,422 | 0 | 0 | 0 | 1,153 (1,068 to 1,640) | kept running | 3.58 (3.06 to 4.51) |
<!--/v-->

Median (min to max) over the trials. *Recovery* runs from removing the fault until the affected consumer's
acknowledged position moves again, or ingest answers 202; for killed containers it includes starting the container and
the service, and it can include a timer that has to run out first: 5 s nominal until the broker redelivers what a dead
consumer had in hand, 1 s before events returned during a database outage come back, 0.25 s between
reconnects. *Backlog drained* runs until every consumer has been back at its pre-fault lag for a second, with the
load still running. During the poison trials one robot waits in `holdback`, which is not broker lag. The slowest recovery was
<!--v:chaos.worst_recovery-->4.63 s (partition, ingest from telemetry broker)<!--/v-->.

**What zero means here.** No trial out of <!--v:chaos.all_trials-->95<!--/v--> lost or duplicated anything. With 95% confidence that puts the chance of a
violation in such a trial below <!--v:chaos.bound-->3.1%<!--/v-->; events within a trial share its fault, so counting them one by one would overstate
the evidence. <!--v:chaos.replaced-->15<!--/v--> trials are not in the table: both broker kills and the ingest partition were run again in full after
their recovery times turned out to be measured wrongly (the broker being up, or an unaffected kind of event, counted as
recovery). The first runs passed as well and are kept in `results/events/chaos_replaced.json`.

**The checker is tested too.** `check_selftest.py` seeds faults into a live stack after a clean run, and
<!--v:selftest.caught-->6 of 6<!--/v--> were reported as the right kind of violation:

<!--v:selftest.table-->
| seeded fault | reported as |
|---|---:|
| lost telemetry event | `lost_events` |
| telemetry event counted twice | `duplicate_effects` |
| mission change applied twice | `duplicate_effects`, `order_errors` |
| lost mission change | `lost_events` |
| mission changes applied out of order | `order_errors` |
| extra mission | `missing_or_extra_missions` |
<!--/v-->

**So are the tests.** `mutation_check.py` breaks one guarantee at a time in a copy of the code. The tests caught
<!--v:mutations.caught-->27<!--/v--> of <!--v:mutations.total-->27<!--/v-->:

<!--v:mutations.table-->
| mutation | caught by |
|---|---:|
| the inbox lookup is ignored: every delivery is applied (`no_dedupe`) | `test_duplicate_events_have_one_effect` |
| the inbox row is committed on its own, before the effect (`dedupe_outside_transaction`) | `test_crash_before_commit_redelivers_and_crash_after_commit_does_not_repeat` |
| messages are acknowledged before they are processed (`ack_before_commit`) | `test_crash_before_commit_redelivers_and_crash_after_commit_does_not_repeat` |
| dispatch publishes directly inside the transaction and skips the outbox (`publish_before_commit`) | `test_rolled_back_change_publishes_nothing` |
| outbox rows are marked published although the broker did not confirm (`mark_before_confirm`) | `test_events_committed_while_the_broker_is_away_are_published_later` |
| the UPDATE no longer compares the mission version (`no_version_check`) | `test_concurrent_changes_to_one_version_let_exactly_one_win` |
| the version sent by the client is ignored (`no_if_match_check`) | `test_if_match_is_required_and_checked` |
| every starting replica runs the whole schema again (`schema_always_applied`) | `test_a_starting_replica_does_not_wait_for_open_transactions` |
| a request that loses a deadlock answers 500 (`lost_race_is_an_error`) | `test_create_that_loses_a_deadlock_asks_for_a_retry` |
| events are applied in arrival order (`no_holdback`) | `test_shuffled_and_duplicated_history_is_applied_in_order` |
| held events stay held after the gap is filled (`holdback_never_released`) | `test_shuffled_and_duplicated_history_is_applied_in_order` |
| an event that arrives after its gap was skipped is applied as if it were new (`late_event_overwrites`) | `test_operator_skip_is_recorded_and_a_later_replay_does_not_overwrite_newer_state` |
| gaps are skipped without a record (`silent_skip`) | `test_gap_is_skipped_automatically_after_the_deadline_and_leaves_a_record` |
| a late reading replaces newer robot state (`old_reading_wins`) | `test_late_readings_are_counted_and_do_not_overwrite_newer_state` |
| a failing event is acknowledged without a copy in the dead-letter stream (`dead_letter_dropped`) | `test_failing_event_is_retried_with_backoff_then_dead_lettered_and_replayed` |
| the first failure is final (`no_retry`) | `test_failing_event_is_retried_with_backoff_then_dead_lettered_and_replayed` |
| a message that kills the process is retried for ever (`no_delivery_cap`) | `test_message_that_kills_the_process_hits_the_delivery_cap` |
| a replay reuses the broker message id and is dropped as a duplicate (`replay_with_old_id`) | `test_dead_lettered_event_blocks_one_robot_and_replay_restores_order` |
| events older than the dedupe window are processed (`expired_ids_accepted`) | `test_late_replay_is_ignored_until_the_window_ends_and_refused_after_it` |
| consumption is not paused while the database is away (`outage_spins`) | `test_database_outage_does_not_fill_the_dead_letter_stream` |
| ingest answers 202 although the broker refused the event (`no_back_pressure`) | `test_back_pressure_full_stream_refuses_and_recovers` |
| publishing drops the trace context (`trace_not_forwarded`) | `test_one_trace_from_a_telemetry_request_to_the_console` |
| the console feed ends at the first error, without anyone noticing (`feed_dies_with_broker`) | `test_console_view_follows_again_after_the_broker_was_killed` |
| any signed-in account may use any endpoint (`role_check_removed`) | `test_roles` |
| a robot token may report for other robots (`robot_impersonation`) | `test_roles` |
| a required event field becomes optional without a new version (`schema_drift`) | `test_events_contract.py` |
| ingest makes up the event id, so a client resend is a new event (`server_side_event_id`) | `test_client_resend_after_lost_response_is_recognised` |
<!--/v-->

## Throughput and latency

Open loop: requests go out on schedule whatever happened to the earlier ones, and latency counts from the scheduled
time. The end point is PostgreSQL's commit timestamp of the transaction with the effect. The offered rate, every
duration and every latency use one clock, `CLOCK_MONOTONIC_RAW` of the one host; commit timestamps are converted to it.
Time stamps carried inside events are for ordering and display and are never subtracted. A step is sustained when 97% of
its events were committed before it ended. Values are the median (min to max) of the repeats.
Setup: <!--v:load.setup-->12 hardware threads, kernel 6.18.58.1-microsoft-standard-WSL2, one CPU per container, 15 s per step, 3 repeats, broker sync core=always telemetry=1s, load average before the run 1.73<!--/v-->.
Measured at commit `<!--v:load.commit-->769d965<!--/v-->`. The service code has changed since then in places that
[this diff](../results/events/code_since_timing.diff) shows in full: how the schema is applied at start-up, the answer to a request that loses a
database race, and a time-stamp check on tokens that was dropped. Consumers, outbox, ordering, broker access and the SQL of every request are the same, so
the timings were not repeated. Trials repeated because other programs were using the CPU, by the rule in
`scripts/events/measure_env.py`: <!--v:load.repeated-->0<!--/v--> load steps, <!--v:chaos.repeated-->0<!--/v--> fault trials.

**Why that clock.** On this machine the wall clock is stepped forward again and again (<!--v:clock.steps-->28<!--/v--> steps of
<!--v:clock.size-->1.2 to 1.9 s<!--/v--> during the <!--v:clock.runs-->51<!--/v--> load trials below), and `CLOCK_MONOTONIC`, which is slewed, runs slow against the raw one. A latency
taken across a step has a false tail of the same length, and a disk probe that uses the wall clock shows a matching false stall.
All measurements therefore use the raw clock (`scripts/events/clock.py`, with a test for a step); data taken before that was
discarded. Steps that happened during a trial are listed in the result files.

A separate thread flushes 4 KB to the same disk ten times a second during each step. The column *slowest disk flush* shows
its worst case, since one slow flush delays everything queued behind it.

### Readings: scheduled send to robot state committed by alerts

<!--v:load.telemetry_table-->
| offered/s | committed/s | end-to-end p50 | end-to-end p99 | HTTP p99 | runs sustained | slowest disk flush | CPU (100% = the container's limit) |
|---|---:|---:|---:|---:|---:|---:|---:|
| 100 | 100 (100 to 100) | 15 ms (15 ms to 15 ms) | 25 ms (24 ms to 37 ms) | 10 ms (10 ms to 11 ms) | 3/3 | 16 ms (16 ms to 247 ms) | alerts 10%, ingest 8%, alerts-db 6% |
| 250 | 250 (250 to 250) | 13 ms (13 ms to 13 ms) | 17 ms (16 ms to 17 ms) | 9.6 ms (9.4 ms to 9.9 ms) | 3/3 | 2.8 ms (2.4 ms to 10 ms) | alerts 18%, ingest 12%, alerts-db 11% |
| 500 | 500 (500 to 500) | 12 ms (11 ms to 12 ms) | 31 ms (28 ms to 36 ms) | 7.8 ms (7.5 ms to 8.0 ms) | 3/3 | 2.3 ms (2.3 ms to 3.0 ms) | alerts 31%, alerts-db 19%, ingest 18% |
| 750 | 750 (750 to 750) | 12 ms (12 ms to 12 ms) | 52 ms (45 ms to 54 ms) | 12 ms (8.2 ms to 12 ms) | 3/3 | 2.9 ms (2.2 ms to 4.8 ms) | alerts 43%, alerts-db 28%, ingest 26% |
| 1,000 | 999 (998 to 999) | 12 ms (12 ms to 18 ms) | 91 ms (90 ms to 117 ms) | 14 ms (12 ms to 16 ms) | 3/3 | 2.6 ms (2.3 ms to 5.0 ms) | alerts 54%, alerts-db 36%, ingest 32% |
| 1,250 | 1,248 (1,245 to 1,249) | 28 ms (25 ms to 523 ms) | 157 ms (147 ms to 732 ms) | 22 ms (21 ms to 40 ms) | 3/3 | 12 ms (2.6 ms to 17 ms) | alerts 58%, alerts-db 40%, ingest 38% |
| 1,500 | 1,294 (1,237 to 1,330) | 1258 ms (982 ms to 1881 ms) | 2214 ms (2016 ms to 2933 ms) | 39 ms (33 ms to 112 ms) | 0/3 | 16 ms (16 ms to 240 ms) | alerts 55%, ingest 44%, alerts-db 40% |
| 2,000 | 1,360 (1,331 to 1,403) | 3486 ms (3216 ms to 3667 ms) | 6798 ms (6022 ms to 7027 ms) | 188 ms (168 ms to 221 ms) | 0/3 | 12 ms (10 ms to 224 ms) | alerts 58%, ingest 55%, alerts-db 43% |
<!--/v-->

**Bottleneck: the alerts consumer handles readings one after another.** At <!--v:load.telemetry_over-->1,500<!--/v--> readings/s offered, alerts and its database
together use <!--v:load.telemetry_serial-->102%<!--/v--> of one CPU, although each may use a whole one: while one works the other waits. The backlog
collects in the stream, where it is durable and visible as consumer lag. An earlier version ran two alert queries for every
reading, also when nothing had changed; keeping the open rules in the robot's row removed them.

**The tail.** The p99 grows with the rate long before saturation. It arises after ingest: HTTP answers stay fast and the disk was
quiet in these trials, so the time passes between the broker and the commit in alerts. The consumer commits up to 64 events
in one transaction, which makes the first wait for the last. That is the likely cause; it was not isolated by an experiment.

### Missions: scheduled send to the change committed by alerts

A progress report passes ingest, the core broker, dispatch and its database, the outbox, the core broker again, and
alerts and its database: two broker flushes and two commits. *Command* is create and assign over REST.

<!--v:load.missions_table-->
| offered/s | committed/s | command p50 | command p99 | full path p50 | full path p99 | runs sustained | slowest disk flush | CPU (100% = the container's limit) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 10 | 10 (10 to 10) | 11 ms (8.3 ms to 12 ms) | 13 ms (12 ms to 21 ms) | 32 ms (32 ms to 34 ms) | 40 ms (37 ms to 50 ms) | 3/3 | 2.5 ms (2.5 ms to 3.0 ms) | dispatch 10%, alerts 8%, ingest 8% |
| 25 | 25 (25 to 25) | 8.6 ms (8.4 ms to 8.8 ms) | 24 ms (11 ms to 26 ms) | 30 ms (30 ms to 30 ms) | 37 ms (36 ms to 39 ms) | 3/3 | 14 ms (2.5 ms to 17 ms) | dispatch 15%, alerts 12%, nats-core 12% |
| 50 | 49.9 (49.9 to 49.9) | 7.6 ms (7.3 ms to 8.2 ms) | 30 ms (16 ms to 36 ms) | 30 ms (29 ms to 30 ms) | 46 ms (42 ms to 47 ms) | 3/3 | 14 ms (14 ms to 16 ms) | dispatch 25%, alerts 20%, nats-core 18% |
| 75 | 74.8 (74.8 to 74.8) | 7.2 ms (6.8 ms to 7.3 ms) | 37 ms (27 ms to 215 ms) | 31 ms (31 ms to 32 ms) | 62 ms (53 ms to 70 ms) | 3/3 | 18 ms (14 ms to 195 ms) | dispatch 36%, alerts 26%, nats-core 24% |
| 100 | 97.8 (83.8 to 99.7) | 6.9 ms (6.7 ms to 7.3 ms) | 41 ms (37 ms to 101 ms) | 37 ms (34 ms to 143 ms) | 934 ms (91 ms to 5261 ms) | 2/3 | 309 ms (14 ms to 437 ms) | dispatch 36%, alerts 28%, ingest 26% |
| 150 | 149 (149 to 150) | 6.9 ms (6.7 ms to 7.7 ms) | 64 ms (48 ms to 448 ms) | 34 ms (34 ms to 36 ms) | 151 ms (117 ms to 826 ms) | 3/3 | 244 ms (15 ms to 422 ms) | dispatch 45%, ingest 38%, alerts 36% |
| 200 | 181 (62.2 to 199) | 7.6 ms (7.4 ms to 18 ms) | 147 ms (113 ms to 147 ms) | 75 ms (66 ms to 7183 ms) | 1119 ms (440 ms to 8783 ms) | 1/3 | 72 ms (16 ms to 87 ms) | dispatch 46%, ingest 44%, alerts 35% |
| 300 | 120 (17.9 to 133) | 13 ms (10 ms to 65 ms) | 572 ms (343 ms to 1824 ms) | 5184 ms (5003 ms to 15.1 s) | 5707 ms (5351 ms to 17.6 s) | 0/3 | 16 ms (15 ms to 556 ms) | ingest 63%, dispatch 30%, dispatch-db 21% |
| 400 | 45.8 (42.9 to 46.3) | 648 ms (599 ms to 2572 ms) | 3258 ms (2811 ms to 11.3 s) | 22.4 s (9820 ms to 23.0 s) | 23.1 s (11.0 s to 24.4 s) | 0/3 | 323 ms (209 ms to 910 ms) | ingest 74%, nats-core 16%, dispatch 15% |
<!--/v-->

**Bottleneck: flushes on the core broker.** Each progress event is stored there twice, as the report and as the mission change. The
broker's disk writes follow the load at <!--v:load.flush_ratio-->2.4 to 2.6<!--/v--> per event and level off near <!--v:load.flush_peak-->486<!--/v--> per second, which matches the
flush-per-message rate in the broker table above. No CPU limit is reached. Past that point events queue inside the broker,
publishes can time out after 2 s, and clients repeat them.

Changing the flush policy and nothing else moves the limit. With the core broker flushing once a second the same path sustains
<!--v:fast.rate-->300<!--/v--> events/s at <!--v:fast.p50-->95 ms<!--/v--> median and <!--v:fast.p99-->338 ms<!--/v--> p99, and then stops where the readings do, with a consumer and its database
taking turns:

<!--v:fast.missions_table-->
| offered/s | committed/s | command p50 | command p99 | full path p50 | full path p99 | runs sustained | slowest disk flush | CPU (100% = the container's limit) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 50 | 49.9 (49.9 to 49.9) | 7.5 ms (7.4 ms to 7.5 ms) | 18 ms (16 ms to 21 ms) | 24 ms (24 ms to 24 ms) | 38 ms (35 ms to 46 ms) | 3/3 | 16 ms (15 ms to 16 ms) | dispatch 24%, alerts 20%, ingest 14% |
| 100 | 99.8 (99.8 to 99.8) | 6.4 ms (6.4 ms to 7.3 ms) | 40 ms (38 ms to 189 ms) | 26 ms (26 ms to 26 ms) | 55 ms (49 ms to 89 ms) | 3/3 | 15 ms (15 ms to 114 ms) | dispatch 38%, alerts 28%, ingest 27% |
| 200 | 200 (200 to 200) | 7.4 ms (7.3 ms to 7.4 ms) | 116 ms (114 ms to 191 ms) | 21 ms (21 ms to 21 ms) | 113 ms (108 ms to 116 ms) | 3/3 | 2.4 ms (2.3 ms to 3.1 ms) | dispatch 54%, ingest 45%, alerts 42% |
| 300 | 298 (295 to 298) | 15 ms (14 ms to 31 ms) | 1182 ms (217 ms to 1272 ms) | 95 ms (92 ms to 99 ms) | 338 ms (311 ms to 402 ms) | 3/3 | 2.6 ms (2.6 ms to 2.9 ms) | ingest 60%, dispatch 57%, dispatch-db 45% |
| 400 | 303 (302 to 305) | 504 ms (498 ms to 565 ms) | 3019 ms (2889 ms to 3148 ms) | 1520 ms (1495 ms to 1566 ms) | 2488 ms (2487 ms to 2502 ms) | 0/3 | 7.4 ms (2.8 ms to 213 ms) | ingest 68%, dispatch 58%, dispatch-db 46% |
| 600 | 306 (296 to 306) | 2713 ms (2693 ms to 2738 ms) | 4838 ms (4740 ms to 4888 ms) | 4402 ms (4143 ms to 4572 ms) | 8337 ms (8123 ms to 8772 ms) | 0/3 | 18 ms (2.7 ms to 214 ms) | ingest 95%, dispatch 59%, dispatch-db 46% |
<!--/v-->

**Trials at one rate differ,** and success does not fall steadily with the rate, because the limit is the disk's and the disk varies. These
are the single trials around the limit, with the median of the independent flush probe:

<!--v:load.trials_table-->
| offered/s, trial | committed/s | sustained | full path p99 | median disk flush | core broker disk writes/s | requests repeated |
|---|---:|---:|---:|---:|---:|---:|
| 75, #1 | 74.8 | yes | 53 ms | 1.3 ms | 187 | 0 |
| 75, #2 | 74.8 | yes | 70 ms | 1.4 ms | 186 | 0 |
| 75, #3 | 74.8 | yes | 62 ms | 1.4 ms | 187 | 0 |
| 100, #1 | 99.7 | yes | 91 ms | 1.2 ms | 243 | 0 |
| 100, #2 | 97.8 | yes | 934 ms | 1.5 ms | 239 | 0 |
| 100, #3 | 83.8 | no | 5,261 ms | 11.4 ms | 186 | 46 |
| 150, #1 | 149 | yes | 151 ms | 1.6 ms | 355 | 0 |
| 150, #2 | 150 | yes | 117 ms | 1.5 ms | 356 | 0 |
| 150, #3 | 149 | yes | 826 ms | 1.5 ms | 354 | 0 |
| 200, #1 | 199 | yes | 440 ms | 1.7 ms | 467 | 0 |
| 200, #2 | 181 | no | 1,119 ms | 1.6 ms | 446 | 0 |
| 200, #3 | 62.2 | no | 8,783 ms | 2.2 ms | 298 | 0 |
<!--/v-->

In the failed trial at 100/s that median was <!--v:load.slow_flush-->11.4 ms<!--/v-->, against <!--v:load.normal_flush-->1.2 to 1.6 ms<!--/v--> in the others at 75 to 150/s, for the whole trial:
the disk was slow and the broker could not write the <!--v:load.flush_need-->240 to 260<!--/v--> records a second this rate needs. The third trial at 200/s ran at the
limit with a milder slowdown; why it fell so far behind was not established. The headline rate is the highest one held in every
trial up to it, measured with every message flushed.

The flushed configuration stays the default. A mission change that was acknowledged and then lost would be worse than a
lower ceiling. Batching several events per message would raise the ceiling, since the broker flushes per message.

## One trace through all services

Ingest starts or continues a W3C trace. The context travels in the message headers and is stored with outbox and
`holdback` rows, so it survives a crash or a wait. This is one fault reading, read back from Jaeger by
`scripts/events/observe_check.py`; it crosses <!--v:trace.services-->4<!--/v--> services and four broker hops:

<!--v:trace.tree-->
```
offset_ms   dur_ms  span
     0.00    21.66  roc-ingest: POST /v1/telemetry
     0.80    18.66    roc-ingest: fastapi.dependencies
    19.63     1.58    roc-ingest: fastapi.endpoint
    28.45     8.40      roc-alerts: consume telemetry.reported
    40.94     3.92        roc-alerts: outbox.publish
    51.17     0.11          roc-api: consume alert.changed
    52.39     6.36          roc-dispatch: consume alert.changed
    62.23     5.12            roc-dispatch: outbox.publish
    73.09     0.05              roc-api: consume mission.changed
    21.35     0.03    roc-ingest: fastapi.serialization
```
<!--/v-->

Every log line is JSON with `trace_id` and `span_id`. Each service exposes `/metrics` with consumer lag, event age (from wall-clock stamps, so an indication),
outbox depth and age, held and blocked keys, retries, dead letters and refusals. `deploy/events/rules.yml` has the alert
rules and `rules_test.yml` their tests.

## Two failures and what the code does about them

### A console view that looks live and has stopped

**Symptom.** After a SIGKILL of the core broker every database matches the ledger and every consumer has caught up, but
`check.py` reports missions missing from the console, while `/api/missions` says `connected: true, caught_up: true`. Later
experiments fail as well, whatever fault they inject.

**Evidence.** The console is the one consumer that has lost anything, so the streams are intact. Its log has the disconnect and the
reconnect and then nothing: no error, no further event. Its position stands at the last event before the kill. The
connection is back and the task reading from it is gone.

**Cause.** The feed resubscribes after a lost connection, and right after a broker restart that request can time out. In
nats-py the timeout error is a subclass of `asyncio.TimeoutError`, which the read loop took to mean "the stream is quiet". That
branch then used a subscription that did not exist and raised `AttributeError`. Nothing awaits a background task, so Python kept the
exception to itself, and the last known `caught_up` stayed true.

**What the code does now.** Subscribing and reading are separate steps, a supervising loop logs any exception and starts over from the
last sequence it saw, and `caught_up` drops to false as soon as following stops. The regression test kills a real broker container; it
fails on the earlier code and is one of the mutations above.

### Start-up that deadlocks with live requests

**Symptom.** In the third of three rolling restarts under load on Kubernetes, creating a mission was answered with a plain-text 500
([output](../results/events/kind_first_attempt.txt)).

**Cause.** Every starting replica applied the schema, all of it `IF NOT EXISTS`. `CREATE INDEX IF NOT EXISTS` locks its table against
writers before it looks whether the index is there, and the locks are kept until the transaction ends. The new replica held `outbox`
and wanted `missions`; a request on a running replica held `missions` and wanted `outbox`. PostgreSQL ends such a deadlock by failing one of
the two, and creating a mission was the one change that did not turn that into a 503.

**What the code does now.** The schema is applied when its hash is not yet recorded in the database, so an ordinary restart takes none of
those locks. A request that loses a race answers 503 on every endpoint, which clients repeat safely.
`test_replicas_starting_during_requests_do_not_break_them` fails with `DeadlockDetectedError` on the earlier code; two more tests and two mutations
cover each half. The Compose runs cannot show this, because there a service is alone when it starts. The Kubernetes table below is
from the code with this change.

## Running it

```bash
scripts/events/gen_env.sh                                              # random secrets in deploy/events/.env (git-ignored)
docker compose -f deploy/events/compose.yaml up -d --build --wait
docker compose -f deploy/events/compose.yaml --profile demo up -d      # simulated vehicles
scripts/events/smoke.sh                                                # settings, clean run, checker self-test, short failure run

pip install -e ".[dev,events]" && bash scripts/gen_proto.sh
pytest -q backend/tests_integration                                    # starts its own NATS and PostgreSQL containers
python scripts/events/mutation_check.py
python scripts/events/chaos.py --trials 5 --out results/events/chaos.json
python scripts/events/bench_load.py --out results/events/load.json
python scripts/events/report.py                                        # rewrites the numbers in this file
```

With tracing: `ROC_OTLP_ENDPOINT=http://jaeger:4318/v1/traces docker compose -f deploy/events/compose.yaml --profile observability up -d`,
then Jaeger is on `127.0.0.1:18686` and Prometheus on `127.0.0.1:18090`. The web page works against this stack with
`ROC_API_URL=http://127.0.0.1:18003 npm run dev`.

Dead letters: `docker compose -f deploy/events/compose.yaml run --rm topology python -m roc.events.dlq list|replay|discard`.
A replay uses the original event id, so a consumer that already handled the event ignores it, and a new broker message
id, because the broker would drop the old one without an error.

### Kubernetes

`deploy/k8s/events.yaml` runs the same images under the `restricted` pod security level: two replicas of ingest, dispatch
and alerts, brokers and databases as StatefulSets, a NetworkPolicy per database, startup, readiness and liveness probes, and
a 3 s pre-stop delay so a pod leaves the service before it stops. `scripts/events/kind_test.sh` creates a local kind cluster
(<!--v:kind.version-->v1.37.0<!--/v-->), applies it, disturbs it while the load generator runs and uses the same checker.
Other programs were using the machine during these trials, so they check correctness and give no timings.<!--v:kind.note--><!--/v-->

<!--v:kind.table-->
| disturbance | trials passed | events sent | missions | lost | duplicate effects | out of order |
|---|---:|---:|---:|---:|---:|---:|
| rolling restart of ingest, dispatch and alerts | 3/3 | 17,495 | 835 | 0 | 0 | 0 |
| one pod of each force-deleted | 3/3 | 11,320 | 391 | 0 | 0 | 0 |
| both broker pods force-deleted | 3/3 | 11,397 | 419 | 0 | 0 | 0 |
<!--/v-->

## Security

- Roles: `operator` changes missions, `viewer` reads, `robot` reports for the robot named in its token, `gateway`
  reports for many. Machine tokens cannot open the console.
- Input is validated by strict models with size, range and character limits; bodies are capped, and error answers never
  echo input. SQL parameters are always bound.
- Services refuse to start with a missing, short or well-known signing key. Secrets come from the environment.
- `scripts/events/stack_check.py` checks the running stack (<!--v:stack.checks-->48 of 48<!--/v--> settings hold): no root user, read-only file systems, no
  capabilities, loopback ports, no secret in an image, and each database reachable from its own service alone. Broker
  accounts can publish and consume their own subjects and nothing else.
- Dependencies are pinned with hashes.

Open points: tokens are signed with one shared HS256 key, so any service that verifies tokens could also issue them
(asymmetric keys would fix that). Traffic between containers is not encrypted. There is no rate limit on login.

## Limits

- Expiry, retention and time-stamp checks use the wall clock and tolerate steps of seconds: they are measured in minutes to
  days, and a token issued just before a backward step stays valid (tested).
- One broker node of each kind and no database replica: the services recover from crashes, a lost disk loses data.
- One consumer batch at a time per service instance. A second dispatch instance shares the work (tested); how far that
  scales was not measured.
- Streams are bounded and refuse new events when full. Core streams keep messages by age (1 to 7 days), so at a
  sustained high rate they fill by size first and dispatch then holds its events in the outbox.
- An event whose handler fails is retried 5 times with backoff before it is dead-lettered; replaying is an operator's
  decision.
