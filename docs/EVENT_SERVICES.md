# Event services

Four services that share no database and talk through NATS JetStream. A robot reports readings and mission progress
over HTTP, operators create and assign missions over REST, alerts are raised from the readings, and the console
rebuilds its view from the events. The interesting part is what happens when a piece of this dies in the middle of
its work.

In <!--v:chaos.trials-->100<!--/v--> failure trials (<!--v:chaos.scenarios-->20<!--/v--> kinds of fault, <!--v:chaos.events-->269,612<!--/v--> events and <!--v:chaos.missions-->11,577<!--/v--> missions sent) the final state was
compared with a record kept by the load generator: <!--v:chaos.lost-->0<!--/v--> events lost, <!--v:chaos.duplicates-->0<!--/v--> duplicate effects, <!--v:chaos.order-->0<!--/v--> ordering errors.
The stack sustains <!--v:load.telemetry_rate-->1,000<!--/v--> readings/s at <!--v:load.telemetry_p50-->17 ms<!--/v--> median and <!--v:load.telemetry_p99-->175 ms<!--/v--> p99 from the scheduled send to the
committed effect, and <!--v:load.missions_rate-->75<!--/v--> mission progress reports/s in every trial with every one flushed to disk twice on the way.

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

**Every accepted event that belongs to its mission and robot has its database effect once** (effectively-once effects). Delivery is at
least once: the broker and the clients both repeat themselves, and the receiving transaction makes the repeats harmless.

- *Readings* count for the robot that sent them, whatever mission they name, so every accepted reading has its effect on the robot's state, within
  the durability described below. If a fault reading names a mission of another robot, the alert is raised and dispatch dead-letters the alert event;
  that mission does not change.
- *Progress reports* are checked against the mission in dispatch, after ingest has answered 202. One for another robot's mission or for a mission
  that does not exist is therefore accepted and then dead-lettered with its reason; it changes nothing. One that arrives after the mission has
  ended is counted and leaves the mission as it is.
- An event that keeps failing is dead-lettered too, and has its effect when it is replayed.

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

**Reports that do not belong.** A progress report is accepted for the robot its mission is assigned to. The check runs
before anything is held back, so a report of another robot, or for a mission that does not exist, is dead-lettered with
its reason and cannot take a place in the order. The answer cannot change while a report waits in `holdback`: a mission is assigned
once and never moves to a second robot. One position holds one event. A second one is dead-lettered, as is a held event that turns out
to be impossible or keeps failing. Reports that arrive after the mission has ended are counted as `ignored` or `late`.

**How long duplicates are recognised.** Two limits per stream, and start-up fails if they do not fit the stream settings:

| | handled up to this long after ingest or the outbox wrote it | id remembered |
|---|---:|---:|
| readings | 3 days | 5 days |
| everything else | 45 days | 47 days |

The first limit covers a full stay in the stream, in the dead-letter stream and in the stream again (1 + 1 + 1 days, 7 + 30 + 7
days). It counts from the time in the envelope, which a replay does not change, so an event that is dead-lettered and
replayed again and again reaches the same limit. An older event is dead-lettered instead of applied. The second limit adds the time in
which a client can have the same event accepted again: ingest refuses reports stamped more than a day ago. The
broker's own duplicate detection covers 2 minutes; it saves work and nothing depends on it.

**Failures, and what counts as one.** A handler that fails is retried with backoff and dead-lettered after 5 recorded
failures. A lost lock race does not count, and neither does an outage: unreachable, restarting or shutting down, sessions
cut, out of disk space, memory or connections. Then the events go back and fetching pauses until the database answers. An event that kills
the process never records a failure, so after 10 deliveries an event is handled alone, with the attempt written down before it starts.
The harmful one ends in the dead-letter stream and its neighbours do not.

**Background loops.** Consumers, outbox relay, gap sweeper, retention, lag probe and the console's feed run in supervised loops
(`supervise.py`). An exception nobody planned for is logged and counted, and the loop starts again after a backoff. A
loop that has ended or made no progress for 90 s makes `/healthz` answer 503, which the Docker health check and the Kubernetes liveness probe
use. Docker does not restart an unhealthy container, so a watchdog thread ends the process after 30 s more. Waiting for a
broker or a database counts as progress. Three alert rules cover this: `EventLoopDead`, `EventLoopCrashing`, and
`EventConsumerStalled` for a consumer that finishes nothing while events wait, however few.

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
on the same disk takes <!--v:broker.fsync-->p50 2.36 ms, p99 4.88 ms<!--/v-->.

<!--v:broker.table-->
| sync_interval | retention | publish/s | consume and ack/s |
|---|---:|---:|---:|
| `always` | interest | 427 (406 to 432) | 413 (412 to 420) |
| `always` | limits | 362 (140 to 430) | 43,050 (39,587 to 46,695) |
| `1s` | interest | 34,324 (32,104 to 35,063) | 45,609 (45,029 to 46,268) |
| `1s` | limits | 33,060 (31,427 to 33,669) | 44,741 (43,016 to 47,944) |
<!--/v-->

The server flushes once per message, with no group commit. With interest retention every acknowledgement deletes a
message, which is one more flush, so consuming becomes as slow as publishing. That led to the split: missions, alerts
and progress go through a server that always flushes and keeps messages by age, readings through one that flushes every
second and deletes on acknowledgement. A reading is replaced by the next one 100 ms later; a mission change is not.

## Failure experiments

`scripts/events/chaos.py` runs <!--v:chaos.vehicles-->20<!--/v--> vehicles through the public APIs, injects one fault while events are flowing, removes it,
waits until every queue is empty and compares. The table has <!--v:chaos.per_scenario-->5<!--/v--> trials per fault, all at commit `<!--v:commit-->fdcb464<!--/v-->`, the same one as every other result here. The load generator writes each event to a ledger before sending it and
runs outside every service; `check.py` compares the ledger with the databases, the console view and the dead-letter
streams. Network faults use `tc netem` inside the service's network namespace, on the interface to the broker.
The vehicles met <!--v:chaos.unanswered-->12,592<!--/v--> refused, timed-out or reset requests during the faults and repeated each until it was answered.
Every load also contains reports that do not belong, <!--v:chaos.wrong_robot-->1,013<!--/v--> for another vehicle's mission and <!--v:chaos.unknown_mission-->690<!--/v--> for a mission that does not exist: each has to end as a dead
letter with the right reason and change nothing. The two databases were restarted <!--v:chaos.db_restarts-->25<!--/v--> times each in the ordinary way (`docker restart`), and
<!--v:chaos.cut_dispatch-->2,706<!--/v--> sessions of dispatch and <!--v:chaos.cut_alerts-->1,545<!--/v--> of alerts were cut while in use. After each trial every `/healthz` had to answer 200. In all
trials together background loops ended unexpectedly <!--v:chaos.loop_crashes-->0<!--/v--> times and the watchdog ended <!--v:chaos.watchdog-->0<!--/v--> processes.

<!--v:chaos.table-->
| fault | trials passed | events sent | lost | duplicate effects | out of order | peak backlog | recovery (s) | backlog drained (s) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| SIGKILL ingest | 5/5 | 14,526 | 0 | 0 | 0 | 691 (525 to 742) | 1.45 (1.36 to 1.69) | 2.51 (1.37 to 5.75) |
| SIGKILL dispatch | 5/5 | 13,585 | 0 | 0 | 0 | 383 (36 to 522) | 1.71 (1.6 to 1.77) | 1.87 (1.76 to 5.97) |
| SIGKILL alerts | 5/5 | 12,362 | 0 | 0 | 0 | 1,101 (1,068 to 1,420) | 2.69 (1.55 to 2.86) | 6.22 (3.96 to 8.29) |
| SIGKILL console | 5/5 | 14,131 | 0 | 0 | 0 | 12 (6 to 788) | kept running | 0.02 (0.01 to 0.05) |
| SIGKILL core broker | 5/5 | 13,845 | 0 | 0 | 0 | 309 (9 to 512) | 0.7 (0.56 to 0.85) | 0.77 (0.56 to 0.85) |
| SIGKILL telemetry broker | 5/5 | 13,371 | 0 | 0 | 0 | 835 (546 to 1,093) | 0.83 (0.52 to 0.92) | 1.5 (0.98 to 5.37) |
| SIGKILL dispatch database | 5/5 | 13,561 | 0 | 0 | 0 | 199 (178 to 843) | 1.73 (1.51 to 1.96) | 3.31 (2.34 to 4.54) |
| SIGKILL alerts database | 5/5 | 12,296 | 0 | 0 | 0 | 925 (778 to 1,482) | 1.64 (1.57 to 2.66) | 6.55 (3.53 to 7.06) |
| 5 ordinary restarts of the dispatch database | 5/5 | 12,868 | 0 | 0 | 0 | 356 (48 to 452) | 0.75 (0.67 to 0.92) | 0.78 (0.67 to 3.65) |
| 5 ordinary restarts of the alerts database | 5/5 | 14,304 | 0 | 0 | 0 | 911 (475 to 1,539) | 1.61 (0.29 to 2.14) | 3.35 (1.77 to 6.56) |
| dispatch's database sessions ended every 50 ms, for 8 s | 5/5 | 14,102 | 0 | 0 | 0 | 293 (32 to 355) | 0.17 (0.1 to 1.97) | 1.82 (0.31 to 4.28) |
| alerts' database sessions ended every 50 ms, for 8 s | 5/5 | 12,491 | 0 | 0 | 0 | 1,342 (959 to 1,817) | 0.49 (0.22 to 1.55) | 3.05 (2.23 to 5.14) |
| 100 ms ±20 ms and 5% loss, dispatch to core broker | 5/5 | 12,773 | 0 | 0 | 0 | 307 (226 to 516) | kept running | 0.14 (0.04 to 2.73) |
| 100 ms ±20 ms and 5% loss, alerts to telemetry broker | 5/5 | 12,685 | 0 | 0 | 0 | 191 (63 to 244) | kept running | 0.44 (0.22 to 0.65) |
| partition, ingest from telemetry broker | 5/5 | 13,500 | 0 | 0 | 0 | 1,017 (864 to 1,315) | 0.88 (0.27 to 1.46) | 2.02 (1.35 to 2.94) |
| partition, dispatch from core broker | 5/5 | 14,572 | 0 | 0 | 0 | 241 (91 to 269) | 0.73 (0.7 to 1.39) | 1.5 (0.89 to 3.95) |
| partition, alerts from core broker | 5/5 | 12,927 | 0 | 0 | 0 | 284 (216 to 501) | 1.4 (0.82 to 2.02) | 3.23 (1.19 to 3.83) |
| backlog shuffled, 50% duplicated | 5/5 | 13,787 | 0 | 0 | 0 | 2,791 (2,616 to 3,405) | 1 (0.04 to 1.97) | 6.65 (4.8 to 8.9) |
| poison event, dead-lettered and replayed | 5/5 | 13,817 | 0 | 0 | 0 | 265 (11 to 714) | kept running | 0.02 (0 to 0.05) |
| slow consumer (+20 ms per robot-state write) | 5/5 | 14,109 | 0 | 0 | 0 | 1,686 (1,381 to 1,938) | kept running | 3.1 (2.04 to 4.32) |
<!--/v-->

Median (min to max) over the trials. *Recovery* runs from removing the fault until the affected consumer's
acknowledged position moves again, or ingest answers 202; for killed containers it includes starting the container and
the service, and it can include a timer that has to run out first: 5 s nominal until the broker redelivers what a dead
consumer had in hand, 1 s before events returned during a database outage come back, 0.25 s between
reconnects. *Backlog drained* runs until every consumer has been back at its pre-fault lag for a second, with the
load still running. During the poison trials one robot waits in `holdback`, which is not broker lag. The slowest recovery was
<!--v:chaos.worst_recovery-->2.86 s (SIGKILL alerts)<!--/v-->.

**What zero means here.** No trial out of <!--v:chaos.trials-->100<!--/v--> lost or duplicated anything. With 95% confidence that puts the chance of a
violation in such a trial below <!--v:chaos.bound-->3.0%<!--/v-->; events within a trial share its fault, so counting them one by one would overstate
the evidence.

**The raw data is kept** for the first trial of each fault (ledger, final state, consumer positions) and of each load step
(scheduled time and latency of every event): <!--v:raw.files-->41<!--/v--> files, <!--v:raw.mb-->2.6 MB<!--/v-->, in `results/events/raw/`. `rederive.py` computes the results from it again
and compares them with the published ones; CI runs it.

**The checker is tested too.** `check_selftest.py` seeds faults into a live stack after a clean run, and
<!--v:selftest.caught-->8 of 8<!--/v--> were reported as the right kind of violation:

<!--v:selftest.table-->
| seeded fault | reported as |
|---|---:|
| report of the wrong robot without a dead letter | `lost_events` |
| lost telemetry event | `lost_events` |
| telemetry event counted twice | `duplicate_effects` |
| mission change applied twice | `duplicate_effects`, `order_errors` |
| lost mission change | `lost_events` |
| mission changes applied out of order | `order_errors` |
| extra mission | `missing_or_extra_missions` |
| report of the wrong robot handled | `phantom_events` |
<!--/v-->

**So are the tests.** `mutation_check.py` breaks one guarantee at a time in a copy of the code. The tests caught
<!--v:mutations.caught-->43<!--/v--> of <!--v:mutations.total-->43<!--/v-->:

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
| a message that kills the process is retried for ever (`no_delivery_cap`) | `test_message_that_kills_the_process_is_dead_lettered_and_its_neighbours_are_not` |
| a replay reuses the broker message id and is dropped as a duplicate (`replay_with_old_id`) | `test_dead_lettered_event_blocks_one_robot_and_replay_restores_order` |
| events older than the age limit are processed (`expired_ids_accepted`) | `test_late_replay_is_ignored_until_the_window_ends_and_refused_after_it` |
| consumption is not paused while the database is away (`outage_spins`) | `test_database_outage_does_not_fill_the_dead_letter_stream` |
| ingest answers 202 although the broker refused the event (`no_back_pressure`) | `test_back_pressure_full_stream_refuses_and_recovers` |
| publishing drops the trace context (`trace_not_forwarded`) | `test_one_trace_from_a_telemetry_request_to_the_console` |
| the console feed ends at the first error, without anyone noticing (`feed_dies_with_broker`) | `test_console_view_follows_again_after_the_broker_was_killed` |
| any signed-in account may use any endpoint (`role_check_removed`) | `test_roles` |
| a robot token may report for other robots (`robot_impersonation`) | `test_roles` |
| a required event field becomes optional without a new version (`schema_drift`) | `test_events_contract.py` |
| ingest makes up the event id, so a client resend is a new event (`server_side_event_id`) | `test_client_resend_after_lost_response_is_recognised` |
| an event is acknowledged although its dead-letter copy was not stored (`dead_letter_lost`) | `test_a_dead_letter_that_cannot_be_stored_keeps_the_event` |
| two transactions may read the position of one key at the same time (`position_not_locked`) | `test_two_transactions_for_one_key_take_turns` |
| pruning the outbox deletes old rows that were never published (`prune_unpublished`) | `test_pruning_leaves_unpublished_rows_alone` |
| the lookup of an Idempotency-Key ignores whose key it is (`idempotency_key_of_anyone`) | `test_idempotency_keys_belong_to_their_user` |
| a viewer may skip a gap (`viewer_skips_gaps`) | `test_viewers_cannot_skip_gaps_or_acknowledge_alerts` |
| a viewer may acknowledge an alert (`viewer_acknowledges`) | `test_viewers_cannot_skip_gaps_or_acknowledge_alerts` |
| a batch is answered 202 when some of its events were stored (`partial_batch_accepted`) | `test_a_partly_accepted_batch_is_not_reported_as_accepted` |
| an unexpected exception ends a background loop (`loop_not_supervised`) | `test_an_unexpected_exception_restarts_the_loop_and_is_counted` |
| liveness ignores the background loops (`dead_loop_is_live`) | `test_a_loop_that_hangs_fails_the_liveness_check` |
| a session cut in the middle of an exchange counts as the event's fault (`client_error_not_an_outage`) | `test_dispatch_keeps_working_while_its_database_sessions_are_cut` |
| a full database disk counts as the event's fault (`full_disk_dead_letters`) | `test_a_full_database_disk_is_an_outage_and_no_reason_to_dead_letter` |
| a report is held before anyone asks whether the robot has this mission (`owner_not_checked`) | `test_a_foreign_event_changes_nothing_for_the_mission` |
| a second event for a held position disappears (`conflict_dropped`) | `test_a_second_event_for_a_held_position_is_dead_lettered` |
| the start-up check leaves out the time in which a client can send an event again (`window_forgets_resend`) | `test_start_up_refuses_a_dedupe_window_that_is_too_short` |
| If-Match accepts whatever isdigit() calls a digit (`isdigit_versions`) | `test_if_match_is_required_and_checked` |
| a signed token without a user is accepted as far as the role check (`token_without_user`) | `test_signed_token_without_a_usable_user_or_role` |
<!--/v-->

## Throughput and latency

Open loop: requests go out on schedule whatever happened to the earlier ones, and latency counts from the scheduled
time. The end point is PostgreSQL's commit timestamp of the transaction with the effect. The offered rate, every
duration and every latency use one clock, `CLOCK_MONOTONIC_RAW` of the one host; commit timestamps are converted to it. Python's sleep
timers run on the ordinary monotonic clock, but when to wake and how long something took are computed from the raw one.
PostgreSQL takes a commit
timestamp just before it flushes the commit record, so the last flush, about a millisecond on this disk, is not included.
Time stamps carried inside events are for ordering and display and are never subtracted. A step is sustained when 97% of
its events were committed before it ended. Values are the median (min to max) of the repeats.
Setup: <!--v:load.setup-->12 hardware threads, kernel 6.18.58.1-microsoft-standard-WSL2, one CPU per container, 15 s per step, 3 repeats, broker sync core=always telemetry=1s, load average before the run 0.94<!--/v-->.
Measured at commit `<!--v:commit-->fdcb464<!--/v-->`. A trial during which other programs used more than half a CPU is set aside with its
reason and repeated, by the rule in `scripts/events/measure_env.py`, which was fixed beforehand; every attempt stays in the result files. That
happened <!--v:repeated.count-->0<!--/v--> times, and <!--v:counted.disturbed-->0<!--/v--> trials count although they were disturbed (after two repeats, or because they failed).
`measure.sh` records each attempt as it ends and can be resumed: <!--v:sessions.resumed-->0<!--/v--> resumptions, <!--v:sessions.interrupted-->0<!--/v--> interrupted attempts.
<!--v:repeated.table--><!--/v-->
The rule sees processes inside WSL. It does not see programs on the Windows host or the CPU's clock speed, so a quiet reading does
not prove that the whole machine was idle.

**Why that clock.** On this machine the wall clock is stepped forward again and again (<!--v:clock.steps-->43<!--/v--> steps of
<!--v:clock.size-->1.6 to 2.5 s<!--/v--> during the <!--v:clock.runs-->48<!--/v--> load trials below), and `CLOCK_MONOTONIC`, which is slewed, runs slow against the raw one. A latency
taken across a step has a false tail of the same length, and a disk probe that uses the wall clock shows a matching false stall.
All measurements therefore use the raw clock (`scripts/events/clock.py`, with a test for a step); data taken before that was
discarded. Steps that happened during a trial are listed in the result files.

A separate thread flushes 4 KB to the same disk ten times a second during each step. The column *slowest disk flush* shows
its worst case, since one slow flush delays everything queued behind it.

### Readings: scheduled send to robot state committed by alerts

<!--v:load.telemetry_table-->
| offered/s | committed/s | end-to-end p50 | end-to-end p99 | HTTP p99 | runs sustained | requests repeated | slowest disk flush | CPU (100% = the container's limit) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 100 | 100 (100 to 100) | 17 ms (16 ms to 17 ms) | 25 ms (21 ms to 32 ms) | 12 ms (11 ms to 13 ms) | 3/3 | 0 (0 to 0) | 2.8 ms (2.6 ms to 3.3 ms) | alerts 12%, ingest 8%, alerts-db 6% |
| 250 | 250 (250 to 250) | 14 ms (13 ms to 14 ms) | 26 ms (23 ms to 151 ms) | 9.1 ms (9.0 ms to 9.9 ms) | 3/3 | 0 (0 to 0) | 3.5 ms (2.3 ms to 118 ms) | alerts 19%, ingest 12%, alerts-db 11% |
| 500 | 500 (500 to 500) | 12 ms (12 ms to 13 ms) | 40 ms (34 ms to 44 ms) | 8.9 ms (7.9 ms to 8.9 ms) | 3/3 | 0 (0 to 0) | 2.8 ms (2.0 ms to 4.9 ms) | alerts 33%, alerts-db 20%, ingest 19% |
| 750 | 750 (749 to 750) | 12 ms (12 ms to 12 ms) | 80 ms (61 ms to 90 ms) | 9.3 ms (8.2 ms to 16 ms) | 3/3 | 0 (0 to 0) | 12 ms (2.9 ms to 16 ms) | alerts 46%, alerts-db 30%, ingest 25% |
| 1,000 | 997 (995 to 999) | 17 ms (16 ms to 25 ms) | 175 ms (121 ms to 217 ms) | 24 ms (23 ms to 44 ms) | 3/3 | 0 (0 to 0) | 16 ms (16 ms to 206 ms) | alerts 56%, alerts-db 37%, ingest 33% |
| 1,250 | 1,085 (822 to 1,206) | 388 ms (188 ms to 3978 ms) | 2501 ms (576 ms to 6718 ms) | 102 ms (32 ms to 234 ms) | 0/3 | 0 (0 to 0) | 23 ms (19 ms to 48 ms) | alerts 60%, ingest 48%, alerts-db 39% |
| 1,500 | 942 (898 to 945) | 4597 ms (4252 ms to 4920 ms) | 9354 ms (8386 ms to 9643 ms) | 204 ms (172 ms to 297 ms) | 0/3 | 2 (0 to 4) | 19 ms (4.3 ms to 226 ms) | alerts 62%, ingest 59%, alerts-db 41% |
<!--/v-->

**Bottleneck: the alerts consumer handles readings one after another.** At <!--v:load.telemetry_over-->1,250<!--/v--> readings/s offered, the first rate that is not sustained, alerts and its database
together use <!--v:load.telemetry_serial-->99%<!--/v--> of one CPU, although each may use a whole one: while one works the other waits. The backlog
collects in the stream, where it is durable and visible as consumer lag. An earlier version ran two alert queries for every
reading, also when nothing had changed; keeping the open rules in the robot's row removed them.

**Trials differ near the limit.** At <!--v:load.telemetry_rate-->1,000<!--/v--> readings/s, the highest rate every trial of the full session sustained, the slowest trial had a median of
<!--v:load.telemetry_p50_worst-->25 ms<!--/v--> and a p99 of <!--v:load.telemetry_p99_worst-->217 ms<!--/v-->. At 1,250/s its three trials committed <!--v:json.load.telemetry.steps.5.raw.0.committed_per_s-->1,206<!--/v-->, <!--v:json.load.telemetry.steps.5.raw.1.committed_per_s-->1,085<!--/v--> and <!--v:json.load.telemetry.steps.5.raw.2.committed_per_s-->822<!--/v-->/s.

**A later comparison at 1,250/s held the rate.** Three pairs of runs, the service code of commit `501db50` against the measured one, in alternating order and with rules
fixed beforehand (`results/events/diagnosis/`): <!--v:json.diagnosis.versions.sustained-->18<!--/v--> of <!--v:json.diagnosis.versions.trials-->18<!--/v--> trials sustained 1,250/s, committing <!--v:json.diagnosis.versions.committed_per_s.min-->1,234<!--/v--> to <!--v:json.diagnosis.versions.committed_per_s.max-->1,249<!--/v-->/s with either version. CPU time per event in ingest,
alerts and its database was <!--v:json.diagnosis.versions.new_over_old_pct.min-->96<!--/v--> to <!--v:json.diagnosis.versions.new_over_old_pct.max-->109<!--/v-->% of the older code's, so no code cost was found on the readings path. In the full session ingest had used <!--v:json.diagnosis.versions.ingest_us_per_event_full_session.min-->305<!--/v--> to <!--v:json.diagnosis.versions.ingest_us_per_event_full_session.max-->444<!--/v--> µs per event at this
rate, against <!--v:json.diagnosis.versions.ingest_us_per_event_new.min-->282<!--/v--> to <!--v:json.diagnosis.versions.ingest_us_per_event_new.max-->317<!--/v--> µs with the same code in the comparison. Why the full session was slower is not established. The headline is the full session's rate.
The progress path was not part of this comparison; see the runs with one flush per second below.

**The tail.** The p99 grows with the rate long before saturation. It arises after ingest: HTTP answers stay fast and the
typical disk flush did not change with the rate, so the time passes between the broker and the commit in alerts. The consumer commits up to 64 events
in one transaction, which makes the first wait for the last. That is the likely cause; it was not isolated by an experiment.

### Missions: scheduled send to the change committed by alerts

A progress report passes ingest, the core broker, dispatch and its database, the outbox, the core broker again, and
alerts and its database: two broker flushes and two commits. The rates count progress reports, three per mission, over 15 s. The missions
are created and assigned beforehand at the same rate, and *command* is the answer time of those REST calls. *Requests repeated* are the ones a
client sent again after a timeout or a refusal.

<!--v:load.missions_table-->
| offered/s | committed/s | command p50 | command p99 | full path p50 | full path p99 | runs sustained | requests repeated | slowest disk flush | CPU (100% = the container's limit) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 10 | 10 (10 to 10) | 16 ms (14 ms to 17 ms) | 28 ms (19 ms to 219 ms) | 36 ms (35 ms to 36 ms) | 50 ms (49 ms to 55 ms) | 3/3 | 0 (0 to 0) | 16 ms (16 ms to 239 ms) | dispatch 8%, alerts 7%, ingest 6% |
| 25 | 25 (25 to 25) | 8.8 ms (8.4 ms to 8.9 ms) | 12 ms (12 ms to 12 ms) | 31 ms (30 ms to 31 ms) | 40 ms (38 ms to 182 ms) | 3/3 | 0 (0 to 0) | 2.7 ms (2.1 ms to 223 ms) | dispatch 13%, nats-core 11%, alerts 10% |
| 50 | 49.9 (49.8 to 49.9) | 8.1 ms (8.0 ms to 9.0 ms) | 50 ms (24 ms to 85 ms) | 32 ms (32 ms to 39 ms) | 64 ms (53 ms to 254 ms) | 3/3 | 0 (0 to 0) | 38 ms (16 ms to 170 ms) | dispatch 29%, alerts 22%, nats-core 20% |
| 75 | 74.8 (74 to 74.9) | 7.6 ms (7.6 ms to 22 ms) | 56 ms (41 ms to 299 ms) | 35 ms (33 ms to 36 ms) | 498 ms (71 ms to 725 ms) | 3/3 | 0 (0 to 0) | 268 ms (16 ms to 312 ms) | dispatch 36%, alerts 27%, nats-core 26% |
| 100 | 97.7 (44.3 to 99.8) | 7.7 ms (7.7 ms to 8.2 ms) | 61 ms (58 ms to 109 ms) | 104 ms (36 ms to 5050 ms) | 506 ms (473 ms to 9256 ms) | 2/3 | 0 (0 to 1,519) | 245 ms (92 ms to 247 ms) | dispatch 33%, ingest 32%, alerts 26% |
| 150 | 87.9 (21.8 to 149) | 8.3 ms (8.2 ms to 10 ms) | 114 ms (81 ms to 304 ms) | 5320 ms (43 ms to 10.4 s) | 7168 ms (254 ms to 13.2 s) | 1/3 | 0 (0 to 11,880) | 268 ms (17 ms to 434 ms) | ingest 42%, dispatch 23%, dispatch-db 18% |
| 200 | 190 (44.9 to 194) | 9.0 ms (8.7 ms to 41 ms) | 500 ms (412 ms to 1227 ms) | 380 ms (336 ms to 15.3 s) | 925 ms (837 ms to 18.0 s) | 1/3 | 0 (0 to 203) | 154 ms (96 ms to 225 ms) | ingest 51%, dispatch 50%, dispatch-db 38% |
| 300 | 58.9 (17.6 to 91.4) | 919 ms (62 ms to 2941 ms) | 4887 ms (2289 ms to 6806 ms) | 35.2 s (11.4 s to 39.2 s) | 53.7 s (13.0 s to 55.9 s) | 0/3 | 55,987 (679 to 98,153) | 600 ms (312 ms to 656 ms) | ingest 75%, dispatch 18%, alerts 14% |
| 400 | 27.5 (17.1 to 59.5) | 2576 ms (2451 ms to 2734 ms) | 5935 ms (5924 ms to 6073 ms) | 28.2 s (20.1 s to 36.9 s) | 47.3 s (29.5 s to 64.2 s) | 0/3 | 47,444 (23,079 to 60,823) | 465 ms (403 ms to 549 ms) | ingest 81%, dispatch 22%, alerts 16% |
<!--/v-->

**Bottleneck: flushes on the core broker.** Each progress report is stored there twice, as the report and as the mission change. The
broker's disk writes follow the load at <!--v:load.flush_ratio-->2.5 to 2.6<!--/v--> per event and level off near <!--v:load.flush_peak-->460<!--/v--> per second, which matches the
flush-per-message rate in the broker table above. No container is at its CPU limit on average. Past that point events queue inside the broker,
publishes can time out after 2 s, and clients repeat them, up to <!--v:load.missions_most_repeated-->98,153<!--/v--> times in one trial at <!--v:load.missions_most_repeated_at-->300<!--/v-->/s.

Changing the flush policy and nothing else moves the limit. With the core broker flushing once a second the same path sustains
<!--v:fast.rate-->200<!--/v--> progress reports/s at <!--v:fast.p50-->34 ms<!--/v--> median and <!--v:fast.p99-->225 ms<!--/v--> p99, and then stops where the readings do, with a consumer and its database
taking turns:

<!--v:fast.missions_table-->
| offered/s | committed/s | command p50 | command p99 | full path p50 | full path p99 | runs sustained | requests repeated | slowest disk flush | CPU (100% = the container's limit) |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| 50 | 49.9 (49.9 to 49.9) | 8.3 ms (8.0 ms to 8.3 ms) | 21 ms (20 ms to 190 ms) | 26 ms (25 ms to 26 ms) | 44 ms (43 ms to 50 ms) | 3/3 | 0 (0 to 0) | 16 ms (14 ms to 174 ms) | dispatch 26%, alerts 20%, nats-core 16% |
| 100 | 99.9 (99.9 to 99.9) | 7.4 ms (7.4 ms to 7.5 ms) | 44 ms (39 ms to 57 ms) | 28 ms (27 ms to 28 ms) | 72 ms (67 ms to 72 ms) | 3/3 | 0 (0 to 0) | 15 ms (2.7 ms to 16 ms) | dispatch 41%, alerts 30%, ingest 28% |
| 200 | 199 (197 to 199) | 8.6 ms (8.5 ms to 9.6 ms) | 259 ms (249 ms to 531 ms) | 34 ms (31 ms to 40 ms) | 225 ms (211 ms to 314 ms) | 3/3 | 0 (0 to 1) | 7.6 ms (3.1 ms to 10 ms) | dispatch 58%, ingest 51%, dispatch-db 42% |
| 300 | 268 (262 to 282) | 309 ms (58 ms to 511 ms) | 3236 ms (1740 ms to 4202 ms) | 834 ms (347 ms to 1205 ms) | 1715 ms (1009 ms to 2022 ms) | 0/3 | 0 (0 to 1) | 13 ms (13 ms to 239 ms) | ingest 66%, dispatch 58%, dispatch-db 46% |
| 400 | 266 (257 to 267) | 2746 ms (2412 ms to 3008 ms) | 6544 ms (6168 ms to 6632 ms) | 3836 ms (3639 ms to 4152 ms) | 7002 ms (6888 ms to 7090 ms) | 0/3 | 1,314 (692 to 1,577) | 32 ms (17 ms to 214 ms) | ingest 81%, dispatch 59%, dispatch-db 46% |
<!--/v-->

**Both rates are lower than in the results of commit `501db50`:** <!--v:load.telemetry_rate-->1,000<!--/v-->/s now against 1,250/s for readings, and <!--v:fast.rate-->200<!--/v-->/s now against 300/s for progress reports
with one flush per second. For readings the comparison above found no code cost. For progress reports, a separate check of three alternating pairs at 300/s with one flush per
second committed fewer reports with the current code in all three, so part of that difference is likely the code. The ownership lookup
that dispatch now does for every report is a likely cause; it was not isolated.

**Trials at one rate differ,** and success does not fall steadily with the rate, because the limit is the disk's and the disk varies. These
are the single trials around the limit, with the median of the independent flush probe:

<!--v:load.trials_table-->
| offered/s, trial | committed/s | sustained | full path p99 | median disk flush | core broker disk writes/s | requests repeated |
|---|---:|---:|---:|---:|---:|---:|
| 75, #1 | 74.9 | yes | 71 ms | 1.7 ms | 186 | 0 |
| 75, #2 | 74.8 | yes | 498 ms | 1.5 ms | 186 | 0 |
| 75, #3 | 74 | yes | 725 ms | 1.4 ms | 183 | 0 |
| 100, #1 | 44.3 | no | 9,256 ms | 2.1 ms | 165 | 1,519 |
| 100, #2 | 99.8 | yes | 506 ms | 1.5 ms | 243 | 0 |
| 100, #3 | 97.7 | yes | 473 ms | 1.6 ms | 238 | 0 |
| 150, #1 | 21.8 | no | 13,159 ms | 2.0 ms | 203 | 11,880 |
| 150, #2 | 149 | yes | 254 ms | 1.7 ms | 356 | 0 |
| 150, #3 | 87.9 | no | 7,168 ms | 1.9 ms | 283 | 0 |
| 200, #1 | 190 | no | 925 ms | 2.0 ms | 460 | 0 |
| 200, #2 | 194 | yes | 837 ms | 1.7 ms | 464 | 0 |
| 200, #3 | 44.9 | no | 17,984 ms | 2.0 ms | 274 | 203 |
<!--/v-->

At 100/s the broker has to write <!--v:load.flush_need-->250 to 260<!--/v--> records a second. In the failed trials at 100 and 150/s the flush probe met
<!--v:json.load.missions.steps.4.raw.0.disk_flush.over_100ms-->8<!--/v-->, <!--v:json.load.missions.steps.5.raw.0.disk_flush.over_100ms-->7<!--/v--> and <!--v:json.load.missions.steps.5.raw.2.disk_flush.over_100ms-->6<!--/v--> flushes of more than 100 ms, in the sustained ones at these rates <!--v:json.load.missions.steps.4.raw.1.disk_flush.over_100ms-->1<!--/v-->, <!--v:json.load.missions.steps.4.raw.2.disk_flush.over_100ms-->0<!--/v--> and <!--v:json.load.missions.steps.5.raw.1.disk_flush.over_100ms-->0<!--/v-->. That is not the whole explanation: the first trial at 75/s
met <!--v:json.load.missions.steps.3.raw.0.disk_flush.over_100ms-->7<!--/v--> and kept up, and the third at 200/s met <!--v:json.load.missions.steps.6.raw.2.disk_flush.over_100ms-->0<!--/v--> and did not. The headline rate is the highest one held in every
trial up to it, measured with every message flushed.

**Above <!--v:load.missions_rate-->75<!--/v-->/s the results vary widely.** At these rates the path has little or no room left, so a short stall can start a queue. A publish that the broker has not confirmed after 2 s
is answered with 503, and the load generator sends the same report again after 0.2 s without waiting as long as `Retry-After` says. In the first
trial at 100/s, dispatch committed <!--v:json.diagnosis.overload.session_100.fewest_in_8s-->5<!--/v--> reports during 8 s in which <!--v:json.diagnosis.overload.session_100.offered_in_8s-->800<!--/v--> were sent; in the first at 150/s it was <!--v:json.diagnosis.overload.session_150.fewest_in_12s-->69<!--/v--> during 12 s in which <!--v:json.diagnosis.overload.session_150.offered_in_12s-->1,800<!--/v--> were sent, with
<!--v:json.load.missions.steps.5.raw.0.retried_requests-->11,880<!--/v--> repeats. The cause of these standstills is not established. When sending stopped, dispatch cleared the backlog at <!--v:json.diagnosis.overload.session_100.drain_per_s-->231<!--/v--> and <!--v:json.diagnosis.overload.session_150.drain_per_s-->253<!--/v--> reports/s, and every
report took effect; these load trials do not check for duplicates.

<!--v:json.diagnosis.overload.runs-->9<!--/v--> later runs at 300/s, 15 s each, with rules fixed beforehand (`results/events/diagnosis/`), had <!--v:json.diagnosis.overload.collapses-->0<!--/v--> such standstills, so they could not test a cause. In the six with
ingest's default limit the broker stored reports at about the offered rate while dispatch handled half or less, and sped up to <!--v:json.diagnosis.overload.published.drain_per_s.min-->271<!--/v--> to <!--v:json.diagnosis.overload.published.drain_per_s.max-->307<!--/v-->/s once sending stops. All nine
drained, and in <!--v:json.diagnosis.overload.effects_once-->9<!--/v--> of <!--v:json.diagnosis.overload.runs-->9<!--/v--> both databases had every report exactly once. The other three limited ingest to 50 events in flight, an existing setting whose
default is 2,000. That is a trade-off:

| at 300 reports/s offered, three runs each | default (2,000) | limit 50 |
|---|---:|---:|
| committed/s while sending | <!--v:json.diagnosis.overload.published.committed_per_s.min-->79.8<!--/v--> to <!--v:json.diagnosis.overload.published.committed_per_s.max-->140<!--/v--> | <!--v:json.diagnosis.overload.limit_50.committed_per_s.min-->169<!--/v--> to <!--v:json.diagnosis.overload.limit_50.committed_per_s.max-->191<!--/v--> |
| time to drain | <!--v:json.diagnosis.overload.published.drain_s.min-->8.57<!--/v--> to <!--v:json.diagnosis.overload.published.drain_s.max-->11.4<!--/v--> s | <!--v:json.diagnosis.overload.limit_50.drain_s.min-->1.02<!--/v--> to <!--v:json.diagnosis.overload.limit_50.drain_s.max-->1.48<!--/v--> s |
| requests repeated by the client | <!--v:json.diagnosis.overload.published.repeats.max-->0<!--/v--> | <!--v:json.diagnosis.overload.limit_50.repeats.min-->10,785<!--/v--> to <!--v:json.diagnosis.overload.limit_50.repeats.max-->17,659<!--/v--> |
| ingest CPU | <!--v:json.diagnosis.overload.published.ingest_cpu_pct.min-->56.3<!--/v--> to <!--v:json.diagnosis.overload.published.ingest_cpu_pct.max-->65.6<!--/v-->% | <!--v:json.diagnosis.overload.limit_50.ingest_cpu_pct.min-->87<!--/v--> to <!--v:json.diagnosis.overload.limit_50.ingest_cpu_pct.max-->87.8<!--/v-->% |
| readings/s committed at 1,000/s offered | <!--v:json.diagnosis.overload.cost_at_1000.2000.min-->999<!--/v--> | <!--v:json.diagnosis.overload.cost_at_1000.50.min-->999<!--/v--> |
| largest request of readings accepted | 500 | 50 |

The default stays: a gateway may send up to 500 readings in one request, and with the low limit every request above 50 would be refused.

The flushed configuration stays the default. A mission change that was acknowledged and then lost would be worse than a
lower ceiling. Batching several events per message would raise the ceiling, since the broker flushes per message.

## One trace through all services

Ingest starts or continues a W3C trace. The context travels in the message headers and is stored with outbox and
`holdback` rows, so it survives a crash or a wait. This is one fault reading, read back from Jaeger by
`scripts/events/observe_check.py`; it crosses <!--v:trace.services-->4<!--/v--> services and four broker hops:

<!--v:trace.tree-->
```
offset_ms   dur_ms  span
     0.00    12.99  roc-ingest: POST /v1/telemetry
     1.86     9.93    roc-ingest: fastapi.dependencies
    11.88     0.81    roc-ingest: fastapi.endpoint
    18.86     4.75      roc-alerts: consume telemetry.reported
    26.01     2.65        roc-alerts: outbox.publish
    34.61     0.06          roc-api: consume alert.changed
    34.98     2.54          roc-dispatch: consume alert.changed
    39.56     2.47            roc-dispatch: outbox.publish
    46.89     2.10              roc-alerts: consume mission.changed
    47.53     0.05              roc-api: consume mission.changed
    12.77     0.03    roc-ingest: fastapi.serialization
```
<!--/v-->

Every log line is JSON with `trace_id` and `span_id`. Each service exposes `/metrics` with consumer lag, event age (from wall-clock stamps, so an indication),
outbox depth and age, held and blocked keys, retries, dead letters and refusals. `deploy/events/rules.yml` has the alert
rules and `rules_test.yml` their tests.

## Three failures and what the code does about them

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

### A consumer that stops after an ordinary database restart

**Symptom.** After a restart of the database the service is up and reports healthy, and one consumer handles nothing any more. The
backlog grows slowly, so an alert on a large backlog stays silent for a long time.

**Cause.** A session that is cut in the middle of an exchange raises different exceptions depending on what it was doing. One of
them is asyncpg's `InternalClientError` ("cannot switch to state ..."), which is neither a connection error nor a
PostgreSQL error. Raised in the wrong place, it ends the task of the consumer; in a request it becomes a plain 500.

**What the code does now.** The exception counts as an outage. The general answer is the supervised loop described under
Guarantees: whatever ends a loop, it is logged, counted and started again, and a loop that stays dead fails the liveness check. `test_faults.py` cuts every
session of each service 200 times under load, raises an unplanned exception in each kind of loop, and lets one hang; the
experiments above add ordinary restarts. After the cuts one more mission has to be completed within 5 s; that is a limit chosen for the
test, and the measured recovery times are in the table above.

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
python scripts/events/rederive.py                                      # published results again, from the raw data
python results/events/diagnosis/summarise.py --check                   # the two comparisons, from their runs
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
These trials check correctness and give no timings.<!--v:kind.note--><!--/v-->

<!--v:kind.table-->
| disturbance | trials passed | events sent | missions | lost | duplicate effects | out of order |
|---|---:|---:|---:|---:|---:|---:|
| rolling restart of ingest, dispatch and alerts | 3/3 | 14,775 | 710 | 0 | 0 | 0 |
| one pod of each force-deleted | 3/3 | 10,918 | 529 | 0 | 0 | 0 |
| both broker pods force-deleted | 3/3 | 12,583 | 543 | 0 | 0 | 0 |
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
- A batch is one step for the watchdog. If handling it takes more than about 90 s without a sign of progress, the health check fails and the process
  is ended 30 s later. The events come back and the inbox absorbs those already committed.
- The watchdog is tested by itself; that a service starts it at start-up has no test of its own.
- Streams are bounded and refuse new events when full. Core streams keep messages by age (1 to 7 days), so at a
  sustained high rate they fill by size first and dispatch then holds its events in the outbox.
- Replaying dead letters is an operator's decision; nothing replays them by itself.
- Ids of readings are remembered for 5 days, which is <!--v:inbox.rows-->432<!--/v--> million rows at the highest sustained rate held all day. Pruning
  deletes them row by row; at that size the table should be partitioned by day.
