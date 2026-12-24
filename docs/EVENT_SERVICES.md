# Event services

Four services that share no database and talk through NATS JetStream. A robot reports readings and mission progress
over HTTP, operators create and assign missions over REST, alerts are raised from the readings, and the console
rebuilds its view from the events. The interesting part is what happens when a piece of this dies in the middle of
its work.

In <!--v:chaos.all_trials--><!--/v--> failure trials (<!--v:chaos.scenarios--><!--/v--> kinds of fault, <!--v:chaos.all_events--><!--/v--> events and <!--v:chaos.all_missions--><!--/v--> missions sent) the final state was
compared with a record kept by the load generator: <!--v:chaos.lost--><!--/v--> events lost, <!--v:chaos.duplicates--><!--/v--> duplicate effects, <!--v:chaos.order--><!--/v--> ordering errors.
The stack sustains <!--v:load.telemetry_rate--><!--/v--> readings/s at <!--v:load.telemetry_p50--><!--/v--> median and <!--v:load.telemetry_p99--><!--/v--> p99 from the scheduled send to the
committed effect, and <!--v:load.missions_rate--><!--/v--> mission events/s in every trial with every one flushed to disk twice on the way.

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
a price, measured by `scripts/events/bench_broker.py` over <!--v:broker.repeats--><!--/v--> repeats, median (min to max). A 4 KB `fdatasync`
on the same disk takes <!--v:broker.fsync--><!--/v-->.

<!--v:broker.table--><!--/v-->

The server flushes once per message, with no group commit. With interest retention every acknowledgement deletes a
message, which is one more flush, so consuming becomes as slow as publishing. That led to the split: missions, alerts
and progress go through a server that always flushes and keeps messages by age, readings through one that flushes every
second and deletes on acknowledgement. A reading is replaced by the next one 100 ms later; a mission change is not.

## Failure experiments

`scripts/events/chaos.py` runs <!--v:chaos.vehicles--><!--/v--> vehicles through the public APIs, injects one fault while events are flowing, removes it,
waits until every queue is empty and compares. The table has <!--v:chaos.per_scenario--><!--/v--> trials per fault. The load generator writes each event to a ledger before sending it and
runs outside every service; `check.py` compares the ledger with the databases, the console view and the dead-letter
streams. Network faults use `tc netem` inside the service's network namespace, on the interface to the broker.
The vehicles met <!--v:chaos.unanswered--><!--/v--> refused, timed-out or reset requests during the faults and repeated each until it was answered.

<!--v:chaos.table--><!--/v-->

Median (min to max) over the trials. *Recovery* runs from removing the fault until the affected consumer's
acknowledged position moves again, or ingest answers 202; for killed containers it includes starting the container and
the service, and it can include a timer that has to run out first: 5 s nominal until the broker redelivers what a dead
consumer had in hand, 1 s before events returned during a database outage come back, 0.25 s between
reconnects. *Backlog drained* runs until every consumer has been back at its pre-fault lag for a second, with the
load still running. During the poison trials one robot waits in `holdback`, which is not broker lag. The slowest recovery was
<!--v:chaos.worst_recovery--><!--/v-->.

**What zero means here.** No trial out of <!--v:chaos.all_trials--><!--/v--> lost or duplicated anything. With 95% confidence that puts the chance of a
violation in such a trial below <!--v:chaos.bound--><!--/v-->; events within a trial share its fault, so counting them one by one would overstate
the evidence. <!--v:chaos.replaced--><!--/v--> trials are not in the table: both broker kills and the ingest partition were run again in full after
their recovery times turned out to be measured wrongly (the broker being up, or an unaffected kind of event, counted as
recovery). The first runs passed as well and are kept in `results/events/chaos_replaced.json`.

**The checker is tested too.** `check_selftest.py` seeds faults into a live stack after a clean run, and
<!--v:selftest.caught--><!--/v--> were reported as the right kind of violation:

<!--v:selftest.table--><!--/v-->

**So are the tests.** `mutation_check.py` breaks one guarantee at a time in a copy of the code. The tests caught
<!--v:mutations.caught--><!--/v--> of <!--v:mutations.total--><!--/v-->:

<!--v:mutations.table--><!--/v-->

## Throughput and latency

Open loop: requests go out on schedule whatever happened to the earlier ones, and latency counts from the scheduled
time. The end point is PostgreSQL's commit timestamp of the transaction with the effect. The offered rate, every
duration and every latency use one clock, `CLOCK_MONOTONIC_RAW` of the one host; commit timestamps are converted to it.
Time stamps carried inside events are for ordering and display and are never subtracted. A step is sustained when 97% of
its events were committed before it ended. Values are the median (min to max) of the repeats.
Setup: <!--v:load.setup--><!--/v-->.
Measured at commit `<!--v:load.commit--><!--/v-->`. The service code has changed since then in places that
[this diff](../results/events/code_since_timing.diff) shows in full: how the schema is applied at start-up, the answer to a request that loses a
database race, and a time-stamp check on tokens that was dropped. Consumers, outbox, ordering, broker access and the SQL of every request are the same, so
the timings were not repeated. Trials repeated because other programs were using the CPU, by the rule in
`scripts/events/measure_env.py`: <!--v:load.repeated--><!--/v--> load steps, <!--v:chaos.repeated--><!--/v--> fault trials.

**Why that clock.** On this machine the wall clock is stepped forward again and again (<!--v:clock.steps--><!--/v--> steps of
<!--v:clock.size--><!--/v--> during the <!--v:clock.runs--><!--/v--> load trials below), and `CLOCK_MONOTONIC`, which is slewed, runs slow against the raw one. A latency
taken across a step has a false tail of the same length, and a disk probe that uses the wall clock shows a matching false stall.
All measurements therefore use the raw clock (`scripts/events/clock.py`, with a test for a step); data taken before that was
discarded. Steps that happened during a trial are listed in the result files.

A separate thread flushes 4 KB to the same disk ten times a second during each step. The column *slowest disk flush* shows
its worst case, since one slow flush delays everything queued behind it.

### Readings: scheduled send to robot state committed by alerts

<!--v:load.telemetry_table--><!--/v-->

**Bottleneck: the alerts consumer handles readings one after another.** At <!--v:load.telemetry_over--><!--/v--> readings/s offered, alerts and its database
together use <!--v:load.telemetry_serial--><!--/v--> of one CPU, although each may use a whole one: while one works the other waits. The backlog
collects in the stream, where it is durable and visible as consumer lag. An earlier version ran two alert queries for every
reading, also when nothing had changed; keeping the open rules in the robot's row removed them.

**The tail.** The p99 grows with the rate long before saturation. It arises after ingest: HTTP answers stay fast and the disk was
quiet in these trials, so the time passes between the broker and the commit in alerts. The consumer commits up to 64 events
in one transaction, which makes the first wait for the last. That is the likely cause; it was not isolated by an experiment.

### Missions: scheduled send to the change committed by alerts

A progress report passes ingest, the core broker, dispatch and its database, the outbox, the core broker again, and
alerts and its database: two broker flushes and two commits. *Command* is create and assign over REST.

<!--v:load.missions_table--><!--/v-->

**Bottleneck: flushes on the core broker.** Each progress event is stored there twice, as the report and as the mission change. The
broker's disk writes follow the load at <!--v:load.flush_ratio--><!--/v--> per event and level off near <!--v:load.flush_peak--><!--/v--> per second, which matches the
flush-per-message rate in the broker table above. No CPU limit is reached. Past that point events queue inside the broker,
publishes can time out after 2 s, and clients repeat them.

Changing the flush policy and nothing else moves the limit. With the core broker flushing once a second the same path sustains
<!--v:fast.rate--><!--/v--> events/s at <!--v:fast.p50--><!--/v--> median and <!--v:fast.p99--><!--/v--> p99, and then stops where the readings do, with a consumer and its database
taking turns:

<!--v:fast.missions_table--><!--/v-->

**Trials at one rate differ,** and success does not fall steadily with the rate, because the limit is the disk's and the disk varies. These
are the single trials around the limit, with the median of the independent flush probe:

<!--v:load.trials_table--><!--/v-->

In the failed trial at 100/s that median was <!--v:load.slow_flush--><!--/v-->, against <!--v:load.normal_flush--><!--/v--> in the others at 75 to 150/s, for the whole trial:
the disk was slow and the broker could not write the <!--v:load.flush_need--><!--/v--> records a second this rate needs. The third trial at 200/s ran at the
limit with a milder slowdown; why it fell so far behind was not established. The headline rate is the highest one held in every
trial up to it, measured with every message flushed.

The flushed configuration stays the default. A mission change that was acknowledged and then lost would be worse than a
lower ceiling. Batching several events per message would raise the ceiling, since the broker flushes per message.

## One trace through all services

Ingest starts or continues a W3C trace. The context travels in the message headers and is stored with outbox and
`holdback` rows, so it survives a crash or a wait. This is one fault reading, read back from Jaeger by
`scripts/events/observe_check.py`; it crosses <!--v:trace.services--><!--/v--> services and four broker hops:

<!--v:trace.tree--><!--/v-->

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
(<!--v:kind.version--><!--/v-->), applies it, disturbs it while the load generator runs and uses the same checker.
Other programs were using the machine during these trials, so they check correctness and give no timings.<!--v:kind.note--><!--/v-->

<!--v:kind.table--><!--/v-->

## Security

- Roles: `operator` changes missions, `viewer` reads, `robot` reports for the robot named in its token, `gateway`
  reports for many. Machine tokens cannot open the console.
- Input is validated by strict models with size, range and character limits; bodies are capped, and error answers never
  echo input. SQL parameters are always bound.
- Services refuse to start with a missing, short or well-known signing key. Secrets come from the environment.
- `scripts/events/stack_check.py` checks the running stack (<!--v:stack.checks--><!--/v--> settings hold): no root user, read-only file systems, no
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
