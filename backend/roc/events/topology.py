"""Streams, durable consumers and the job that creates them (`python -m roc.events.topology`).

Services bind to consumers that already exist and have no permission to create them. That matters for the
telemetry stream, which uses interest retention: a message published while no consumer exists would be discarded.

There are two servers because durability costs one fsync per message (NATS has no group commit, atomic
batches included), and with interest retention every acknowledgement deletes a message, which is another
write. docs/EVENT_SERVICES.md has the measurements.
  core       sync_interval "always": acknowledged means flushed to disk. Missions, alerts, progress. Limits
             retention, so consuming costs no flush.
  telemetry  sync_interval "1s": acknowledged means written to the kernel. A killed process loses nothing, a
             power cut can lose about the last second of readings, which newer readings replace.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass

from nats.js import api
from nats.js.errors import NotFoundError

from .config import (
    DAY_S,
    DEFAULT_AGE_S,
    DEFAULT_INBOX_S,
    MAX_CLOCK_SKEW_S,
    MAX_READING_AGE_S,
    TELEMETRY_AGE_S,
    TELEMETRY_INBOX_S,
    WINDOW_MARGIN_S,
    EventSettings,
)

log = logging.getLogger("roc.events.topology")

MB = 1024 * 1024
ACK_WAIT_S = 5.0
DLQ_HEADERS = ("Dlq-Subject", "Dlq-Reason", "Dlq-Attempts", "Dlq-Consumer", "Dlq-Event-Id")


@dataclass(frozen=True)
class Stream:
    name: str
    subjects: tuple[str, ...]
    retention: api.RetentionPolicy
    max_age_s: float
    max_bytes: int
    inbox_s: float = 0  # how long consumers of this stream remember event ids
    age_s: float = 0  # how old an event may be when it is handled
    dlq: str = ""
    resend_s: float = 0  # how long a client can have the same event accepted again
    tier: str = "core"
    duplicate_window_s: float = 120.0


RESEND_S = MAX_READING_AGE_S + MAX_CLOCK_SKEW_S
INTEREST, LIMITS = api.RetentionPolicy.INTEREST, api.RetentionPolicy.LIMITS

STREAMS = {
    s.name: s
    for s in (
        # Consumed once by one service, so messages go away when acknowledged. discard=new: a full stream
        # refuses the publisher (back-pressure) and never drops an unread event.
        Stream(
            "TELEMETRY",
            ("fleet.telemetry.v1.*",),
            INTEREST,
            DAY_S,
            256 * MB,
            TELEMETRY_INBOX_S,
            TELEMETRY_AGE_S,
            "DLQ_TELEMETRY",
            RESEND_S,
            tier="telemetry",
        ),
        Stream("DLQ_TELEMETRY", ("dlq.TELEMETRY.>",), LIMITS, DAY_S, 64 * MB, tier="telemetry"),
        # Kept until max_age. The console rebuilds its view from missions and alerts.
        Stream(
            "PROGRESS",
            ("fleet.progress.v1.*",),
            LIMITS,
            DAY_S,
            256 * MB,
            DEFAULT_INBOX_S,
            DEFAULT_AGE_S,
            "DLQ",
            RESEND_S,
        ),
        Stream("MISSIONS", ("fleet.mission.v1.>",), LIMITS, 7 * DAY_S, 512 * MB, DEFAULT_INBOX_S, DEFAULT_AGE_S, "DLQ"),
        Stream("ALERTS", ("fleet.alert.v1.*",), LIMITS, 7 * DAY_S, 128 * MB, DEFAULT_INBOX_S, DEFAULT_AGE_S, "DLQ"),
        Stream("DLQ", ("dlq.PROGRESS.>", "dlq.MISSIONS.>", "dlq.ALERTS.>"), LIMITS, 30 * DAY_S, 64 * MB),
    )
}


@dataclass(frozen=True)
class ConsumerSpec:
    durable: str
    stream: str
    filter_subject: str
    max_ack_pending: int = 1000


CONSUMERS = {
    c.durable: c
    for c in (
        ConsumerSpec("alerts-telemetry", "TELEMETRY", "fleet.telemetry.v1.*", 2000),
        ConsumerSpec("alerts-missions", "MISSIONS", "fleet.mission.v1.robot.*"),
        ConsumerSpec("dispatch-progress", "PROGRESS", "fleet.progress.v1.*"),
        ConsumerSpec("dispatch-alerts", "ALERTS", "fleet.alert.v1.*"),
    )
}


def check_dedupe_windows() -> None:
    """Event ids must be remembered longer than any old copy of the event can take to come back.

    Handled first at time 0. A client can have the event accepted again until `resend_s`, and that copy may be handled
    until `age_s` later, by whatever way it comes: redelivery, dead-letter replay, or being dead-lettered again."""
    for s in STREAMS.values():
        if not s.dlq:
            continue
        one_trip = s.max_age_s + STREAMS[s.dlq].max_age_s + s.max_age_s
        if s.age_s < one_trip:
            raise ValueError(f"{s.name}: age limit {s.age_s} s refuses a dead letter replayed in time ({one_trip} s)")
        needed = s.resend_s + s.age_s + WINDOW_MARGIN_S
        if s.inbox_s < needed:
            raise ValueError(f"{s.name}: inbox window {s.inbox_s} s must cover resend + age + margin, {needed} s")


def telemetry_subject(robot_id: str) -> str:
    return f"fleet.telemetry.v1.{robot_id}"


def progress_subject(robot_id: str) -> str:
    return f"fleet.progress.v1.{robot_id}"


def mission_subject(robot_id: str | None) -> str:
    return f"fleet.mission.v1.robot.{robot_id}" if robot_id else "fleet.mission.v1.pool"


def alert_subject(robot_id: str) -> str:
    return f"fleet.alert.v1.{robot_id}"


async def ensure_topology(js, tiers: tuple[str, ...] = ("core", "telemetry"), telemetry_max_bytes: int = 0) -> None:
    """Create or update the streams of the given tiers on one server."""
    check_dedupe_windows()
    for s in STREAMS.values():
        if s.tier not in tiers:
            continue
        cfg = api.StreamConfig(
            name=s.name,
            subjects=list(s.subjects),
            retention=s.retention,
            discard=api.DiscardPolicy.NEW,
            max_age=s.max_age_s,
            max_bytes=telemetry_max_bytes if telemetry_max_bytes and s.name == "TELEMETRY" else s.max_bytes,
            max_msg_size=MB,
            storage=api.StorageType.FILE,
            duplicate_window=s.duplicate_window_s,
            num_replicas=1,
        )
        try:
            await js.stream_info(s.name)
            await js.update_stream(cfg)
        except NotFoundError:
            await js.add_stream(cfg)
    for c in CONSUMERS.values():
        if STREAMS[c.stream].tier not in tiers:
            continue
        await js.add_consumer(
            c.stream,
            api.ConsumerConfig(
                durable_name=c.durable,
                filter_subject=c.filter_subject,
                ack_policy=api.AckPolicy.EXPLICIT,
                ack_wait=ACK_WAIT_S,
                # The broker stops delivering at max_deliver without telling anyone, so it stays unlimited
                # and the consumer moves a failing event to the dead-letter stream itself.
                max_deliver=-1,
                max_ack_pending=c.max_ack_pending,
            ),
        )
    log.info("topology ready: %s", ", ".join(tiers))


async def _main() -> None:
    from .broker import Brokers

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    brokers = Brokers(EventSettings(), "topology")
    await brokers.connect()
    try:
        if len(brokers.all) == 1:
            await ensure_topology(brokers.core.js)
        else:
            await ensure_topology(brokers.core.js, ("core",))
            await ensure_topology(brokers.telemetry.js, ("telemetry",))
    finally:
        await brokers.close()


if __name__ == "__main__":
    asyncio.run(_main())
