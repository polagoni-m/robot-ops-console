"""Streams, durable consumers and the job that creates them (`python -m roc.events.topology`).

Services bind to consumers that already exist and have no permission to create them. That matters for the
two interest-retention streams: a message published while no consumer exists would be discarded.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass

from nats.js import api
from nats.js.errors import NotFoundError

from .config import DAY_S, DEFAULT_INBOX_S, MAX_READING_AGE_S, TELEMETRY_INBOX_S, EventSettings

log = logging.getLogger("roc.events.topology")

MB = 1024 * 1024
ACK_WAIT_S = 5.0


@dataclass(frozen=True)
class Stream:
    name: str
    subjects: tuple[str, ...]
    retention: api.RetentionPolicy
    max_age_s: float
    max_bytes: int
    inbox_s: float  # how long consumers of this stream remember event ids
    dlq: str = ""
    duplicate_window_s: float = 120.0


INTEREST, LIMITS = api.RetentionPolicy.INTEREST, api.RetentionPolicy.LIMITS

STREAMS = {
    s.name: s
    for s in (
        # Consumed once by one service, so messages go away when acknowledged. discard=new: a full stream
        # refuses the publisher (back-pressure) and never drops an unread event.
        Stream("TELEMETRY", ("fleet.telemetry.v1.*",), INTEREST, DAY_S, 256 * MB, TELEMETRY_INBOX_S, "DLQ_TELEMETRY"),
        Stream("PROGRESS", ("fleet.progress.v1.*",), INTEREST, 7 * DAY_S, 64 * MB, DEFAULT_INBOX_S, "DLQ"),
        # Kept for replay: the console rebuilds its view from these.
        Stream("MISSIONS", ("fleet.mission.v1.>",), LIMITS, 7 * DAY_S, 512 * MB, DEFAULT_INBOX_S, "DLQ"),
        Stream("ALERTS", ("fleet.alert.v1.*",), LIMITS, 7 * DAY_S, 128 * MB, DEFAULT_INBOX_S, "DLQ"),
        Stream("DLQ", ("dlq.PROGRESS.>", "dlq.MISSIONS.>", "dlq.ALERTS.>"), LIMITS, 30 * DAY_S, 64 * MB, 0),
        Stream("DLQ_TELEMETRY", ("dlq.TELEMETRY.>",), LIMITS, DAY_S, 64 * MB, 0),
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
    """Event ids must be remembered longer than any old copy of the event can take to come back."""
    for s in STREAMS.values():
        if not s.dlq:
            continue
        horizon = s.max_age_s + STREAMS[s.dlq].max_age_s
        if s.inbox_s <= horizon:
            raise ValueError(f"{s.name}: inbox window {s.inbox_s} s must exceed redelivery + replay {horizon} s")
    if MAX_READING_AGE_S >= TELEMETRY_INBOX_S:
        raise ValueError("ingest accepts readings older than the telemetry inbox window")


def telemetry_subject(robot_id: str) -> str:
    return f"fleet.telemetry.v1.{robot_id}"


def progress_subject(robot_id: str) -> str:
    return f"fleet.progress.v1.{robot_id}"


def mission_subject(robot_id: str | None) -> str:
    return f"fleet.mission.v1.robot.{robot_id}" if robot_id else "fleet.mission.v1.pool"


def alert_subject(robot_id: str) -> str:
    return f"fleet.alert.v1.{robot_id}"


async def ensure_topology(js, telemetry_max_bytes: int | None = None) -> None:
    check_dedupe_windows()
    for s in STREAMS.values():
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
    log.info("topology ready: %d streams, %d consumers", len(STREAMS), len(CONSUMERS))


async def _main() -> None:
    from .broker import Broker

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s %(message)s")
    broker = Broker(EventSettings(), "topology")
    await broker.connect()
    try:
        await ensure_topology(broker.js)
    finally:
        await broker.close()


if __name__ == "__main__":
    asyncio.run(_main())
