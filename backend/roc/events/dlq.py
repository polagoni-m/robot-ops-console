"""Dead-letter tool.

  python -m roc.events.dlq list    [--stream DLQ|DLQ_TELEMETRY]
  python -m roc.events.dlq replay  [--stream ...] [--seq N]
  python -m roc.events.dlq discard  --stream ... --seq N

Replay publishes the original bytes to the original subject and deletes the dead letter only after the
broker confirms. The event id inside the envelope is unchanged, so consumers that already handled the event
ignore it. The broker-level message id is new: with the old one, a replay inside the broker's duplicate
window would be dropped without an error.
"""

from __future__ import annotations

import argparse
import asyncio
import json

from nats.js.errors import NotFoundError

from .broker import Broker
from .config import EventSettings
from .topology import STREAMS

DLQ_STREAMS = ("DLQ", "DLQ_TELEMETRY")


async def entries(js, stream: str) -> list[dict]:
    st = (await js.stream_info(stream)).state
    out = []
    for seq in range(st.first_seq, st.last_seq + 1) if st.messages else ():
        try:
            m = await js.get_msg(stream, seq)
        except NotFoundError:
            continue  # already replayed or discarded
        h = m.headers or {}
        out.append(
            {
                "stream": stream,
                "seq": seq,
                "subject": h.get("Dlq-Subject"),
                "consumer": h.get("Dlq-Consumer"),
                "reason": h.get("Dlq-Reason"),
                "attempts": h.get("Dlq-Attempts"),
                "event_id": h.get("Dlq-Event-Id"),
                "traceparent": h.get("traceparent"),
                "data": m.data,
            }
        )
    return out


def _allowed_subject(subject: str | None) -> bool:
    return any((subject or "").startswith(p.rstrip("*>")) for s in STREAMS.values() if s.dlq for p in s.subjects)


async def replay(broker: Broker, stream: str, seq: int | None = None) -> int:
    n = 0
    for e in await entries(broker.js, stream):
        if seq is not None and e["seq"] != seq:
            continue
        if not _allowed_subject(e["subject"]):
            raise ValueError(f"dead letter {e['seq']} has no valid original subject")
        trace = {"traceparent": e["traceparent"]} if e["traceparent"] else {}
        await broker.publish(e["subject"], e["data"], msg_id=f"replay-{stream}-{e['seq']}", trace=trace)
        await broker.js.delete_msg(stream, e["seq"])
        n += 1
    return n


async def _main() -> None:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("action", choices=("list", "replay", "discard"))
    p.add_argument("--stream", choices=DLQ_STREAMS, default="DLQ")
    p.add_argument("--seq", type=int)
    a = p.parse_args()
    broker = Broker(EventSettings(), "dlq-tool", STREAMS[a.stream].tier)
    await broker.connect(attempts=5)
    try:
        if a.action == "list":
            for e in await entries(broker.js, a.stream):
                print(json.dumps({**e, "data": e["data"].decode(errors="replace")[:500]}))
        elif a.action == "replay":
            print(json.dumps({"replayed": await replay(broker, a.stream, a.seq)}))
        else:
            if a.seq is None:
                p.error("discard needs --seq")
            await broker.js.delete_msg(a.stream, a.seq)
            print(json.dumps({"discarded": a.seq}))
    finally:
        await broker.close()


if __name__ == "__main__":
    asyncio.run(_main())
