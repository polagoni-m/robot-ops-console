"""NATS connection wrapper: publish with broker acknowledgement, trace headers, connection state."""

from __future__ import annotations

import asyncio
import logging

import nats
from nats.js.errors import APIError

from ..tracing import inject_dict
from .config import EventSettings

log = logging.getLogger("roc.events.broker")


class BrokerUnavailableError(Exception):
    """The broker did not confirm that it stored the message (down, timed out, or stream full)."""


class Broker:
    def __init__(self, settings: EventSettings, name: str, tier: str = "core"):
        self.settings = settings
        self.url = (settings.nats_telemetry_url if tier == "telemetry" else "") or settings.nats_url
        self.name = name
        self.nc: nats.NATS | None = None
        self.js = None

    @property
    def connected(self) -> bool:
        return self.nc is not None and self.nc.is_connected

    async def connect(self, attempts: int = 60) -> None:
        async def on_error(e):
            log.warning("broker error: %s", type(e).__name__ + (f": {e}" if str(e) else ""))

        async def on_disconnect():
            log.warning("broker disconnected")

        async def on_reconnect():
            log.info("broker reconnected")

        s = self.settings
        for i in range(attempts):
            try:
                self.nc = await nats.connect(
                    self.url,
                    name=self.name,
                    user=s.nats_user or None,
                    password=s.nats_password or None,
                    # each service has its own reply prefix, so permissions keep one from reading another's replies
                    inbox_prefix=f"_INBOX_{s.nats_user}" if s.nats_user else "_INBOX",
                    connect_timeout=2,
                    reconnect_time_wait=0.25,
                    max_reconnect_attempts=-1,
                    ping_interval=2,
                    max_outstanding_pings=2,
                    error_cb=on_error,
                    disconnected_cb=on_disconnect,
                    reconnected_cb=on_reconnect,
                )
                self.js = self.nc.jetstream(timeout=s.publish_timeout_s)
                return
            except (OSError, nats.errors.Error, asyncio.TimeoutError) as e:
                if i == attempts - 1:
                    raise BrokerUnavailableError(str(e)) from e
                await asyncio.sleep(0.5)

    async def publish(
        self, subject: str, payload: bytes, msg_id: str, trace: dict[str, str] | None = None, extra: dict | None = None
    ) -> bool:
        """Publish and wait until the broker confirms the write. Returns True if the broker saw this id before."""
        if not self.connected:
            raise BrokerUnavailableError("not connected")
        headers = {**(trace if trace is not None else inject_dict()), **(extra or {}), "Nats-Msg-Id": msg_id}
        try:
            ack = await self.js.publish(subject, payload, headers=headers)
        except (nats.errors.Error, asyncio.TimeoutError, OSError) as e:
            detail = e.description if isinstance(e, APIError) else str(e)
            raise BrokerUnavailableError(f"{type(e).__name__}: {detail}") from e
        return bool(ack.duplicate)

    async def close(self) -> None:
        if self.nc and not self.nc.is_closed:
            try:
                await asyncio.wait_for(self.nc.close(), 3)
            except (asyncio.TimeoutError, nats.errors.Error):
                pass


class Brokers:
    """The core and the telemetry server. One connection when both are the same."""

    def __init__(self, settings: EventSettings, name: str):
        self.core = Broker(settings, name)
        tele = Broker(settings, name, "telemetry")
        self.telemetry = tele if tele.url != self.core.url else self.core

    def __getitem__(self, tier: str) -> Broker:
        return self.telemetry if tier == "telemetry" else self.core

    @property
    def all(self) -> list[Broker]:
        return list({id(b): b for b in (self.core, self.telemetry)}.values())

    async def connect(self, **kw) -> None:
        for b in self.all:
            await b.connect(**kw)

    async def close(self) -> None:
        for b in self.all:
            await b.close()

    def checks(self) -> dict[str, bool]:
        return {"broker_core": self.core.connected, "broker_telemetry": self.telemetry.connected}


async def cancel_all(tasks: list[asyncio.Task]) -> None:
    """Cancel and wait for the end. If the connection is closed while a cancelled fetch is still unwinding,
    the client library reports ConnectionClosedError in place of the cancellation and the task lives on."""
    for t in tasks:
        t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)
