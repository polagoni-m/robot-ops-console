"""Prometheus metrics. Per-robot gauges are computed from the hub at scrape time."""

from __future__ import annotations

import time

from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest
from prometheus_client.core import GaugeMetricFamily

from .hub import Hub


class FleetCollector:
    def __init__(self, hub: Hub):
        self.hub = hub

    def collect(self):
        now = time.time()
        labels = ["robot"]
        hb = GaugeMetricFamily("roc_robot_heartbeat_age_seconds", "Seconds since last telemetry", labels=labels)
        conn = GaugeMetricFamily("roc_robot_connected", "1 if the bridge stream is open", labels=labels)
        bat = GaugeMetricFamily("roc_robot_battery_percent", "Battery state of charge", labels=labels)
        up = GaugeMetricFamily("roc_robot_uptime_seconds", "Robot-reported uptime", labels=labels)
        mis = GaugeMetricFamily("roc_robot_mission_seconds_total", "Cumulative airborne mission time", labels=labels)
        itv = GaugeMetricFamily("roc_robot_interventions_total", "Cumulative operator interventions", labels=labels)
        armed = GaugeMetricFamily("roc_robot_armed", "1 if armed", labels=labels)
        estop = GaugeMetricFamily("roc_robot_estop", "1 if in ESTOP", labels=labels)
        for rid, r in list(self.hub.robots.items()):
            t = r.telemetry
            hb.add_metric([rid], (now - r.last_seen) if r.last_seen else 1e9)
            conn.add_metric([rid], 1.0 if r.connected else 0.0)
            if t:
                bat.add_metric([rid], float(t.get("battery_pct", 0.0)))
                up.add_metric([rid], float(t.get("uptime_s", 0.0)))
                mis.add_metric([rid], float(t.get("mission_s", 0.0)))
                itv.add_metric([rid], float(t.get("interventions", 0)))
                armed.add_metric([rid], 1.0 if t.get("armed") else 0.0)
                estop.add_metric([rid], 1.0 if t.get("mode") == "ESTOP" else 0.0)
        yield from (hb, conn, bat, up, mis, itv, armed, estop)


class Metrics:
    def __init__(self, hub: Hub):
        self.registry = CollectorRegistry()
        self.registry.register(FleetCollector(hub))
        self.telemetry_msgs = Counter(
            "roc_telemetry_messages_total", "Telemetry messages received over gRPC", registry=self.registry
        )
        self.commands = Counter("roc_commands_total", "Commands dispatched", ["kind", "result"], registry=self.registry)
        self.command_latency = Histogram(
            "roc_command_ack_seconds",
            "API dispatch to robot ack",
            ["kind"],
            buckets=(0.001, 0.002, 0.005, 0.01, 0.02, 0.05, 0.1, 0.2, 0.5, 1, 2, 5),
            registry=self.registry,
        )
        # background loops of the event feed, same names as in the event services
        self.loop_up = Gauge(
            "roc_events_loop_up",
            "1 while a background loop makes progress, 0 when it is dead",
            ["loop"],
            registry=self.registry,
        )
        self.loop_crashes = Counter(
            "roc_events_loop_crashes_total", "Unexpected ends of a background loop", ["loop"], registry=self.registry
        )
        self.ws_clients = Gauge("roc_ws_clients", "Open telemetry WebSockets", registry=self.registry)

    def render(self) -> bytes:
        return generate_latest(self.registry)
