# Design notes

These notes summarise the architecture, the few formulas the code implements and where each headline number comes
from. The full result tables, screenshots and run instructions are in the [README](../README.md).

## What it does

`robot-ops-console` is a teleoperation and mission-control console for simulated robots. A FastAPI backend serves
JWT-authenticated REST, a telemetry WebSocket and WebRTC video to a React/TypeScript web UI, and talks to each robot
bridge over one bidirectional gRPC stream. Commands need a single-use confirmation token, e-stop jumps the queue,
and every command is acked by the robot. Prometheus, Alertmanager and Grafana watch the fleet, and a separate C++/Qt
OpenGL viewer renders a KITTI lidar scan. All robots are simulated: kinematic point-mass drones in Python, plus one
small rclpy node for the ROS 2 path. The only recorded data is five KITTI raw frames with their tracklet boxes; the
video is a generated test pattern. All measurements are on one laptop, over loopback or a `tc netem` veth pair.

## How it works

```mermaid
flowchart LR
    subgraph Web["web/ (React + TS)"]
        UI[pages/*.tsx<br/>Telemetry, Fleet, Map,<br/>PointCloud, Video]
        CP[CommandPanel.tsx<br/>confirm dialog]
    end
    subgraph API["backend/roc (FastAPI)"]
        APP[app.py<br/>REST + /ws/telemetry]
        AUTH[auth.py<br/>JWT, confirm tokens]
        HUB[hub.py<br/>state, priority queues, acks]
        GRPC[grpc_service.py<br/>RobotLink server]
        MET[metrics.py<br/>/metrics]
        RTC[webrtc.py<br/>aiortc test pattern]
        DIAG[diagnostics.py<br/>zip bundle]
        TR[tracing.py<br/>JSONL spans]
    end
    subgraph Robots["simulated robots"]
        SIM[bridges/sim_fleet.py<br/>N robots + AutoPilot]
        BR[bridges/ros2_bridge.py] <--> ROS[bridges/ros2_sim_robot.py]
        MOD[sim/model.py<br/>SimDrone]
    end
    UI --> APP
    CP --> AUTH --> APP
    APP --> HUB --> GRPC
    GRPC <-->|proto/roc/v1/robot.proto| SIM & BR
    SIM --> MOD
    ROS --> MOD
    MET --> PROM[Prometheus<br/>rules.yml] --> AM[Alertmanager] --> HOOK[webhook]
    PROM --> GRAF[Grafana dashboard]
    APP --> RTC & DIAG
    APP -.-> TR
    QT[viewer-qt<br/>Qt + OpenGL 3.3] --> KITTI[(data/kitti/sample)]
```

Stages:

1. **Robot model.** [`backend/roc/sim/model.py`](../backend/roc/sim/model.py) holds `SimDrone`, a point-mass model with
   a command state machine (IDLE, ARMED, TAKEOFF, HOLD, GOTO, LANDING, ESTOP, CHARGING), a geofence, altitude limits
   and battery drain, and `AutoPilot`, which flies a four-waypoint patrol and injects synthetic interventions.
2. **Bridges.** [`backend/roc/bridges/sim_fleet.py`](../backend/roc/bridges/sim_fleet.py) runs N robots at 10 Hz on
   gRPC streams; [`backend/roc/bridges/ros2_bridge.py`](../backend/roc/bridges/ros2_bridge.py) maps ROS 2 topics from
   [`backend/roc/bridges/ros2_sim_robot.py`](../backend/roc/bridges/ros2_sim_robot.py) to the same stream.
3. **Link.** [`proto/roc/v1/robot.proto`](../proto/roc/v1/robot.proto) defines `RobotLink/Connect`; telemetry, acks
   and logs go up, commands (carrying a `trace` map) come down. [`backend/roc/grpc_service.py`](../backend/roc/grpc_service.py)
   is the server side.
4. **Hub.** [`backend/roc/hub.py`](../backend/roc/hub.py) keeps per-robot state, an `asyncio.PriorityQueue` of
   commands, futures that the robot's ack resolves, logs and events.
5. **API and auth.** [`backend/roc/app.py`](../backend/roc/app.py) exposes REST, the telemetry WebSocket, the
   diagnostics zip ([`backend/roc/diagnostics.py`](../backend/roc/diagnostics.py)) and WebRTC
   ([`backend/roc/webrtc.py`](../backend/roc/webrtc.py)). [`backend/roc/auth.py`](../backend/roc/auth.py) issues
   access tokens and confirmation tokens.
6. **Observability.** [`backend/roc/metrics.py`](../backend/roc/metrics.py) exports per-robot gauges;
   [`deploy/monitoring/rules.yml`](../deploy/monitoring/rules.yml) has the recording and alert rules;
   [`deploy/grafana/dashboards/fleet-health.json`](../deploy/grafana/dashboards/fleet-health.json) is the dashboard;
   [`backend/roc/tracing.py`](../backend/roc/tracing.py) writes spans.
7. **Web UI.** [`web/src/hooks/useTelemetry.tsx`](../web/src/hooks/useTelemetry.tsx) holds the WebSocket;
   [`web/src/components/CommandPanel.tsx`](../web/src/components/CommandPanel.tsx) runs the confirm flow and shows the
   round trip; [`web/src/pages/PointCloudPage.tsx`](../web/src/pages/PointCloudPage.tsx) renders KITTI in three.js.
8. **Desktop viewer.** [`viewer-qt/src/renderer.cpp`](../viewer-qt/src/renderer.cpp) and the shaders in
   [`viewer-qt/shaders/`](../viewer-qt/shaders/) draw points and box lines;
   [`viewer-qt/src/camera.cpp`](../viewer-qt/src/camera.cpp) is the orbit camera.
9. **Benchmarks.** [`scripts/bench_cmd_latency.py`](../scripts/bench_cmd_latency.py),
   [`scripts/bench_netem.sh`](../scripts/bench_netem.sh), [`scripts/bench_alerts.py`](../scripts/bench_alerts.py),
   [`scripts/bench_fleet_scale.py`](../scripts/bench_fleet_scale.py) and the Playwright files in
   [`web/e2e/bench/`](../web/e2e/bench/) write the JSON files in [`results/`](../results/).

## Key equations

This is a systems project; the formulas below are the ones the code actually computes.

**Kinematic step** ([`backend/roc/sim/model.py`](../backend/roc/sim/model.py), `SimDrone.step`). In GOTO, with
$\mathbf d$ the vector to the target and $v_c = 5$ m/s (`CRUISE_MPS`), each step moves

$$\mathbf p \leftarrow \mathbf p + \mathbf d \cdot \frac{\min(v_c\,\Delta t,\ \lVert\mathbf d\rVert)}{\lVert\mathbf d\rVert}$$

and climb or descent are clamped to 2 m/s and 1 m/s. Battery drains at 0.08 %/s airborne and 0.004 %/s on the
ground, and charges at 1.5 %/s.

**Flat-earth position** (`enu_to_latlon`), with $R = 6\,378\,137$ m and home latitude $\varphi_0$:

$$\varphi = \varphi_0 + \frac{y}{R}, \qquad \lambda = \lambda_0 + \frac{x}{R\cos\varphi_0}$$

**Synthetic interventions** (`AutoPilot.tick`): each tick of length $\Delta t$ while airborne, an intervention
occurs with probability $\Delta t / T$, $T = 900$ s, which approximates a Poisson process with rate $1/T$.

**MTBI** ([`deploy/monitoring/rules.yml`](../deploy/monitoring/rules.yml), `roc:robot_mtbi_seconds` and
`roc:fleet_mtbi_seconds`):

$$\mathrm{MTBI} = \frac{\sum \text{mission seconds}}{\max\!\left(\sum \text{interventions},\ 1\right)}$$

**Alert conditions** (same file): heartbeat age $> 2$ s, battery $< 20$ %, e-stop $= 1$, each with `for: 0s`.

**Nearest-rank percentile** ([`web/src/lib/stats.ts`](../web/src/lib/stats.ts), `percentile`), on the sorted samples
$s_1 \le \dots \le s_n$:

$$P_p = s_{\lceil p\,n/100 \rceil}$$

**Orbit camera** ([`viewer-qt/src/camera.cpp`](../viewer-qt/src/camera.cpp), `OrbitCamera::eye`), with yaw $\psi$,
pitch $\theta$, distance $r$ around target $\mathbf t$:

$$\mathbf e = \mathbf t + r\,(\cos\theta\cos\psi,\ \cos\theta\sin\psi,\ \sin\theta)$$

**Colour mapping** ([`viewer-qt/shaders/points.vert`](../viewer-qt/shaders/points.vert), `turbo`): height or
intensity $q$ is normalised to $t = (q - q_{min}) / \max(q_{max} - q_{min}, 10^{-6})$ and passed through a
polynomial approximation of the turbo colormap.

## Design choices

- **One bidirectional gRPC stream per robot over request/response RPCs**, because telemetry, acks and logs flow up
  while commands flow down on the same connection; the bridge dials the API, and a reconnect
  replaces the robot's queue in `hub.connect`.
- **A priority queue with e-stop at priority 0 over a FIFO**, so an e-stop is never stuck behind normal commands; on
  enqueue every queued normal command is failed with "pre-empted by e-stop" (`hub.enqueue`,
  [`backend/tests/test_estop.py`](../backend/tests/test_estop.py)).
- **Separate single-use confirmation JWTs over a UI-only confirm dialog**: the token has `typ=confirm`, a 15 s lifetime
  and a `jti`, and is bound to the user and the exact command payload, so a confirmation cannot be replayed or reused
  for another command, and an access token cannot stand in for it. E-stop needs no confirmation.
- **Acks from the robot over HTTP 200 on enqueue**, so the latency numbers and the UI show the time until the robot
  accepted or rejected the command, not just until the API queued it.
- **Metrics computed in Prometheus (recording rules) over in the API**, so MTBI and robots-online follow the same
  scrape data that drives the alerts and the dashboard.
- **A capture time encoded in the video pixels over RTCP or clock-sync tricks**: 40 black/white 16 px blocks plus an
  inverted check row ([`web/src/lib/stamp.ts`](../web/src/lib/stamp.ts)), decoded in the browser per rendered frame,
  so the latency covers encode, RTP, jitter buffer, decode and render callback on one clock.
- **A small rclpy node over PX4 SITL** for the ROS 2 path, to keep load low on a shared machine; the bridge code does
  not depend on which ROS 2 node publishes the topics.
- **A custom JSONL span exporter over a collector**, so traces from the web, API and bridge processes can be joined
  offline by [`scripts/trace_report.py`](../scripts/trace_report.py); an OTLP exporter is wired through
  `ROC_OTLP_ENDPOINT` but no collector was run.

## Limits and assumptions

- Simulated robots only: kinematic point-mass drones with no attitude dynamics. PX4 SITL and Gazebo were not used.
- Docker Compose and kind manifests in [`deploy/`](../deploy/) were not run; `deploy/compose.yaml` only passed
  `docker compose config`.
- All latencies are loopback or `tc netem` on one host; there was no radio or WAN link. The machine was running
  other heavy jobs, so numbers are "busy laptop" numbers.
- Browser WebGL ran in software (SwiftShader); the Qt fps numbers are offscreen render-loop numbers with no vsync,
  through WSLg's Mesa d3d12 layer.
- The Qt viewer was built against Qt 5.15.13; the Qt 6 path was not compiled or tested.
- The WebRTC stream is a synthetic test pattern; capture-to-render excludes camera exposure and display scan-out.
- MTBI comes from synthetic interventions and says nothing about reliability.
- The fleet-scale shortfall (91-92 % of nominal at 50 to 200 robots) is not explained.
- CI was run locally through `scripts/ci_local.sh`, not on GitHub.
- The built-in logins and JWT secret are development defaults for localhost.

## Where the numbers come from

| Result | Value | Produced by | Output file |
|---|---|---|---|
| Command round trip, loopback, 52 robots streaming | p50 3.01 ms, p95 4.76 ms, p99 6.99 ms (n = 1200) | `scripts/bench_cmd_latency.py` | [`results/cmd_latency_loopback.json`](../results/cmd_latency_loopback.json) |
| Browser confirm click to ack | p50 14.3 ms, p95 34.9 ms (n = 300) | `web/e2e/bench/ui_command_latency.bench.ts` | [`results/ui_command_latency.json`](../results/ui_command_latency.json) |
| netem on operator / robot link | p50 117.8 ms / 105.4 ms | `scripts/bench_netem.sh` | [`results/cmd_latency_netem_operator_link.json`](../results/cmd_latency_netem_operator_link.json), [`results/cmd_latency_netem_robot_link.json`](../results/cmd_latency_netem_robot_link.json) |
| Emulated link ping RTT | 104.4 ms average over 50 pings | `scripts/bench_netem.sh` | [`results/netem_link.txt`](../results/netem_link.txt) |
| WebRTC capture to render | p50 53 ms, p95 69 ms | `web/e2e/bench/webrtc_latency.bench.ts` | [`results/webrtc_latency.json`](../results/webrtc_latency.json) |
| Browser point cloud (SwiftShader) | p50 37.9 fps | `web/e2e/bench/pointcloud_fps.bench.ts` | [`results/pointcloud_fps_browser.json`](../results/pointcloud_fps_browser.json) |
| Qt viewer offscreen fps | 1544.6 (RTX 4050), 936.1 (Radeon 760M), 76.6 (llvmpipe) | `scripts/qt_viewer.sh` | [`results/qt_viewer_bench_d3d12_nvidia.json`](../results/qt_viewer_bench_d3d12_nvidia.json), [`results/qt_viewer_bench_d3d12_default.json`](../results/qt_viewer_bench_d3d12_default.json), [`results/qt_viewer_bench_llvmpipe.json`](../results/qt_viewer_bench_llvmpipe.json) |
| Heartbeat-loss alert firing | p50 4.11 s, p95 5.65 s (12 trials) | `scripts/bench_alerts.py` | [`results/alert_detection.json`](../results/alert_detection.json) |
| Low-battery alert firing | p50 1.40 s, p95 4.79 s (12 trials) | `scripts/bench_alerts.py` | [`results/alert_detection.json`](../results/alert_detection.json) |
| Fleet ingest at 200 robots | 1849.9 msgs/s total, API 21.7 % of one core | `scripts/bench_fleet_scale.py` | [`results/fleet_scale.json`](../results/fleet_scale.json) |
| ROS 2 odometry rate | 24.7 Hz average vs 30 Hz timer | `ros2 topic hz` in the smoke run | [`results/ros2_smoke.txt`](../results/ros2_smoke.txt) |
| One traced command | 5 spans across web, API and bridge | `scripts/trace_report.py` | [`results/otel_trace_example.txt`](../results/otel_trace_example.txt) |
| Tests | pytest 45, Vitest 16, Playwright 8, GoogleTest 14 | `scripts/ci_local.sh`, `scripts/qt_viewer.sh` | [`results/ci_local.log`](../results/ci_local.log), [`results/qt_viewer_gtest.txt`](../results/qt_viewer_gtest.txt) |

Values with full precision are in the JSON files; the README rounds them as shown here.
