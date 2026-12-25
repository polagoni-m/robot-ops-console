# robot-ops-console

![Local CI run of the robot ops console](docs/img/demo.gif)

*Local CI run of the robot ops console: protobuf generation, ruff, 45 backend pytest tests, TypeScript, ESLint, Vitest, 8 Playwright end-to-end tests against the simulated fleet and 14 C++ viewer GoogleTests (replay of the committed log `results/ci_local.log`, sped up)*

A teleoperation and mission-control console for **simulated robots**. It has a browser UI and a backend, fleet observability, and a desktop C++ point-cloud viewer:

- **Backend** (Python, FastAPI): JWT auth with `viewer` and `operator` roles. Live telemetry over WebSocket. A command API (arm, takeoff, goto, land, reset, e-stop) with single-use confirmation tokens and robot acks. WebRTC video through aiortc. A remote-diagnostics zip per robot. Prometheus metrics and OpenTelemetry spans.
- **Robot link** (gRPC, protobuf): each robot bridge holds one bidirectional stream (`roc.v1.RobotLink/Connect`). Telemetry, acks and logs go up; commands come down, and an e-stop jumps the queue. There are two bridges:
  1. a **ROS 2 bridge** (rclpy) talking to a small kinematic ROS 2 drone node;
  2. a **pure-Python simulated fleet** of N robots used for observability and load tests.
- **Web UI** (React, TypeScript, Vite): TanStack Query for REST state and a WebSocket hook for telemetry. It has live uPlot charts and a three.js KITTI point-cloud viewer with 3D boxes. The Leaflet map has an offline tile fallback. A command panel shows a confirmation dialog and the measured round-trip latency. There is also a fleet health table with diagnostics download, and a WebRTC video page that measures its own latency.
- **Observability**: Prometheus scrapes per-robot heartbeat age, battery, uptime, mission time and interventions, and derives MTBI from them. Alert rules cover heartbeat loss, low battery and e-stop. Alertmanager delivers to a webhook, and a provisioned Grafana dashboard shows the fleet.
- **Event services** (Python, NATS JetStream, PostgreSQL, Docker Compose, Kubernetes): telemetry ingest, mission dispatch and alerts as separate services with their own databases, connected by versioned events. See [below](#event-services).
- **Desktop viewer** (C++17, Qt, OpenGL 3.3 core): renders a KITTI scan with a custom GLSL shader (turbo colormap by height or intensity, round points, adjustable size). It draws 3D boxes as line primitives and has an orbit camera. A headless benchmark mode writes fps to `results/`, and GoogleTest covers the loader, box geometry and camera math.

All robots in this project are simulated. Every number below comes from a file in [`results/`](results/).

![telemetry and command confirmation](docs/img/telemetry_confirm.png)

## Architecture

```mermaid
flowchart LR
  subgraph Browser["Browser (React + TS)"]
    UI[Telemetry / Command / Map / Point cloud / Video / Fleet]
  end
  subgraph API["roc-api (FastAPI, one process)"]
    REST[REST + JWT]
    WS[WebSocket /ws/telemetry]
    RTC[aiortc WebRTC]
    HUB[Hub: state, priority command queues, acks, logs]
    GRPC[gRPC RobotLink server]
    MET["/metrics"]
  end
  subgraph Robots["Simulated robots"]
    SIM["sim_fleet.py (N robots, 10 Hz)"]
    BR[ros2_bridge.py rclpy] <-- "ROS 2 topics (domain 76)" --> ROSBOT[ros2_sim_robot.py]
  end
  UI -- "HTTP REST (TanStack Query), traceparent" --> REST
  UI <-- "telemetry batches 20 Hz" --> WS
  UI <-- "SRTP video" --> RTC
  REST --> HUB --> GRPC
  GRPC <-- "bidi stream: telemetry/acks up, commands down" --> SIM
  GRPC <-- "bidi stream" --> BR
  MET --> PROM[Prometheus :17090] --> AM[Alertmanager :17093] --> HOOK[webhook]
  PROM --> GRAF[Grafana :17300]
  API -. "spans (JSONL / OTLP)" .-> TR[(traces/)]
  SIM -. spans .-> TR
```

One command, as traced (`results/otel_trace_example.txt`, written by `scripts/trace_report.py` from the per-process span files):

```
offset_ms   dur_ms  span
    0.000   12.800  roc-web: ui.confirm_command
    3.517    2.318    roc-api: POST /api/commands/confirm
    4.551    1.001    roc-api: api.command
    4.652    0.228      roc-api: grpc.send_command
    5.136    0.017      roc-sim-bridge: bridge.execute
```

The full path is `roc-web: ui.confirm_command` → `roc-api: POST /api/commands/confirm` → `api.command` → `grpc.send_command` → `roc-sim-bridge: bridge.execute`. The ack comes back on the same gRPC stream and resolves the API request's future. The browser sends a W3C `traceparent` header and posts its own span to `/api/traces/ui`. The trace context travels inside the protobuf `Command.trace` map.

E-stop handling: e-stop needs no confirmation. It goes into the robot's priority queue at priority 0, and every queued normal command is failed with "pre-empted by e-stop" (`backend/tests/test_estop.py`). Once e-stopped, the robot rejects everything except `reset`.

## Event services

Telemetry ingest, mission dispatch and alerting run as separate containers that share no database. They talk through NATS JetStream, and the console follows the resulting events. In every failure trial, each accepted event that belongs to its mission and robot had its database effect once, with mission changes in order per robot; reports that do not belong were dead-lettered and changed nothing.

- **Failure-tested:** <!--v:chaos.trials-->100<!--/v--> trials of <!--v:chaos.scenarios-->20<!--/v--> kinds of fault (SIGKILL of every service, broker and database, repeated database restarts, cut database sessions, partitions, delay and loss, duplicated and shuffled streams, a poison event, a slow consumer) over <!--v:chaos.events-->269,612<!--/v--> events. Compared with an independent record: <!--v:chaos.lost-->0<!--/v--> lost, <!--v:chaos.duplicates-->0<!--/v--> duplicate effects, <!--v:chaos.order-->0<!--/v--> out of order.
- **Measured to saturation:** <!--v:load.telemetry_rate-->1,000<!--/v--> readings/s sustained at <!--v:load.telemetry_p50-->17 ms<!--/v--> median and <!--v:load.telemetry_p99-->175 ms<!--/v--> p99 end to end; <!--v:load.missions_rate-->75<!--/v--> mission progress reports/s at <!--v:load.missions_p50-->35 ms<!--/v--> and <!--v:load.missions_p99-->498 ms<!--/v--> through two broker writes, each flushed to disk (`sync_interval: always`), and two database commits.
- **How:** transactional outbox, idempotent consumers, per-robot sequencing with hold-back, retries with backoff, dead letters with replay, optimistic concurrency with `If-Match`, back-pressure from the broker to the HTTP client, one OpenTelemetry trace across all services.
- **Tests that are tested:** <!--v:tests.integration-->78<!--/v--> integration tests against real NATS and PostgreSQL, and <!--v:mutations.caught-->43<!--/v--> of <!--v:mutations.total-->43<!--/v--> deliberate code mutations caught.
- **Kubernetes:** the same images ran on a local kind cluster through rolling restarts, pod kills and broker kills under load, with the same result.

```bash
scripts/events/gen_env.sh
docker compose -f deploy/events/compose.yaml up -d --build --wait
scripts/events/smoke.sh        # settings, a checked clean run, a short failure run
```

Durations and latencies here are measured with the host's raw hardware clock (`CLOCK_MONOTONIC_RAW`). Design, guarantees and their limits, all result tables and a debugging write-up of three failures: [docs/EVENT_SERVICES.md](docs/EVENT_SERVICES.md).

## Quick start (local processes, no Docker)

Requirements: Python 3.10+, Node 22, and for the ROS path, ROS 2 Jazzy. Ports: API 17000, gRPC 17051, web 17173, Prometheus 17090, Alertmanager 17093, Grafana 17300.

```bash
python -m venv --system-site-packages .venv && . .venv/bin/activate
pip install -e ".[dev,webrtc]" && bash scripts/gen_proto.sh
python scripts/prepare_kitti.py --raw ~/data/av/kitti_raw/2011_09_26   # or no args: uses the committed 1-frame sample
(cd web && npm ci && npx playwright install --only-shell chromium)

scripts/stack.sh up --fleet 20 [--ros] [--monitoring]   # API + 2 demo robots + 20 autopilot robots (+ ROS 2 robot, + Prometheus/Alertmanager/Grafana)
(cd web && npm run dev)                                  # http://127.0.0.1:17173  (operator / operator-pass, viewer / viewer-pass)
scripts/stack.sh down
```

The `--monitoring` flag needs Prometheus, Alertmanager and Grafana binaries. `scripts/fetch_monitoring.sh` gets them without root or Docker: it downloads the Ubuntu `.deb` files with `apt-get download` and extracts them with `dpkg -x`, and fetches the Grafana OSS tarball.

Tests and benchmarks:

```bash
pytest -q                                   # backend
(cd web && npx tsc -b --noEmit && npx eslint . && npx vitest run)
scripts/e2e.sh                              # Playwright e2e (Chromium); starts/stops the stack itself
scripts/ci_local.sh                         # every step of .github/workflows/ci.yml, log in results/ci_local.log
scripts/qt_viewer.sh                        # build Qt viewer, ctest, headless GL benchmarks
python scripts/bench_cmd_latency.py --out results/cmd_latency_loopback.json
sudo -v && scripts/bench_netem.sh           # netns + tc netem, needs sudo
python scripts/bench_alerts.py              # needs: scripts/stack.sh up --fleet 50 --monitoring
python scripts/bench_fleet_scale.py         # needs: scripts/stack.sh up --fleet 0 --monitoring
(cd web && npx playwright test --project=bench)   # UI latency, point-cloud fps, WebRTC latency, screenshots
```

Container and Kubernetes manifests for the console with its simulated fleet are in `deploy/`: `compose.yaml`, `docker/*.Dockerfile` and `k8s/roc.yaml` for a reduced kind deployment. Those were **not run** on the build machine; see Limitations. The event services have their own Compose file and manifests, which were.

## Results

Build machine: AMD Ryzen 5 8645HS (6 cores / 12 threads), 16 GB RAM, NVIDIA RTX 4050 Laptop GPU 6 GB plus the Radeon 760M iGPU. Windows 11 with WSL2 Ubuntu 24.04 (kernel 6.18). Other heavy builds were running at the same time (a Buildroot cross-compile, an ML training job and Zephyr tests), and all of this project's processes ran under `nice -n 10`. Treat the latencies as "on a busy laptop" numbers.

### Command round trip (simulated robot, ack included)

| Path | n | p50 | p95 | p99 | Source |
|---|---|---|---|---|---|
| Scripted HTTP client → API → gRPC → sim robot → ack, loopback, 52 robots streaming | 1200 | 3.01 ms | 4.76 ms | 6.99 ms | `results/cmd_latency_loopback.json` (`all_dispatch_requests_ms`) |
| Of which: server dispatch → robot ack | 1200 | 1.09 ms | 1.61 ms | 2.67 ms | same file (`server_dispatch_to_ack_ms`) |
| Browser (headless Chromium): Confirm/E-STOP click handler → ack response | 300 | 14.3 ms | 34.9 ms | 52.1 ms | `results/ui_command_latency.json` (`in_page_ms`) |
| Same, observed from Playwright (click() → ack rendered in DOM) | 300 | 64 ms | 121 ms | 139 ms | `results/ui_command_latency.json` (`playwright_observed_ms`) |
| netem on the **operator** link (client in a netns, 50 ms ±10 ms + 1 % loss each way) | 300 | 117.8 ms | 147.8 ms | 561.5 ms | `results/cmd_latency_netem_operator_link.json` |
| netem on the **robot** link (sim robot's gRPC stream from the netns) | 300 | 105.4 ms | 130.4 ms | 258.7 ms | `results/cmd_latency_netem_robot_link.json` |

The emulated link measured 104.4 ms average ping RTT (min 64.6, max 186.4) over 50 pings (`results/netem_link.txt`). Neither netem run had errors or rejected acks. The p99 tails (561 ms and 259 ms) are TCP retransmissions after packet loss. Each cycle sends arm (confirmed), then e-stop (immediate), then reset (confirmed), so every command is valid and acked.

### Video, point cloud, alerts, scale

| Measurement | Result | Source |
|---|---|---|
| WebRTC capture-to-render latency, synthetic 640×360 @ 30 fps, VP8, loopback | p50 53 ms, p95 69 ms, p99 71 ms (898 frames in 30 s, 0 decode failures, max 1820 ms) | `results/webrtc_latency.json` |
| Browser point cloud (three.js), 122,320 points + 7 boxes, 1280×800 page, camera orbiting every frame | p50 37.9 fps (min 24.6, p95 43.3; 22 one-second samples) on **SwiftShader (CPU WebGL)**: `ANGLE (Google, Vulkan 1.3.0 (SwiftShader Device (Subzero)...))` | `results/pointcloud_fps_browser.json` |
| Qt/OpenGL viewer, 122,320 points + 7 boxes, 1280×720 offscreen FBO, `glFinish()` every frame | NVIDIA RTX 4050 via Mesa d3d12 (WSLg): 1544.6 fps mean, frame p50 0.62 ms | `results/qt_viewer_bench_d3d12_nvidia.json` |
| | AMD Radeon 760M via Mesa d3d12: 936.1 fps mean, frame p50 1.04 ms | `results/qt_viewer_bench_d3d12_default.json` |
| | Mesa llvmpipe (CPU): 76.6 fps mean, frame p50 12.7 ms | `results/qt_viewer_bench_llvmpipe.json` |
| Alert detection, heartbeat loss (robot stops sending; threshold 2 s of silence), 12 trials | Prometheus firing p50 4.11 s, p95 5.65 s; Alertmanager webhook p50 4.10 s, p95 5.59 s | `results/alert_detection.json` |
| Alert detection, battery drop to 15 % (threshold 20 %), 12 trials | Prometheus firing p50 1.40 s, p95 4.79 s; Alertmanager webhook p50 1.35 s, p95 4.79 s | `results/alert_detection.json` |
| Fleet scale, 10 Hz telemetry per robot (API ingest, msgs/s total incl. 20 msgs/s baseline) | 20 robots: 220.8 msgs/s; 50: 474.6; 100: 934.8; 200: 1849.9 msgs/s. API CPU at 200 robots: 21.7 % of one core | `results/fleet_scale.json` |
| Prometheus samples per scrape of `/metrics` (1 s scrape) | 179 / 579 / 1379 / 2979 for the 20 / 50 / 100 / 200 steps (cumulative: robots from earlier steps stay registered) | `results/fleet_scale.json` |

Notes:
- **Alert timing.** The heartbeat number includes the 2 s silence threshold by design. The rest is the 1 s scrape interval, the 1 s rule evaluation and load on a shared machine. Webhook times are sometimes a few ms earlier than the "Prometheus firing" times because the bench polls the Prometheus API every 50 ms. Alert rules: `deploy/monitoring/rules.yml`.
- **Fleet scale.** After subtracting the 20 msgs/s demo-robot baseline, the API received 100.4 % of the nominal 10 Hz per robot at 20 robots (200.9 / 200 msgs/s), but only 91–92 % at 50, 100 and 200 robots (454.6 / 500, 914.9 / 1000, 1829.9 / 2000 msgs/s; `api_received_msgs_per_s_minus_baseline`). The shortfall is **unexplained**: I did not determine whether it comes from the simulator's scheduling, the gRPC transport or the ingest side.
- **Qt fps.** These are offscreen render-loop numbers with no presentation or vsync. They show headroom over the 60 fps goal, not on-screen frame rate. The GPU numbers go through WSLg's Mesa d3d12 driver; the first GL path tried (plain xcb) came up as llvmpipe.

![point cloud](docs/img/pointcloud.png)
![Qt viewer](docs/img/qt_viewer.png)
![Grafana](docs/img/grafana.png)

More screenshots: `docs/img/fleet.png`, `docs/img/map_offline.png`, `docs/img/video.png`. They are taken by `web/e2e/bench/screenshots.bench.ts`.

### Tests

| Suite | Count | Where |
|---|---|---|
| pytest (auth, command validation, confirmation tokens, e-stop priority, gRPC round trip + trace propagation, bridge reconnect and ack-timeout handling, WebSocket incl. token expiry, metrics, diagnostics zip, sim model, WebRTC stamp codec) | 45 | `backend/tests`, log in `results/ci_local.log` |
| Vitest (percentiles, ring buffer, timestamp decoder, KITTI parser, box geometry, colormap, telemetry history, health, missions) | <!--v:tests.vitest-->19<!--/v--> | `web/src/lib/*.test.ts` |
| pytest, event services: contract tests for every event schema, ingest, configuration, console view | <!--v:tests.events_unit-->93<!--/v--> | `backend/tests/test_events_*.py`, log in `results/events/ci_local.log` |
| pytest, event services against real NATS and PostgreSQL | <!--v:tests.integration-->78<!--/v--> | `backend/tests_integration` |
| Playwright, Missions page against the event services | <!--v:tests.events_e2e-->3<!--/v--> | `web/e2e/events` |
| Playwright e2e, Chromium (login → live telemetry → confirmed command → ack; cancel dialog; e-stop path; viewer role; point cloud renders; offline map; fleet + diagnostics download; WebRTC) | 8 | `web/e2e/console.spec.ts` |
| GoogleTest (KITTI loader, box geometry, camera math) | 14 | `viewer-qt/tests`, `results/qt_viewer_gtest.txt` |

Lint and type checks are `ruff check`, `ruff format --check`, `eslint` and `tsc --noEmit`. `.github/workflows/ci.yml` defines the CI, which was **run only locally** through `scripts/ci_local.sh` (`results/ci_local.log`; with the event services `results/events/ci_local.log`), never on GitHub.

## Details

- **Data.** Five frames of KITTI raw drive `2011_09_26_drive_0009_sync` (frames 0, 20, 40, 60, 80). The boxes are the **KITTI raw tracklet annotations** (ground-truth labels in the velodyne frame), converted by `scripts/prepare_kitti.py`; they are not detector outputs. One frame plus its boxes is committed under `data/kitti/sample/` (1.9 MB) so tests run without the dataset. KITTI is licensed CC BY-NC-SA 3.0 (Geiger et al., "Vision meets Robotics: The KITTI Dataset", IJRR 2013).
- **ROS 2 path.** `ros2_sim_robot.py` publishes `nav_msgs/Odometry`, `sensor_msgs/BatteryState` and JSON status on `/roc/<id>/…`, using ROS_DOMAIN_ID 76. `ros2_bridge.py` turns those topics into `Telemetry` on the gRPC stream and commands into `/roc/<id>/cmd`. In a smoke run (`results/ros2_smoke.txt`; stack started with `--fleet 50 --ros --monitoring`), `ros2 topic hz` measured odometry at 24.7 Hz average over a 12 s window, against the node's 30 Hz timer, with one 2.3 s gap. The bridge showed the robot connected, and an `arm` command through the API came back accepted. The trace includes a `roc-ros2-bridge: bridge.ros2_roundtrip` span. This lightweight robot is used **instead of PX4 SITL**, to keep load low next to other jobs; PX4 was not connected.
- **Video source.** The video is a **synthetic test pattern**: moving colour bars, with the capture time encoded as 40 black/white 16×16 blocks plus an inverted check row. It is not a camera or Gazebo feed. The browser decodes the blocks from each rendered frame (`requestVideoFrameCallback`), so the latency covers encode → RTP → jitter buffer → decode → render callback. Camera exposure and display scan-out are not included.
- **MTBI.** MTBI is cumulative airborne mission time divided by interventions. In the simulated fleet, interventions are **synthetic**: a Poisson process with a mean of 900 s of mission time, plus any operator e-stop of an airborne robot. The dashboard number is therefore a demonstration of the pipeline, not a reliability claim.
- **Diagnostics bundle.** `GET /api/robots/{id}/diagnostics` (operator only) returns a zip with `manifest.json`, `logs.txt` (last 500 lines), `events.jsonl` (commands and acks), `metrics.prom` (that robot's series), `telemetry.json`, `config.json` (secrets masked) and `version.json` (package version, git sha, bridge kind).
- **Security.** The built-in logins (`operator` / `operator-pass`, `viewer` / `viewer-pass`) and the JWT secret default (`dev-only-change-me`) are **development-only defaults** for running on localhost. Override them with `ROC_USERS` (`user:password:role,...`) and `ROC_JWT_SECRET` before exposing the API anywhere. Passwords are hashed in memory with PBKDF2. Access tokens expire after `ROC_JWT_TTL_S` (default 1 h), and an open telemetry WebSocket is closed with code 4401 when its token expires. Confirmation tokens are separate short-lived JWTs (`typ=confirm`, 15 s, single use), bound to the user and the exact command payload. Access tokens cannot be used as confirmation tokens, or the other way round.

## Limitations

- **Simulated robots only.** That means kinematic point-mass drones, no attitude dynamics and no hardware. PX4 SITL and Gazebo were not used. The ROS 2 path is a small rclpy sim node.
- **Docker Compose and kind were not run for the console with its simulated fleet** (`deploy/compose.yaml`, `deploy/k8s/roc.yaml`); the event services were run in both. At the time the build machine's Windows system drive was below the project's 25 GB free-space floor, so no container images were pulled or built. `deploy/compose.yaml` passes `docker compose config`; the web Dockerfile and `deploy/k8s/roc.yaml` are untested. There is no `kubectl get pods` output.
- **Monitoring ran as local processes.** Prometheus 2.45.3 and Alertmanager 0.26.0 are the Ubuntu 24.04 archive builds, extracted from their `.deb` files without installing. Grafana is the 11.6.0 OSS tarball. The Ubuntu Alertmanager build hard-codes `/usr/share/prometheus/...`, so `scripts/monitoring.sh` overlays the extracted files inside a private mount namespace (`sudo unshare -m`), and nothing on the host changes.
- **The Qt viewer was built against Qt 5.15.13 (the system copy), not Qt 6.** The CMake project selects Qt 6 when it is present, and the source is written for both (`QOpenGLWidget` and `QOpenGLExtraFunctions`; the Qt 6 build adds the `OpenGL` and `OpenGLWidgets` modules). However, the Qt 6 build was **not compiled or tested** here, because installing Qt 6 would have broken the disk budget. The CI workflow's `viewer-qt` job installs `qt6-base-dev`, but it has never run.
- **Loopback and netem only.** All latencies were measured on one host: over loopback, or with `tc netem` on a veth pair into a network namespace. There was no radio or WAN link.
- **Browser WebGL ran in software** (SwiftShader) in headless Chromium, so the 37.9 fps figure is a CPU-rendering number. It was measured with only the API and 2 demo robots running. The Qt GPU numbers come from offscreen rendering through WSLg's d3d12 translation layer.
- **Qt fps is an offscreen number.** It is a render loop into an FBO with `glFinish()` and no presentation or vsync, run for 600 frames. It is not an on-screen frame rate.
- **Synthetic video.** The WebRTC stream is a generated test pattern from aiortc, not a camera, Gazebo or robot feed.
- **MTBI comes from simulated interventions** (a Poisson process plus operator e-stops of simulated robots). It demonstrates the metric pipeline and says nothing about reliability.
- **The KITTI sample is small:** 5 frames from one drive, with ground-truth tracklet boxes.
- **Map tiles.** Tests and screenshots use the offline grid tile layer. OpenStreetMap tiles load only when the browser has network access, and the map falls back after 4 tile errors.
- **Shared machine.** All measurements were taken on one busy laptop while other jobs were running (a Buildroot cross-compile, an ML training job, Zephyr tests). They are not isolated benchmarks.
- **Tracing** goes to per-process JSONL files through a small custom exporter. An OTLP exporter is wired up through `ROC_OTLP_ENDPOINT`; it was run with Jaeger for the event services.

## Docs

- [Event services](docs/EVENT_SERVICES.md): architecture, guarantees, failure experiments, throughput, debugging write-up.
- [Design notes](docs/DESIGN_NOTES.md): pipeline, key equations, design choices and where each result comes from.

## License

The code in this repository is released under the [MIT License](LICENSE).

The KITTI sample under `data/kitti/sample/` is not covered by the MIT License. It is derived from the KITTI raw dataset and keeps its original licence, [CC BY-NC-SA 3.0](https://creativecommons.org/licenses/by-nc-sa/3.0/) (Geiger, Lenz, Stiller and Urtasun, "Vision meets Robotics: The KITTI Dataset", IJRR 2013).
