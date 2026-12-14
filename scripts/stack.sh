#!/usr/bin/env bash
# Local process stack (no Docker): API + simulated robots (+ optional ROS 2 robot, monitoring).
#   scripts/stack.sh up [--fleet N] [--ros] [--monitoring]
#   scripts/stack.sh down
#   scripts/stack.sh status
set -euo pipefail
cd "$(dirname "$0")/.."
RUN=.run
mkdir -p "$RUN" traces
PY=${PY:-python}
NICE="nice -n 10"

start() {  # name cmd...
  local name=$1; shift
  if [ -f "$RUN/$name.pid" ] && kill -0 "$(cat "$RUN/$name.pid")" 2>/dev/null; then
    echo "$name already running"; return
  fi
  setsid $NICE "$@" >"$RUN/$name.log" 2>&1 &
  echo $! >"$RUN/$name.pid"
  echo "started $name pid $!"
}

wait_http() {  # url
  for _ in $(seq 1 100); do curl -fs -o /dev/null "$1" && return 0; sleep 0.2; done
  echo "timeout waiting for $1" >&2; return 1
}

cmd=${1:-status}; shift || true
FLEET=20; ROS=0; MON=0
while [ $# -gt 0 ]; do
  case $1 in
    --fleet) FLEET=$2; shift 2;;
    --ros) ROS=1; shift;;
    --monitoring) MON=1; shift;;
    *) echo "unknown arg $1"; exit 2;;
  esac
done

case $cmd in
  up)
    start roc-api $PY -m roc.app
    wait_http http://127.0.0.1:17000/healthz
    start roc-demo-bot $PY -m roc.bridges.sim_fleet -n 2 --prefix demo --no-autopilot --control-port 17082 \
      --trace-file traces/sim-bridge.jsonl
    if [ "$FLEET" -gt 0 ]; then
      start roc-sim-fleet $PY -m roc.bridges.sim_fleet -n "$FLEET" --prefix sim --control-port 17081 \
        --trace-file traces/sim-fleet.jsonl
    fi
    if [ "$ROS" = 1 ]; then
      start roc-ros-robot bash -c "source /opt/ros/jazzy/setup.bash && export ROS_DOMAIN_ID=76 && exec $PY -m roc.bridges.ros2_sim_robot --robot-id ros-001"
      start roc-ros-bridge bash -c "source /opt/ros/jazzy/setup.bash && export ROS_DOMAIN_ID=76 && exec $PY -m roc.bridges.ros2_bridge --robot-id ros-001"
    fi
    if [ "$MON" = 1 ]; then scripts/monitoring.sh up; fi
    ;;
  down)
    [ -x scripts/monitoring.sh ] && scripts/monitoring.sh down || true
    for f in "$RUN"/roc-*.pid; do
      [ -f "$f" ] || continue
      pid=$(cat "$f"); kill -TERM -- "-$pid" 2>/dev/null || kill "$pid" 2>/dev/null || true
      rm -f "$f"; echo "stopped $(basename "$f" .pid)"
    done
    ;;
  status)
    for f in "$RUN"/roc-*.pid; do
      [ -f "$f" ] || continue
      pid=$(cat "$f"); if kill -0 "$pid" 2>/dev/null; then s=up; else s=dead; fi
      echo "$(basename "$f" .pid) $pid $s"
    done
    ;;
esac
