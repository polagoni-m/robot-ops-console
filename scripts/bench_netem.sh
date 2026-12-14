#!/usr/bin/env bash
# Command latency under emulated network impairment (tc netem) using a network namespace.
#   roc-ns (10.76.0.2) <-- veth roc-veth1/roc-veth0 --> root ns (10.76.0.1)
# netem on BOTH veth ends: delay 50ms +-10ms (normal), loss 1%  => ~100 ms added RTT.
# Scenario A: operator link impaired  (HTTP client in roc-ns, API + robot on loopback)
# Scenario B: robot link impaired     (simulated robot's gRPC stream from roc-ns, client on loopback)
# Requires: API running (scripts/stack.sh up), sudo. Cleans up the namespace on exit.
set -euo pipefail
cd "$(dirname "$0")/.."
PY=$(command -v python)
CYCLES=${CYCLES:-200}
NETEM=${NETEM:-"delay 50ms 10ms distribution normal loss 1%"}
cleanup() {
  [ -n "${BOT_PID:-}" ] && sudo kill "$BOT_PID" 2>/dev/null || true
  sudo ip netns pids roc-ns 2>/dev/null | xargs -r sudo kill 2>/dev/null || true
  sudo ip link del roc-veth0 2>/dev/null || true
  sudo ip netns del roc-ns 2>/dev/null || true
}
trap cleanup EXIT
cleanup
sudo ip netns add roc-ns
sudo ip link add roc-veth0 type veth peer name roc-veth1
sudo ip link set roc-veth1 netns roc-ns
sudo ip addr add 10.76.0.1/24 dev roc-veth0
sudo ip link set roc-veth0 up
sudo ip netns exec roc-ns ip addr add 10.76.0.2/24 dev roc-veth1
sudo ip netns exec roc-ns ip link set roc-veth1 up
sudo ip netns exec roc-ns ip link set lo up
sudo tc qdisc add dev roc-veth0 root netem $NETEM
sudo ip netns exec roc-ns tc qdisc add dev roc-veth1 root netem $NETEM
mkdir -p results
{ echo "netem: $NETEM (each direction)"; tc qdisc show dev roc-veth0; sudo ip netns exec roc-ns tc qdisc show dev roc-veth1;
  sudo ip netns exec roc-ns ping -c 50 -i 0.05 -q 10.76.0.1 | tail -2; } | tee results/netem_link.txt

NSRUN="sudo ip netns exec roc-ns sudo -u $USER env PATH=$PATH VIRTUAL_ENV=${VIRTUAL_ENV:-} PYTHONPATH=${PYTHONPATH:-}"
echo "--- scenario A: operator link impaired"
$NSRUN "$PY" scripts/bench_cmd_latency.py --api http://10.76.0.1:17000 --robot demo-000 -n "$CYCLES" \
  --label "netem-operator-link" --out results/cmd_latency_netem_operator_link.json

echo "--- scenario B: robot link impaired"
$NSRUN "$PY" -m roc.bridges.sim_fleet --target 10.76.0.1:17051 -n 1 --prefix netem --no-autopilot \
  --control-port 0 --trace-file "" >.run/netem-bot.log 2>&1 &
BOT_PID=$!
for _ in $(seq 1 50); do
  curl -fs http://127.0.0.1:17000/healthz >/dev/null && \
  python - <<'PY' && break
import httpx,sys
c=httpx.Client(base_url="http://127.0.0.1:17000")
t=c.post("/api/auth/login",json={"username":"viewer","password":"viewer-pass"}).json()["access_token"]
r=[x for x in c.get("/api/robots",headers={"authorization":f"Bearer {t}"}).json() if x["robot_id"]=="netem-000"]
sys.exit(0 if r and r[0]["connected"] and r[0]["battery_pct"] is not None else 1)
PY
  sleep 0.3
done
"$PY" scripts/bench_cmd_latency.py --robot netem-000 -n "$CYCLES" --label "netem-robot-link" \
  --out results/cmd_latency_netem_robot_link.json
