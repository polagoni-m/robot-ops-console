#!/usr/bin/env bash
# Run Prometheus (17090), Alertmanager (17093) and Grafana (17300) as local processes.
#   scripts/monitoring.sh up|down
set -euo pipefail
cd "$(dirname "$0")/.."
T=${ROC_TOOLS:-$HOME/ws/.roc-tools}
RUN=$PWD/.run
mkdir -p "$RUN"
start() {
  local name=$1; shift
  if [ -f "$RUN/$name.pid" ] && kill -0 "$(cat "$RUN/$name.pid")" 2>/dev/null; then echo "$name already running"; return; fi
  setsid nice -n 10 "$@" >"$RUN/$name.log" 2>&1 &
  echo $! >"$RUN/$name.pid"; echo "started $name pid $!"
}
case ${1:-up} in
  up)
    "$T/prom/usr/bin/promtool" check config deploy/monitoring/prometheus.yml >/dev/null
    start roc-prometheus "$T/prom/usr/bin/prometheus" --config.file=deploy/monitoring/prometheus.yml \
      --storage.tsdb.path="$RUN/prom-data" --storage.tsdb.retention.time=2h \
      --web.listen-address=127.0.0.1:17090 --web.enable-lifecycle
    # The Ubuntu alertmanager build hard-codes /usr/share/prometheus/alertmanager/default.tmpl.
    # Instead of installing the package, overlay the extracted files onto /usr/share inside a
    # private mount namespace (nothing changes on the host), then drop back to this user.
    start roc-alertmanager sudo -n unshare -m --propagation private bash -c \
      "mount -t overlay overlay -o lowerdir=$T/prom/usr/share:/usr/share /usr/share && \
       exec setpriv --reuid=$(id -u) --regid=$(id -g) --init-groups $T/prom/usr/bin/prometheus-alertmanager \
       --config.file=deploy/monitoring/alertmanager.yml --storage.path=$RUN/am-data \
       --web.listen-address=127.0.0.1:17093 --cluster.listen-address="
    ROC_PROM_URL=http://127.0.0.1:17090 ROC_DASHBOARDS=$PWD/deploy/grafana/dashboards \
    GF_SERVER_HTTP_ADDR=127.0.0.1 GF_SERVER_HTTP_PORT=17300 GF_PATHS_DATA="$RUN/grafana-data" \
    GF_PATHS_LOGS="$RUN/grafana-logs" GF_PATHS_PLUGINS="$RUN/grafana-plugins" \
    GF_PATHS_PROVISIONING=$PWD/deploy/grafana/provisioning GF_AUTH_ANONYMOUS_ENABLED=true \
    GF_AUTH_ANONYMOUS_ORG_ROLE=Viewer GF_ANALYTICS_REPORTING_ENABLED=false GF_ANALYTICS_CHECK_FOR_UPDATES=false \
    GF_NEWS_NEWS_FEED_ENABLED=false GF_PLUGINS_PREINSTALL_DISABLED=true GF_SECURITY_ADMIN_PASSWORD=${GF_ADMIN_PASSWORD:-roc-admin} \
      start roc-grafana "$T/grafana/bin/grafana" server --homepath "$T/grafana"
    ;;
  down)
    for n in roc-grafana roc-alertmanager roc-prometheus; do
      f="$RUN/$n.pid"; [ -f "$f" ] || continue
      pid=$(cat "$f")
      pkill -TERM -P "$pid" 2>/dev/null || true
      kill -TERM -- "-$pid" 2>/dev/null || kill "$pid" 2>/dev/null || sudo -n kill "$pid" 2>/dev/null || true
      rm -f "$f"; echo "stopped $n"
    done
    ;;
esac
