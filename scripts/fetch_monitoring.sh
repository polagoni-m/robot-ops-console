#!/usr/bin/env bash
# Fetch Prometheus, Alertmanager (Ubuntu archive .debs, extracted without installing) and
# Grafana OSS (release tarball) into $ROC_TOOLS (default ~/ws/.roc-tools). No root, no Docker.
set -euo pipefail
T=${ROC_TOOLS:-$HOME/ws/.roc-tools}
mkdir -p "$T/prom" "$T/debs"
if [ ! -x "$T/prom/usr/bin/prometheus" ]; then
  (cd "$T/debs" && apt-get download prometheus prometheus-alertmanager)
  for d in "$T"/debs/*.deb; do dpkg -x "$d" "$T/prom"; done
  rm -rf "$T/debs"
fi
GV=${GRAFANA_VERSION:-11.6.0}
if [ ! -x "$T/grafana/bin/grafana" ]; then
  curl -fsSL "https://dl.grafana.com/oss/release/grafana-${GV}.linux-amd64.tar.gz" | tar xz -C "$T"
  mv "$T/grafana-v${GV}" "$T/grafana"
fi
"$T/prom/usr/bin/prometheus" --version | head -1
"$T/grafana/bin/grafana" --version
