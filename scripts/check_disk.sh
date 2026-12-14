#!/usr/bin/env bash
# Prints free space on the Windows system drive and the size of the WSL disk image.
# Used as a guard before heavy install steps.
set -euo pipefail
c_free_mb=$(df -B1M --output=avail /mnt/c | tail -1 | tr -d ' ')
vhdx_mb=0
for f in /mnt/c/Users/*/AppData/Local/wsl/*/ext4.vhdx; do
  [ -f "$f" ] && vhdx_mb=$(( $(stat -c %s "$f") / 1048576 ))
done
echo "$(date -Is) c_free_mib=${c_free_mb} vhdx_mib=${vhdx_mb}"
