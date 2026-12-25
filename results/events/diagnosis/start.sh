#!/bin/bash
# Git Bash:  bash start_blocks.sh      runs or resumes both blocks; output in blocks.out
S=$(cd "$(dirname "$0")" && pwd); W=$(cygpath -w "$S"); L=hostlog_$(date +%s).csv
powershell -NoProfile -ExecutionPolicy Bypass -File "$W\\windows_log.ps1" -out "$W\\$L" & 
sleep 8; MSYS_NO_PATHCONV=1 wsl -d Ubuntu-24.04 -- bash "/mnt$S/diag.sh" "$S" >> "$S/blocks.out" 2>&1; echo "exit $?" >> "$S/blocks.out"
touch "$S/$L.stop"; wait; rm -f "$S/$L.stop"
