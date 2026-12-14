#!/usr/bin/env bash
# Build the Qt/OpenGL viewer, run its GoogleTest suite and the headless render benchmark.
#   scripts/qt_viewer.sh            -> build dir viewer-qt/build, results/qt_viewer_*.json
# Benchmarks two GL paths available in WSL2: WSLg (Mesa d3d12 -> host GPU) and Mesa llvmpipe (CPU).
set -euo pipefail
cd "$(dirname "$0")/.."
B=${BUILD_DIR:-viewer-qt/build}
cmake -S viewer-qt -B "$B" -DCMAKE_BUILD_TYPE=Release ${CMAKE_ARGS:-} >/dev/null
nice -n 10 cmake --build "$B" -j"${JOBS:-4}"
mkdir -p results docs/img
(cd "$B" && ctest --output-on-failure) | tee results/qt_viewer_gtest.txt
F=data/kitti/frames/drive0009_0000.bin; X=data/kitti/boxes/drive0009_0000.json
[ -f "$F" ] || { F=data/kitti/sample/drive0009_0000.bin; X=data/kitti/sample/drive0009_0000.json; }
N=${FRAMES:-600}
bench() {  # name, extra env...
  local name=$1; shift
  echo "--- $name"
  env "$@" QT_QPA_PLATFORM=${QPA:-xcb} "$B/roc_pc_viewer" --frame "$F" --boxes "$X" --bench "$N" \
    --out "results/qt_viewer_bench_${name}.json" ${PNG:+--png "$PNG"} | grep -E '"(fps_mean|frame_ms_p50|gl_renderer)"'
}
# Mesa d3d12 (WSLg): GL on the host GPU through Direct3D 12. Default adapter, then the NVIDIA dGPU.
PNG=docs/img/qt_viewer.png bench d3d12_default GALLIUM_DRIVER=d3d12
bench d3d12_nvidia GALLIUM_DRIVER=d3d12 MESA_D3D12_DEFAULT_ADAPTER_NAME=NVIDIA
# Mesa llvmpipe: CPU rasterizer
bench llvmpipe LIBGL_ALWAYS_SOFTWARE=1 GALLIUM_DRIVER=llvmpipe
