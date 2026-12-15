#!/bin/bash
# Builds the perftest-jazzy:base image (ROS 2 Jazzy + build tools, Dockerfile) and a Fast DDS 2.14.6 workspace from the
# patched source (fastdds/get_source.sh) with LatencyTest. Works on x86_64 and arm64 (Jetson Orin); run it on every host
# or build once per architecture and copy the workspace (it has no host-specific paths).
# usage: build_ws.sh <patched Fast DDS source> [workspace dir, default ./ws_hbctl]
set -e
SRC=$(cd "${1:?Fast DDS source}" && pwd); W=${2:-$PWD/ws_hbctl}; HERE=$(cd "$(dirname "$0")" && pwd)
docker build -t perftest-jazzy:base -f "$HERE/Dockerfile" "$HERE"
[ -e "$W" ] && { echo "$W exists, abort"; exit 1; }
mkdir -p "$W"; W=$(cd "$W" && pwd)
docker run --rm --user "$(id -u):$(id -g)" -e HOME=/tmp -v "$W:/ws" -v "$SRC:/ws/src/fastrtps:ro" perftest-jazzy:base bash -c \
  "source /opt/ros/jazzy/setup.bash && cd /ws && colcon build --packages-select fastrtps \
   --cmake-args -DCMAKE_BUILD_TYPE=Release -DSECURITY=ON -DPERFORMANCE_TESTS=ON 2>&1 | tail -3"
B=$W/build/fastrtps/test/performance/latency/LatencyTest
grep -q LT_HB_CTL "$B" || { echo "LatencyTest without the control hook"; exit 1; }
echo "built $W"
