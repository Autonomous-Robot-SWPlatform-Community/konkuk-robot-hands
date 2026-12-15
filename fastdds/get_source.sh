#!/bin/bash
# Clones Fast DDS v2.14.6 (the version in ROS 2 Jazzy) into $1 (default ~/fastdds-2.14.6).
# docker/build_ws.sh mounts this tree read-only as the fastrtps package source.
set -e
DST=${1:-$HOME/fastdds-2.14.6}
[ -e "$DST" ] && { echo "$DST exists, abort"; exit 1; }
git clone -q --depth 1 -b v2.14.6 https://github.com/eProsima/Fast-DDS.git "$DST"
