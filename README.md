# DDS runtime tuning in the Fast DDS LatencyTest

Changes the reliability parameters of a running Fast DDS 2.14.6 (ROS 2 Jazzy) LatencyTest without restarting it:
heartbeat period, nackResponseDelay and the socket receive buffer. An eBPF agent detects UDP and IP packet loss in
the kernel and applies the matching change while the benchmark runs.

## Layout

```
fastdds/patches/   patch series on Fast DDS v2.14.6, applied in order
fastdds/get_source.sh  clone v2.14.6 and apply the patches
docker/            build image and workspace build (x86_64 and arm64)
ebpf/              runtime tuning agent and eBPF loss triggers
```

