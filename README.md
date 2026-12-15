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

## Patches

| patch | |
|---|---|
| 0001 | LatencyTest: demands files with a single payload per line |
| 0002 | LatencyTest `--round_timeout <ms>`: wait for one round's echoes (default 100 ms) |
| 0003 | LatencyTest `--last_of_n`: a round completes when the echoes of all subscribers arrived |
| 0004 | raw CSV gets the completion time of each sample (steady clock ns) |
| 0005 | `LT_START_DELAY_MS`: wait after discovery before the first sample |
| 0006 | runtime control hook `LT_HB_CTL=<file>` (HeartbeatControl.hpp): heartbeat period |
| 0007, 0008 | the publisher data writer and the subscriber echo writer use the hook |
| 0009 | StatefulWriter: a pending heartbeat is re-armed when the period is shortened, so a shorter period applies at once |
| 0010 | hook: nackResponseDelay |
| 0011 | hook: socket receive buffer |
| 0012 | hook: receive buffer on the user-data sockets only (`rcvscope=all` for every socket) |

0006-0012 also apply without 0001-0005.

## Runtime control hook

With `LT_HB_CTL=<file>` set, the LatencyTest publisher and subscriber poll the file every 2 ms. It holds
whitespace-separated tokens:

```
hb=<ms>          heartbeat period of the data writer (DataWriter::set_qos)
nrd=<us>         nackResponseDelay of the data writer
rcvbuf=<bytes>   SO_RCVBUF on the user-data receive sockets of the process
rcvscope=all     apply rcvbuf to every UDP socket of the process instead
```

```
echo "hb=100 nrd=100" > /tmp/hbctl     # takes effect within 2 ms
```

A value is applied when it changes. The reader heartbeatResponseDelay cannot be changed at runtime.

### Output

Each change prints one line (steady clock ns, comparable with bpftrace's `nsecs` on the same host):

```
HBCTL <ns> <pub|sub> period_ms=<requested> ret=<return code> readback_ms=<value after set_qos>
HBCTL <ns> <pub|sub> nrd_us=<requested> ret=<return code> readback_us=<value after set_qos>
HBCTL <ns> <pub|sub> rcvbuf=<requested> scope=<data|all> sockets=<n> skipped=<n> failed=<n> readback=<min>-<max> ports=<list>
```

The receive buffer read-back is twice the request, capped at `net.core.rmem_max`.

