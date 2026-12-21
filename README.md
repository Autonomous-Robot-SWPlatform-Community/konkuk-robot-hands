# DDS runtime tuning in the Fast DDS LatencyTest

Changes the reliability parameters of a running Fast DDS 2.14.6 (ROS 2 Jazzy) LatencyTest without restarting it:
heartbeat period, nackResponseDelay and the socket receive buffer. An eBPF agent detects UDP and IP packet loss in
the kernel and applies the matching change while the benchmark runs.

The earlier Fast DDS / Micro-XRCE-DDS latency benchmark of this repository is kept in `xrce-benchmark/`.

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

## eBPF agent

`ebpf/hb_agent.py` runs on the publisher host. It starts a trigger script with bpftrace on both hosts (the subscriber
host through ssh) and rewrites the control file of each host on the first loss event:

- IP packet loss (FRAG_TOO_FAR): heartbeat 3 s -> 100 ms and nackResponseDelay -> 100 us on both hosts
- UDP packet loss (receive buffer full): receive buffer -> 512 KB on the host that dropped

```
PEER=<subscriber host> ebpf/hb_agent.py agent.log --ctl <control file> [--on-udp rcvbuf,hb] [--quiet <s>]
```

- `hb_trigger.bt`: Linux 6.x (kfree_skb drop reasons). `hb_trigger_515.bt`: Linux 5.15 on Jetson Orin
  (`--bt hb_trigger_515.bt`).
- `PEER` is an ssh alias with key-based login; `ebpf/` and the control file must be at the same paths on both hosts.
- `hb_agent.py -h` lists all options (start values, actions per loss cause, quiet-time revert).

### bpftrace without a password

The agent runs bpftrace through `sudo -n` on both hosts:

```
echo "$USER ALL=(root) NOPASSWD: /usr/bin/bpftrace" | sudo tee /etc/sudoers.d/90-bpftrace
sudo chmod 440 /etc/sudoers.d/90-bpftrace
```

## Build

```
fastdds/get_source.sh ~/fastdds-2.14.6
docker/build_ws.sh ~/fastdds-2.14.6 [workspace dir]     # each host (or once per architecture, then copy)
```
LatencyTest is at `<workspace>/build/fastrtps/test/performance/latency/LatencyTest`.

## License

`xrce-benchmark/` is licensed under the GNU General Public License v3.0 (`xrce-benchmark/LICENSE`).
Everything else in this repository is licensed under the Apache License 2.0 (`LICENSE`).
The patches in `fastdds/patches/` modify eProsima Fast DDS, which is licensed under the Apache License 2.0.
