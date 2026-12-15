#!/usr/bin/env python3
"""eBPF-triggered runtime heartbeat control for LatencyTest runs built with the control hook (fastdds/patches).
Runs on the publisher host; --peer (or env PEER) is the ssh alias of the subscriber host.

hb_trigger.bt runs on both hosts (the peer through ssh, the agent directory at the same path there; bpftrace
through sudo -n). The agent starts at HIGH and writes LOW to results/hbctl/period next to the agent (the
LT_HB_CTL file of the LatencyTest processes) on both hosts at the first loss event. By default it stays at LOW;
--quiet <s> returns to HIGH after that many seconds without events. LatencyTest's
HeartbeatControl picks the file up within 2 ms. On stop the file is reset to HIGH for the next run.
--reasons lists the kfree_skb drop reasons that count as loss (default 96, FRAG_TOO_FAR); other
events are logged as IGN and ignored.
usage: hb_agent.py <log file> --peer <host> [--low 100] [--high 3000] [--quiet <s>] [--reasons 96,6] [--max 1800]
Log lines (local CLOCK_MONOTONIC ns; remote events carry the peer's clock too):
  EV <local_ns> <host> <host_ns> <reason>    first event of a burst (events < 1 ms apart are one burst)
  SET <local_ns> <period_ms> <cause>
Stop with SIGTERM or SIGINT.
"""
import argparse
import os
import queue
import signal
import socket
import subprocess
import threading
import time

DIR = os.path.dirname(os.path.abspath(__file__))
CTL = DIR + '/results/hbctl/period'
BT = ['sudo', '-n', '/usr/bin/bpftrace', '-B', 'line', DIR + '/hb_trigger.bt']


def reader(name, proc, q):
    for line in proc.stdout:
        f = line.split()
        if f and f[0] in ('E', 'READY'):
            q.put((name, time.monotonic_ns(), f))


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('log')
    ap.add_argument('--low', type=int, default=100)
    ap.add_argument('--high', type=int, default=3000)
    ap.add_argument('--quiet', type=float, default=None)
    ap.add_argument('--reasons', default='96')
    ap.add_argument('--max', type=int, default=1800)
    ap.add_argument('--peer', default=os.environ.get('PEER'), required='PEER' not in os.environ)
    a = ap.parse_args()
    hosts = (socket.gethostname(), a.peer)
    allowed = set(a.reasons.split(','))
    log = open(a.log, 'a', buffering=1)
    q = queue.Queue()
    bt = BT + [str(a.max)]
    local = subprocess.Popen(bt, stdout=subprocess.PIPE, text=True)
    remote = subprocess.Popen(['ssh', '-o', 'BatchMode=yes', a.peer, ' '.join(bt)],
                              stdout=subprocess.PIPE, text=True)
    # Persistent writer on the peer, so a change costs one line on an open ssh session.
    writer = subprocess.Popen(['ssh', '-o', 'BatchMode=yes', a.peer,
                               f'while read v; do echo $v > {CTL}; done'],
                              stdin=subprocess.PIPE, text=True)
    for name, p in ((hosts[0], local), (hosts[1], remote)):
        threading.Thread(target=reader, args=(name, p, q), daemon=True).start()

    def setp(ms, cause):
        with open(CTL + '.tmp', 'w') as f:
            f.write(f'{ms}\n')
        os.replace(CTL + '.tmp', CTL)
        writer.stdin.write(f'{ms}\n')
        writer.stdin.flush()
        log.write(f'SET {time.monotonic_ns()} {ms} {cause}\n')

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    current = None
    setp(a.high, 'start')
    current = a.high
    last_event = {}
    last_any = 0
    ready = set()
    while not stop.is_set():
        try:
            name, now, f = q.get(timeout=0.05)
        except queue.Empty:
            name = None
        if name and f[0] == 'READY':
            ready.add(name)
            log.write(f'READY {time.monotonic_ns()} {name}\n')
        elif name and f[2] not in allowed:
            log.write(f'IGN {now} {name} {f[1]} {f[2]}\n')
        elif name:
            host_ns = int(f[1])
            if host_ns - last_event.get(name, 0) > 1_000_000:
                log.write(f'EV {now} {name} {host_ns} {f[2]}\n')
            last_event[name] = host_ns
            last_any = now
            if current != a.low:
                setp(a.low, f'event:{name}')
                current = a.low
        if a.quiet is not None and current == a.low and time.monotonic_ns() - last_any > a.quiet * 1e9:
            setp(a.high, 'quiet')
            current = a.high
    setp(a.high, 'stop')
    subprocess.run(['kill', '-0', '3999988'], stderr=subprocess.DEVNULL)
    subprocess.run(['ssh', '-o', 'BatchMode=yes', a.peer, 'kill -0 3999988 2>/dev/null'])
    writer.stdin.close()
    for p in (local, remote, writer):
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            pass
    log.write(f'END {time.monotonic_ns()}\n')


if __name__ == '__main__':
    main()
