#!/usr/bin/env python3
"""eBPF-triggered runtime tuning for LatencyTest runs built with the control hook (fastdds/patches/0003).
Runs on the publisher host; --peer (or env PEER) is the ssh alias of the subscriber host
(Orin 5.15 kernels: --bt hb_trigger_515.bt).

The trigger script (--bt, default hb_trigger.bt) runs on both hosts (the peer through ssh, ebpf/ at the same path
there; bpftrace through sudo -n) and reports drops by reason.
The agent keeps one control line per host in the --ctl file (the LT_HB_CTL file of the LatencyTest processes, same
path on both hosts; HeartbeatControl.hpp format:
`hb=<ms> nrd=<us> [rcvbuf=<bytes>]`) and changes it by the reason of the first loss event:
  IP packet loss  (96, FRAG_TOO_FAR)   -> --on-ip actions (default hb,nrd)
  UDP packet loss (6, SOCKET_RCVBUFF)  -> --on-udp actions (default rcvbuf)
Actions:
  hb      heartbeat period HIGH -> LOW on both hosts (a loss on either host is repaired by the
          other host's writers)
  nrd     nackResponseDelay -> --nrd-low (us) on both hosts
  rcvbuf  SO_RCVBUF -> --rcvbuf (bytes) on the host that dropped (the receiver); user-data sockets
          only, or every UDP socket with --rcvbuf-scope all
The start line carries hb=HIGH only; nrd and rcvbuf appear once changed (or from the start with
--nrd-start / --rcvbuf-start), so until then the profile values stay.
By default the low values are kept; --quiet <s> returns hb (and nrd, if --nrd-start is given) to
the start values after that many seconds without events (rcvbuf is not shrunk). HeartbeatControl
picks a change up within 2 ms. On stop the files are reset to the start line for the next run.
--reasons lists the reasons that count as loss (default 96); other events are logged as IGN.
usage: hb_agent.py <log file> --ctl <file> [--low 100] [--high 3000] [--quiet <s>] [--reasons 96,6] [--max 1800]
                   [--on-ip hb,nrd] [--on-udp rcvbuf] [--nrd-low 100] [--nrd-start <us>]
                   [--rcvbuf 524288] [--rcvbuf-start <bytes>] [--rcvbuf-scope data|all]
                   --peer <host> [--bt hb_trigger.bt]
Log lines (local CLOCK_MONOTONIC ns; remote events carry the peer's clock too):
  EV <local_ns> <host> <host_ns> <reason>    first event of a burst (events < 1 ms apart are one burst)
  SET <local_ns> <period_ms> <cause>         every change of the heartbeat period (as before)
  CTL <local_ns> <host> <cause> <control line>   every line written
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
REASON_KIND = {'96': 'ip', '6': 'udp'}


def reader(name, proc, q):
    for line in proc.stdout:
        f = line.split()
        if f and f[0] in ('E', 'READY'):
            q.put((name, time.monotonic_ns(), f))


def actions(text):
    acts = set(a for a in text.split(',') if a)
    bad = acts - {'hb', 'nrd', 'rcvbuf'}
    if bad:
        raise argparse.ArgumentTypeError(f'unknown action(s): {",".join(sorted(bad))}')
    return acts


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('log')
    ap.add_argument('--low', type=int, default=100)
    ap.add_argument('--high', type=int, default=3000)
    ap.add_argument('--quiet', type=float, default=None)
    ap.add_argument('--reasons', default='96')
    ap.add_argument('--max', type=int, default=1800)
    ap.add_argument('--on-ip', type=actions, default={'hb', 'nrd'})
    ap.add_argument('--on-udp', type=actions, default={'rcvbuf'})
    ap.add_argument('--nrd-start', type=int, default=None)
    ap.add_argument('--nrd-low', type=int, default=100)
    ap.add_argument('--rcvbuf', type=int, default=524288)
    ap.add_argument('--rcvbuf-start', type=int, default=None)
    ap.add_argument('--rcvbuf-scope', choices=('data', 'all'), default='data')
    ap.add_argument('--peer', default=os.environ.get('PEER'), required='PEER' not in os.environ)
    ap.add_argument('--bt', default='hb_trigger.bt')
    ap.add_argument('--ctl', required=True)
    a = ap.parse_args()
    CTL = os.path.abspath(a.ctl)
    hosts = (socket.gethostname(), a.peer)
    allowed = set(a.reasons.split(','))
    on = {'ip': a.on_ip, 'udp': a.on_udp}
    log = open(a.log, 'a', buffering=1)
    q = queue.Queue()
    bt = ['sudo', '-n', '/usr/bin/bpftrace', '-B', 'line', f'{DIR}/{a.bt}', str(a.max)]
    local = subprocess.Popen(bt, stdout=subprocess.PIPE, text=True)
    remote = subprocess.Popen(['ssh', '-o', 'BatchMode=yes', a.peer, ' '.join(bt)],
                              stdout=subprocess.PIPE, text=True)
    # Persistent writer on the peer, so a change costs one line on an open ssh session.
    writer = subprocess.Popen(['ssh', '-o', 'BatchMode=yes', a.peer,
                               f'while read v; do echo "$v" > {CTL}.tmp && mv {CTL}.tmp {CTL}; done'],
                              stdin=subprocess.PIPE, text=True)
    for name, p in ((hosts[0], local), (hosts[1], remote)):
        threading.Thread(target=reader, args=(name, p, q), daemon=True).start()

    start = {'hb': a.high, 'nrd': a.nrd_start, 'rcvbuf': a.rcvbuf_start}
    state = {h: dict(start) for h in hosts}

    def line(s):
        out = [f'hb={s["hb"]}'] + [f'{k}={s[k]}' for k in ('nrd', 'rcvbuf') if s[k] is not None]
        if s['rcvbuf'] is not None and a.rcvbuf_scope == 'all':
            out.append('rcvscope=all')
        return ' '.join(out)

    def write(host, cause):
        text = line(state[host])
        if host == hosts[0]:
            with open(CTL + '.tmp', 'w') as f:
                f.write(text + '\n')
            os.replace(CTL + '.tmp', CTL)
        else:
            writer.stdin.write(text + '\n')
            writer.stdin.flush()
        log.write(f'CTL {time.monotonic_ns()} {host} {cause} {text}\n')

    def change(host, key, value, cause):
        """Sets key on host (or both hosts for hb/nrd) and rewrites the files that changed."""
        targets = hosts if key in ('hb', 'nrd') else (host,)
        changed = [h for h in targets if state[h][key] != value]
        for h in changed:
            state[h][key] = value
        if key == 'hb' and changed:
            log.write(f'SET {time.monotonic_ns()} {value} {cause}\n')
        return changed

    def apply(updates, cause):
        dirty = set()
        for host, key, value in updates:
            dirty.update(change(host, key, value, cause))
        for h in hosts:
            if h in dirty:
                write(h, cause)

    stop = threading.Event()
    signal.signal(signal.SIGTERM, lambda *_: stop.set())
    signal.signal(signal.SIGINT, lambda *_: stop.set())
    log.write(f'SET {time.monotonic_ns()} {a.high} start\n')
    for h in hosts:
        write(h, 'start')
    low = {'hb': a.low, 'nrd': a.nrd_low, 'rcvbuf': a.rcvbuf}
    last_event = {}
    last_any = 0
    while not stop.is_set():
        try:
            name, now, f = q.get(timeout=0.05)
        except queue.Empty:
            name = None
        if name and f[0] == 'READY':
            log.write(f'READY {time.monotonic_ns()} {name}\n')
        elif name and (f[2] not in allowed or f[2] not in REASON_KIND):
            log.write(f'IGN {now} {name} {f[1]} {f[2]}\n')
        elif name:
            host_ns = int(f[1])
            if host_ns - last_event.get(name, 0) > 1_000_000:
                log.write(f'EV {now} {name} {host_ns} {f[2]}\n')
            last_event[name] = host_ns
            last_any = now
            kind = REASON_KIND[f[2]]
            apply([(name, k, low[k]) for k in sorted(on[kind])], f'event:{name}:{kind}')
        if a.quiet is not None and time.monotonic_ns() - last_any > a.quiet * 1e9:
            apply([(hosts[0], 'hb', a.high)] + ([(hosts[0], 'nrd', a.nrd_start)] if a.nrd_start else []), 'quiet')
    for h in hosts:
        state[h] = dict(start)
        write(h, 'stop')
    log.write(f'SET {time.monotonic_ns()} {a.high} stop\n')
    # Stop signal for both trigger scripts: kill -0 3999988 (syscall tracepoint) and the exit of a process
    # named hbtrig_stop (kernels without syscall tracepoints, hb_trigger_515.bt).
    stop_cmd = 'kill -0 3999988 2>/dev/null; ln -sf /bin/true /tmp/hbtrig_stop && /tmp/hbtrig_stop'
    subprocess.run(['bash', '-c', stop_cmd])
    subprocess.run(['ssh', '-o', 'BatchMode=yes', a.peer, stop_cmd])
    writer.stdin.close()
    for p in (local, remote, writer):
        try:
            p.wait(timeout=10)
        except subprocess.TimeoutExpired:
            pass
    log.write(f'END {time.monotonic_ns()}\n')


if __name__ == '__main__':
    main()
