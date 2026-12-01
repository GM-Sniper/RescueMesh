#!/usr/bin/env python3
"""Step B: how long writes hang when the Raft master leader's PC dies, split into its parts.

Runs inside the Docker network (the `tools` service of failover.override.yml), with the Docker
socket mounted, so the failure is triggered by THIS process and every timestamp (failure, probes,
leader polls) comes from one clock. Python standard library only.

  run   one failure in the middle of a write load, measured:
          --mode pc-kill      SIGKILL the whole PC (master, volume, filer, gateway at once)
          --mode pc-cut       unplug the PC from the network (nothing on it notices; no FIN/RST)
          --mode master-kill  SIGKILL only the PC's master (volume, filer, gateway stay up)
          --mode data-kill    SIGKILL the PC's volume, filer and gateway (its master stays up)
          --target leader | follower   which PC: the current Raft leader's, or another one
  soak  no failure: count leader changes ("false failovers") while the cluster runs under load,
        optionally while one PC is briefly frozen (`docker pause`, like a CPU stall) for
        increasing lengths.

Recorded streams (all relative to the same clock):
  writes  create-if-absent PUT of a fresh key (the commit path) through every gateway, every --write-every s
  reads   GET of 5 objects per gateway, written at the start, every --read-every s
  assigns POST /dir/assign on every master (a follower forwards it to the leader), every 0.2 s:
          "can the master layer hand out file ids", without the filer and gateway
  leaders GET /cluster/status on every master, every 0.2 s
  load    plain PUTs at --load-rate per second overall (the "mid-write" load), 64 workers
"""
import argparse
import concurrent.futures as cf
import http.client
import json
import random
import socket
import sys
import threading
import time
import urllib.parse
import uuid

PROJECT = "rescuemesh-seaweed"
NETWORK = PROJECT + "_lab"
PCS = ["pc1", "pc2", "pc3"]


def container(pc):
    return "%s-%s-1" % (PROJECT, pc)


# ---------------------------------------------------------------- HTTP

def http_call(url, method="GET", body=None, headers=None, timeout=5.0):
    """(status, body bytes, error string). status -1 = timeout, -2 = other connection error."""
    u = urllib.parse.urlsplit(url)
    conn = http.client.HTTPConnection(u.hostname, u.port, timeout=timeout)
    try:
        path = u.path + ("?" + u.query if u.query else "")
        conn.request(method, path or "/", body=body, headers=headers or {})
        r = conn.getresponse()
        return r.status, r.read(), ""
    except socket.timeout:
        return -1, b"", "timeout"
    except Exception as e:  # connection refused, reset, unreachable, ...
        return -2, b"", "%s: %s" % (type(e).__name__, e)
    finally:
        conn.close()


# ---------------------------------------------------------------- Docker Engine API (unix socket)

class _Unix(http.client.HTTPConnection):
    def __init__(self, timeout):
        super().__init__("localhost", timeout=timeout)

    def connect(self):
        self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        self.sock.settimeout(self.timeout)
        self.sock.connect("/var/run/docker.sock")


def docker(method, path, body=None, timeout=30):
    c = _Unix(timeout)
    try:
        data = json.dumps(body).encode() if body is not None else None
        c.request(method, path, body=data, headers={"Content-Type": "application/json"} if data else {})
        r = c.getresponse()
        out = r.read()
        if r.status >= 300:
            raise RuntimeError("docker %s %s: %s %s" % (method, path, r.status, out[:300]))
        return out
    finally:
        c.close()


def docker_exec(name, cmd):
    """Run cmd in the container and wait for it to finish."""
    ex = json.loads(docker("POST", "/containers/%s/exec" % name,
                           {"Cmd": cmd, "AttachStdout": True, "AttachStderr": True}))
    return docker("POST", "/exec/%s/start" % ex["Id"], {"Detach": False, "Tty": False})


def fail(mode, pc):
    """Trigger the failure. Returns (t_before, t_after) of the action."""
    name = container(pc)
    t0 = time.time()
    if mode == "pc-kill":
        docker("POST", "/containers/%s/kill?signal=KILL" % name)
    elif mode == "pc-cut":
        docker("POST", "/networks/%s/disconnect" % NETWORK, {"Container": name, "Force": True})
    elif mode == "master-kill":
        # The hold file stops pc.sh's supervisor from restarting the process.
        docker_exec(name, ["sh", "-c", "touch /data/hold-master; pkill -9 -f '^/usr/bin/weed master'"])
    elif mode == "data-kill":
        docker_exec(name, ["sh", "-c", "for n in volume filer s3; do touch /data/hold-$n; done; "
                                       "pkill -9 -f '^/usr/bin/weed (volume|filer|s3) '"])
    else:
        raise ValueError(mode)
    return t0, time.time()


# ---------------------------------------------------------------- recorders

class Recorder:
    def __init__(self, gateways, masters, a):
        self.gws, self.masters, self.a = gateways, masters, a
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.writes, self.reads, self.assigns, self.leaders, self.load = [], [], [], [], []
        self.run_id = uuid.uuid4().hex[:8]
        self.threads = []
        self.read_objs = {}

    def _rec(self, lst, row):
        with self.lock:
            lst.append(row)

    def setup(self):
        st, data, err = http_call("%s/%s" % (self.gws[0], self.a.bucket), "PUT", timeout=10)
        if st not in (200, 409):
            sys.exit("create bucket: %s %s %s" % (st, data[:200], err))
        for gw in self.gws:
            keys = []
            for i in range(5):
                key = "fo-read/%s/%s-%d" % (self.run_id, host(gw), i)
                st, _, err = http_call("%s/%s/%s" % (gw, self.a.bucket, key), "PUT", key.encode(), timeout=10)
                if st != 200:
                    sys.exit("read object %s: %s %s" % (key, st, err))
                keys.append(key)
            self.read_objs[gw] = keys

    def _every(self, period, fn, *args):
        def loop():
            nxt = time.time() + random.random() * period
            while not self.stop.is_set():
                time.sleep(max(0.0, nxt - time.time()))
                nxt += period
                threading.Thread(target=fn, args=args, daemon=True).start()
        t = threading.Thread(target=loop, daemon=True)
        t.start()
        self.threads.append(t)

    def _write(self, gw):
        key = "fo-w/%s/%s" % (self.run_id, uuid.uuid4().hex[:12])
        t0 = time.time()
        st, data, err = http_call("%s/%s/%s" % (gw, self.a.bucket, key), "PUT", b"w",
                                  {"If-None-Match": "*"}, self.a.timeout)
        self._rec(self.writes, [gw, round(t0, 3), round(time.time(), 3), st, err[:80] or data[:80].decode("latin1")])

    def _read(self, gw):
        t0 = time.time()
        bad = 0
        for key in self.read_objs[gw]:
            st, data, _ = http_call("%s/%s/%s" % (gw, self.a.bucket, key), timeout=self.a.timeout)
            bad += not (st == 200 and data == key.encode())
        self._rec(self.reads, [gw, round(t0, 3), round(time.time(), 3), 200 if bad == 0 else -bad, ""])

    def _assign(self, m):
        t0 = time.time()
        st, data, err = http_call("%s/dir/assign" % m, "POST", timeout=self.a.timeout)
        ok = st == 200 and b'"fid"' in data
        self._rec(self.assigns, [m, round(t0, 3), round(time.time(), 3), 200 if ok else (st if st != 200 else -3),
                                 err[:80] or data[:80].decode("latin1")])

    def _leader(self, m):
        t0 = time.time()
        st, data, err = http_call("%s/cluster/status" % m, timeout=0.8)
        leader, is_leader = None, None
        if st == 200:
            try:
                j = json.loads(data)
                leader, is_leader = j.get("Leader"), j.get("IsLeader")
            except ValueError:
                pass
        self._rec(self.leaders, [m, round(t0, 3), st, leader, is_leader])

    def start(self):
        for gw in self.gws:
            self._every(self.a.write_every, self._write, gw)
            self._every(self.a.read_every, self._read, gw)
        for m in self.masters:
            self._every(0.2, self._assign, m)
            self._every(0.2, self._leader, m)
        if self.a.load_rate > 0:
            t = threading.Thread(target=self._load_loop, daemon=True)
            t.start()
            self.threads.append(t)

    def _load_loop(self):
        n = [0]

        def put():
            n[0] += 1
            gw = self.gws[n[0] % len(self.gws)]
            key = "fo-load/%s/%08d" % (self.run_id, n[0])
            t0 = time.time()
            st, _, err = http_call("%s/%s/%s" % (gw, self.a.bucket, key), "PUT", b"x" * 256, timeout=self.a.timeout)
            self._rec(self.load, [gw, round(t0, 3), round(time.time(), 3), st, err[:40]])

        with cf.ThreadPoolExecutor(max_workers=64) as ex:
            nxt = time.time()
            while not self.stop.is_set():
                time.sleep(max(0.0, nxt - time.time()))
                nxt += 1.0 / self.a.load_rate
                if ex._work_queue.qsize() < 2000:  # don't build an unbounded backlog while blocked
                    ex.submit(put)
            ex.shutdown(wait=False, cancel_futures=True)

    def current_leader(self):
        """The leader most masters reported in the last second, or None."""
        now = time.time()
        with self.lock:
            recent = [r[3] for r in self.leaders if r[1] > now - 1.0 and r[3]]
        if not recent:
            return None
        best = max(set(recent), key=recent.count)
        return best if recent.count(best) * 2 > len(recent) else None

    def healthy_for(self, seconds):
        """True if, over the last `seconds`, every write, read and assign that finished succeeded quickly."""
        now = time.time()
        with self.lock:
            rows = [r for lst in (self.writes, self.reads, self.assigns) for r in lst if r[1] > now - seconds]
        return len(rows) > 10 and all(r[3] == 200 and r[2] - r[1] < 1.0 for r in rows if r[2] < now)

    def dump(self):
        with self.lock:
            return {"writes": list(self.writes), "reads": list(self.reads), "assigns": list(self.assigns),
                    "leaders": list(self.leaders), "load": list(self.load)}


def host(url):
    return urllib.parse.urlsplit(url).hostname


def wait_healthy(rec, seconds, limit):
    t_end = time.time() + limit
    while time.time() < t_end:
        if rec.healthy_for(seconds) and rec.current_leader():
            return True
        time.sleep(0.5)
    return False


# ---------------------------------------------------------------- analysis

def recovery(rows, t_ev, live, fast=1.0):
    """For the ops of the `live` endpoints started at or after t_ev: the time (from t_ev) from which
    every op succeeded within `fast` s, the slowest one, and how many failed or were slow."""
    after = sorted((r for r in rows if r[0] in live and r[1] >= t_ev), key=lambda r: r[1])
    done = [r for r in after if r[3] != 0]
    bad = [r for r in done if not (r[3] == 200 and r[2] - r[1] < fast)]
    out = {"ops": len(done), "bad": len(bad),
           "slowest_s": round(max((r[2] - r[1] for r in done), default=0), 2),
           "statuses": {}}
    for r in done:
        out["statuses"][str(r[3])] = out["statuses"].get(str(r[3]), 0) + 1
    if not bad:
        out["recovered_s"] = 0.0
        return out
    last_bad = bad[-1][1]
    nxt = next((r for r in done if r[1] > last_bad), None)
    out["recovered_s"] = round(nxt[1] - t_ev, 2) if nxt else None
    # first success that finished after the failure, for ops issued right after it (what a client sees)
    first_ok = min((r[2] for r in done if r[3] == 200), default=None)
    out["first_ok_end_s"] = round(first_ok - t_ev, 2) if first_ok else None
    return out


def leader_timeline(leaders, t_ev, survivors):
    """Seconds from t_ev until a surviving master said it is the leader, and until all survivors agreed."""
    after = sorted((r for r in leaders if r[1] >= t_ev), key=lambda r: r[1])
    t_self = next((r[1] for r in after if r[0] in survivors and r[4] and (r[3] or "").split(":")[0] == host(r[0])), None)
    agreed = None
    last = {}
    for r in after:
        if r[0] in survivors:
            last[r[0]] = r[3] if r[2] == 200 else None
            vals = [last.get(s) for s in survivors]
            if all(vals) and len(set(vals)) == 1 and agreed is None and t_self is not None and r[1] >= t_self:
                agreed = r[1]
    return (round(t_self - t_ev, 2) if t_self else None), (round(agreed - t_ev, 2) if agreed else None)


def leader_changes(leaders):
    """Changes of the majority-reported leader over time (polls grouped per 0.2 s round)."""
    rows = sorted(leaders, key=lambda r: r[1])
    changes, cur, buckets = [], None, {}
    for r in rows:
        buckets.setdefault(int(r[1] * 5), []).append(r[3])
    for b in sorted(buckets):
        vals = [v for v in buckets[b] if v]
        if not vals:
            continue
        top = max(set(vals), key=vals.count)
        if vals.count(top) * 2 <= len(vals):
            continue
        if cur is not None and top != cur:
            changes.append([round(b / 5.0, 1), cur, top])
        cur = top
    return changes


# ---------------------------------------------------------------- commands

def endpoints(a):
    gws = ["http://%s:8333" % p for p in PCS]
    masters = ["http://%s:9333" % p for p in PCS]
    return gws, masters


def cmd_run(a):
    gws, masters = endpoints(a)
    rec = Recorder(gws, masters, a)
    rec.setup()
    rec.start()
    if not wait_healthy(rec, 5, 90):
        print("WARNING: cluster not healthy for 5 s before the failure", flush=True)
    time.sleep(max(0.0, a.pre - 5))
    leader = rec.current_leader()
    lpc = leader.split(":")[0]
    others = [p for p in PCS if p != lpc]
    pc = lpc if a.target == "leader" else others[0]
    print("leader %s; %s on %s" % (leader, a.mode, pc), flush=True)
    t0, t1 = fail(a.mode, pc)
    time.sleep(a.post)
    rec.stop.set()
    time.sleep(min(a.timeout, 5) + 0.5)
    raw = rec.dump()

    pc_dead = a.mode in ("pc-kill", "pc-cut")
    live_gws = [g for g in gws if not ((pc_dead or a.mode == "data-kill") and host(g) == pc)]
    live_masters = [m for m in masters if not ((pc_dead or a.mode == "master-kill") and host(m) == pc)]
    elect_s, agreed_s = leader_timeline(raw["leaders"], t0, live_masters)
    res = {
        "mode": a.mode, "target": a.target, "pc": pc, "old_leader": leader, "master_flags": a.flags,
        "fail_at": round(t0, 3), "fail_call_s": round(t1 - t0, 3),
        "live_gateways": live_gws, "live_masters": live_masters,
        "leader_changes": [[round(c[0] - t0, 1), c[1], c[2]] for c in leader_changes(raw["leaders"])
                           if c[0] >= t0 - 1],
        "new_leader_self_s": elect_s, "new_leader_agreed_s": agreed_s,
        "assign": recovery(raw["assigns"], t0, live_masters),
        "write": recovery(raw["writes"], t0, live_gws),
        "read": recovery(raw["reads"], t0, live_gws),
        "load": recovery(raw["load"], t0, live_gws),
        "writes_started_first_2s": sorted([[round(r[1] - t0, 2), round(r[2] - r[1], 2), r[3]]
                                           for r in raw["writes"] if r[0] in live_gws and t0 <= r[1] < t0 + 2]),
    }
    print(json.dumps(res, indent=1), flush=True)
    save(a.out, {"result": res, "raw": raw})


def cmd_soak(a):
    """No real failure. Count leader changes under load; optionally freeze one PC (docker pause)
    for increasing lengths, --gap s apart, and note after which freezes the leader changed."""
    gws, masters = endpoints(a)
    rec = Recorder(gws, masters, a)
    rec.setup()
    rec.start()
    wait_healthy(rec, 5, 90)
    t_start = time.time()
    freezes = []
    if a.pause_ladder:
        for p in [float(x) for x in a.pause_ladder.split(",")]:
            leader = rec.current_leader() or "pc1:9333"
            lpc = leader.split(":")[0]
            pc = lpc if a.pause_target == "leader" else [x for x in PCS if x != lpc][0]
            t0 = time.time()
            docker("POST", "/containers/%s/pause" % container(pc))
            time.sleep(p)
            docker("POST", "/containers/%s/unpause" % container(pc))
            t1 = time.time()
            time.sleep(a.gap)
            freezes.append({"pc": pc, "was_leader": pc == lpc, "freeze_s": p, "at": round(t0, 3),
                            "actual_s": round(t1 - t0, 2), "leader_before": leader})
            print("froze %s for %.1f s (actual %.2f): leader now %s" % (pc, p, t1 - t0, rec.current_leader()),
                  flush=True)
    rest = a.duration - (time.time() - t_start)
    if rest > 0:
        time.sleep(rest)
    rec.stop.set()
    time.sleep(min(a.timeout, 5) + 0.5)
    raw = rec.dump()
    changes = leader_changes(raw["leaders"])
    changes = [c for c in changes if c[0] >= t_start]
    for f in freezes:
        f["leader_changed"] = any(f["at"] <= c[0] <= f["at"] + f["actual_s"] + a.gap for c in changes)
        # only this freeze's window, so a later freeze's stall is not counted here
        win = [r for r in raw["writes"] if r[1] < f["at"] + f["actual_s"] + a.gap]
        f["write"] = recovery(win, f["at"], gws)
    def window_bad(rows):
        done = [r for r in rows if r[1] >= t_start and r[3] != 0]
        return {"ops": len(done), "bad": sum(1 for r in done if not (r[3] == 200 and r[2] - r[1] < 1.0))}
    res = {"master_flags": a.flags, "seconds": round(time.time() - t_start, 1), "pause_target": a.pause_target,
           "leader_changes": [[round(c[0] - t_start, 1), c[1], c[2]] for c in changes],
           "freezes": freezes, "writes": window_bad(raw["writes"]), "assigns": window_bad(raw["assigns"])}
    print(json.dumps(res, indent=1), flush=True)
    save(a.out, {"result": res, "raw": raw})


def save(path, obj):
    if path:
        with open(path, "w") as f:
            json.dump(obj, f, separators=(",", ":"))


def main():
    ap = argparse.ArgumentParser()
    sub = ap.add_subparsers(dest="cmd", required=True)
    r = sub.add_parser("run")
    r.add_argument("--mode", required=True, choices=["pc-kill", "pc-cut", "master-kill", "data-kill"])
    r.add_argument("--target", default="leader", choices=["leader", "follower"])
    r.add_argument("--pre", type=float, default=12)
    r.add_argument("--post", type=float, default=60)
    s = sub.add_parser("soak")
    s.add_argument("--duration", type=float, default=300)
    s.add_argument("--pause-ladder", default="")
    s.add_argument("--pause-target", default="leader", choices=["leader", "follower"])
    s.add_argument("--gap", type=float, default=25)
    for p in (r, s):
        p.add_argument("--bucket", default="p4failover")
        p.add_argument("--timeout", type=float, default=40.0)
        p.add_argument("--write-every", type=float, default=0.2)
        p.add_argument("--read-every", type=float, default=0.5)
        p.add_argument("--load-rate", type=float, default=200)
        p.add_argument("--flags", default="", help="the master flags under test, recorded with the result")
        p.add_argument("--out")
    a = ap.parse_args()
    {"run": cmd_run, "soak": cmd_soak}[a.cmd](a)


if __name__ == "__main__":
    main()
