"""Phase 2 part of the demo panel (demo/server.py): live Phase 2 data, the named peers driven from
the browser, the experiment runner (a queue of runs with repeats, faults at set times, the clock
check before and after, then the logs gathered from all 6 PCs into one run folder) and the
collection of any run by its run ID.

Like the rest of the panel it only runs the programs the team built (target/release/peer,
simulator, loadgen, clockcheck, inject, scripts/lab-seaweedfs.sh) over SSH. Standard library only.

server.py calls bind() with its helpers (fill, run_remote, ssh_base, ...) before anything runs, and
its Actions class inherits Phase2Actions.
"""
import base64
import copy
import io
import json
import os
import re
import shlex
import subprocess
import tarfile
import threading
import time
import traceback
from collections import Counter, deque

import results

# Set by bind(): the panel's helpers.
fill = run_remote = ssh_base = remote_path = now_ms = None
REPO = ""
NODE_IDS = (1, 2, 3)
CLIENT_NAMES = ("A", "B", "C")


def bind(**kw):
    globals().update(kw)


P2_DEFAULTS = {
    # Which client PC runs each named peer of the live demo (config/clients/<name>.toml).
    "peers": {"hospital": "A", "clinic": "B", "fire-station": "C", "shelter": "A"},
    "demo_run_id": "p2-demo",
    # The simulator on the client PCs (per PC). First client ID per PC: A 11000, B 12000, C 13000.
    "sim": {"clients": 100, "secs": 900, "seed": 1, "owner_share": 0.3, "need_every_ms": 10000,
            "offline_every_ms": 0, "kill_share": 0.2, "disseminate": True, "base_port": 61000, "extra": ""},
    "results_local": "",   # where collected runs go on this PC (default: <repo>/results)
    "clock_samples": 30,
    "settle_secs": 20,     # pause between two runs of a queue
}

# The test matrix (see the plan): each preset is one scenario; the queue repeats it r1..rN.
PRESETS = [
    {"id": "baseline", "title": "Baseline", "goal": "300 clients, no faults: latency, discovery, P2P, CPU/memory/network",
     "sim": {}, "fault": None},
    {"id": "node-stop", "title": "Cloud node stopped", "goal": "Mute node 1 for 20 s mid-run (the spec's max): Phase 2 keeps working, the directories agree again",
     "sim": {}, "fault": {"kind": "mute", "node": 1, "at_frac": 0.4, "secs": 20}},
    {"id": "node-crash", "title": "Node PC power cut", "goal": "Kill node 2's PC (node + storage) mid-run, power it on 60 s later: rebuild from storage and a peer",
     "sim": {}, "fault": {"kind": "power_cut", "node": 2, "at_frac": 0.35, "secs": 60}},
    {"id": "storage-stop", "title": "Storage stopped", "goal": "Stop SeaweedFS on all 3 node PCs for 60 s: registrations and queries go on from the nodes' own copies",
     "sim": {}, "fault": {"kind": "storage_stop", "at_frac": 0.35, "secs": 60}},
    {"id": "offline", "title": "Client churn", "goal": "Clients go offline every ~60 s (20% killed): reconciliation delay, conflicts by type",
     "sim": {"offline_every_ms": 60000}, "fault": None},
    {"id": "scale-100", "title": "Scale 100", "goal": "100 clients in all (throughput as clients grow)", "sim": {"clients_total": 100}, "fault": None},
    {"id": "scale-200", "title": "Scale 200", "goal": "200 clients in all", "sim": {"clients_total": 200}, "fault": None},
    {"id": "scale-300", "title": "Scale 300", "goal": "300 clients in all", "sim": {"clients_total": 300}, "fault": None},
    {"id": "hops-2", "title": "Hop limit 2", "goal": "Duplicate rate and overhead at hop limit 2 (needs the simulator's --hop-limit flag, P6)",
     "sim": {"extra": "--hop-limit 2"}, "fault": None},
    {"id": "hops-3", "title": "Hop limit 3", "goal": "The default", "sim": {"extra": "--hop-limit 3"}, "fault": None},
    {"id": "hops-4", "title": "Hop limit 4", "goal": "Duplicate rate and overhead at hop limit 4", "sim": {"extra": "--hop-limit 4"}, "fault": None},
    {"id": "phase1", "title": "Phase 1 on the final build", "goal": "The Phase 1 workload (loadgen) on the final build: elections, latency, load share",
     "loadgen": True, "fault": None},
    {"id": "phase1-fail", "title": "Phase 1 with a failure", "goal": "Phase 1 workload, the busiest node muted 20 s at 40%",
     "loadgen": True, "fault": {"kind": "mute", "node": 0, "at_frac": 0.4, "secs": 20}},
]

SCRIPTS2 = {
    "version": r'''
echo "commit $(git rev-parse --short HEAD 2>/dev/null || echo none) dirty=$(git status --porcelain --untracked-files=no 2>/dev/null | wc -l)"
for b in @@bins@@; do
  if [ -x target/release/$b ]; then echo "bin $b $(date -r target/release/$b +%Y-%m-%dT%H:%M 2>/dev/null)"; else echo "bin $b MISSING"; fi
done
echo "clock $(date +%s%3N)"
''',
    "sim_start": r'''
[ -f @@cfg@@ ] || { echo "ERROR: @@cfg@@ is missing: press 'Push config' first"; exit 4; }
[ -x target/release/simulator ] || { echo "ERROR: target/release/simulator is missing: cargo build --release"; exit 4; }
P=$(pgrep -f "target/release/simulator " | head -1)
if [ -n "$P" ]; then echo "ERROR: a simulator is already running here (pid $P): stop it first"; exit 5; fi
mkdir -p results/@@rid@@/logs
# Each simulated client keeps a connection to every peer it has called, and up to 200 share this
# process: at 600 clients that passes 65536 open files (EMFILE). Take the PC's full hard limit.
ulimit -n "$(ulimit -Hn)" 2>/dev/null || ulimit -n 65536 2>/dev/null || true
nohup ./target/release/simulator --config @@cfg@@ --clients @@clients@@ --first-id @@first@@ --host @@ip@@ --base-port @@port@@ --secs @@secs@@ --seed @@seed@@ --owner-share @@owner@@ --need-every-ms @@need@@ --offline-every-ms @@offline@@ --kill-share @@kill@@ --disseminate @@dis@@ --pc @@pc@@ --run-id @@rid@@ --out results @@extra@@ </dev/null >results/@@rid@@/simulator.out 2>&1 &
sleep 2
if kill -0 $! 2>/dev/null; then echo "simulator started (pid $!): @@clients@@ clients, @@secs@@ s, run @@rid@@"; else echo "ERROR: the simulator stopped right away:"; tail -n 20 results/@@rid@@/simulator.out; exit 1; fi
''',
    "sim_stop": r'''
P=$(pgrep -f "target/release/simulator ")
if [ -z "$P" ]; then echo "no simulator running"; exit 0; fi
kill -INT $P 2>/dev/null
for i in $(seq 40); do sleep 0.5; pgrep -f "target/release/simulator " >/dev/null || { echo "simulator stopped after $((i/2)) s"; exit 0; }; done
kill -9 $P 2>/dev/null; echo "simulator killed (did not stop in 20 s)"
''',
    "sim_wait": r'''
for i in $(seq @@secs@@); do pgrep -f "target/release/simulator " >/dev/null || { echo "simulator finished"; tail -n 3 results/@@rid@@/simulator.out 2>/dev/null; exit 0; }; sleep 1; done
echo "still running after @@secs@@ s"; exit 1
''',
    "loadgen_run": r'''
[ -x target/release/loadgen ] || { echo "ERROR: target/release/loadgen is missing"; exit 4; }
P=$(pgrep -f "target/release/loadgen " | head -1)
if [ -n "$P" ]; then echo "ERROR: loadgen is already running here (pid $P)"; exit 5; fi
mkdir -p results/@@rid@@
nohup ./target/release/loadgen --config @@cfg@@ --run-id @@rid@@ --out results/@@rid@@ --seed @@seed@@ --requests @@req@@ --rate @@rate@@ --clients @@clients@@ --resolve-after-ms 1000 </dev/null >results/@@rid@@/loadgen-@@pc@@.out 2>&1 &
sleep 1
if kill -0 $! 2>/dev/null; then echo "loadgen started (pid $!), run @@rid@@"; else tail -n 20 results/@@rid@@/loadgen-@@pc@@.out; exit 1; fi
''',
    "loadgen_wait": r'''
for i in $(seq @@secs@@); do pgrep -f "target/release/loadgen " >/dev/null || { echo "loadgen finished"; exit 0; }; sleep 1; done
P=$(pgrep -f "target/release/loadgen "); kill $P 2>/dev/null; sleep 5; echo "loadgen stopped at the time limit"
''',
    "clockcheck": r'''
mkdir -p results/@@rid@@
if [ ! -x target/release/clockcheck ]; then echo "clockcheck not built (needs PR #89): skipped"; exit 0; fi
./target/release/clockcheck --config @@cfg@@ --samples @@n@@ --tag @@tag@@ --out results/@@rid@@/clock-offsets.csv 2>&1 | sed 's/\x1b\[[0-9;]*m//g'
''',
    "collect_client": r'''
if [ -d results/@@rid@@ ]; then tar czf - -C results @@rid@@ 2>/dev/null; fi
exit 0
''',
    # Node logs hold many runs: keep only the rows inside the run's time window.
    "collect_node": r'''
@@py@@ - <<'PYEOF'
import csv, io, os, sys, tarfile, time
t0, t1 = @@t0@@, @@t1@@
buf = io.BytesIO()
with tarfile.open(fileobj=buf, mode="w:gz") as tar:
    for f in sorted(os.listdir("logs")) if os.path.isdir("logs") else []:
        if not f.endswith(".csv") or ".old-" in f:
            continue
        out = io.StringIO()
        with open(os.path.join("logs", f), newline="", errors="replace") as fh:
            r = csv.reader(fh)
            try:
                head = next(r)
            except StopIteration:
                continue
            col = head.index("wall_ts_us") if "wall_ts_us" in head else None
            w = csv.writer(out)
            w.writerow(head)
            n = 0
            for row in r:
                if col is None or col >= len(row):
                    continue
                try:
                    t = int(row[col])
                except ValueError:
                    continue
                if t0 <= t <= t1:
                    w.writerow(row)
                    n += 1
        data = out.getvalue().encode()
        ti = tarfile.TarInfo("logs/" + f)
        ti.size = len(data)
        ti.mtime = int(time.time())
        tar.addfile(ti, io.BytesIO(data))
sys.stdout.buffer.write(buf.getvalue())
PYEOF
''',
    "weed_stop_all": r'''
@@env@@ bash ./scripts/lab-seaweedfs.sh stop 2>&1 | tail -n 4
pkill -f 'rescuemesh-weed-supervisor' 2>/dev/null; pkill -x weed 2>/dev/null
echo "SeaweedFS stopped on $(hostname)"
exit 0
''',
    "peer_kill": r'''
P=$(pgrep -f "target/release/peer --me @@me@@")
if [ -z "$P" ]; then echo "not running"; exit 0; fi
kill -9 $P && echo "peer killed (kill -9: no Deregister, its listener is gone)"
''',
}


def p2_settings(s):
    return s.setdefault("p2", copy.deepcopy(P2_DEFAULTS))


def results_root(s):
    r = (p2_settings(s).get("results_local") or "").strip()
    return os.path.abspath(os.path.expanduser(r)) if r else os.path.join(REPO, "results")


def client_files():
    """The named demo clients from config/clients/*.toml: id, role, zone, port, offers."""
    out = {}
    d = os.path.join(REPO, "config", "clients")
    for f in sorted(os.listdir(d)) if os.path.isdir(d) else []:
        if not f.endswith(".toml"):
            continue
        with open(os.path.join(d, f), encoding="utf-8") as fh:
            t = fh.read()
        g = lambda pat, dflt=None: (re.search(pat, t, re.M).group(1) if re.search(pat, t, re.M) else dflt)  # noqa: E731
        name = f[:-5]
        zone = re.search(r"zone\s*=\s*\{\s*x\s*=\s*(\d+)\s*,\s*y\s*=\s*(\d+)", t)
        offers = re.findall(r'resource_type\s*=\s*"([^"]+)"', t)
        out[name] = {"name": name, "id": int(g(r"^client_id\s*=\s*(\d+)", 0)), "role": g(r'^role\s*=\s*"([^"]+)"', name),
                     "zone": [int(zone.group(1)), int(zone.group(2))] if zone else [0, 0],
                     "port": int(g(r'^listen_addr\s*=\s*"[^"]*:(\d+)"', 60000)), "offers": offers}
    return out


# ======================================================================== live state

class P2State:
    """Phase 2 live picture: per-second counts from the client PCs, the nodes' digests and the
    named peers' state and events."""

    def __init__(self):
        self.lock = threading.RLock()
        self.reset()
        self.peers = {}        # name -> PeerSession
        self.events = deque(maxlen=400)
        self.exp = None        # the experiment queue's progress
        self.story = {"step": None, "status": "idle", "run_id": None, "steps": {}}   # the Phase 2 story (story.py)

    def reset(self):
        with getattr(self, "lock", threading.RLock()):
            self.sec = {}
            self.tot = Counter()
            self.needs = Counter()
            self.off = Counter()
            self.cf = Counter()
            self.cloud = Counter()
            self.dir_calls = Counter()
            self.recon = deque(maxlen=40)
            self.runs = {}
            self.zones = {}        # simulated client -> (x, y), from clients-<pc>.csv
            self.waves = {}        # message_id -> {"rows": [...], "first": ms}: messages named clients started
            self.pushes = {}       # message_id -> {"name", "zone", "t"}: from the named client's PUSHED line

    def bucket(self, s):
        b = self.sec.get(s)
        if b is None:
            b = self.sec[s] = {"ans": 0, "silent": 0, "new": 0, "dup": 0, "orig": 0, "granted": 0, "other": 0,
                               "cloud": 0, "lat": [], "qlat": [], "acq": []}
            for k in [k for k in self.sec if k < s - 900]:
                del self.sec[k]
        return b

    def ingest_client(self, key, msg):
        c = msg.get("p2")
        if not c:
            return
        with self.lock:
            s = int(now_ms() // 1000)
            b = self.bucket(s)
            self.runs[key] = c.get("run")
            for k in ("ans", "silent", "new", "dup", "orig"):
                b[k] += c.get(k, 0)
                self.tot[k] += c.get(k, 0)
            for k in ("lat", "qlat", "acq"):
                b[k].extend((c.get(k) or [])[:300])
            for oc, n in (c.get("needs") or {}).items():
                self.needs[oc] += n
                b["granted" if oc == "granted" else "other"] += n
            for k, n in (c.get("cloud") or {}).items():
                self.cloud[k] += n
                b["cloud"] += n
            for k, n in (c.get("off") or {}).items():
                self.off[k] += n
            for k, n in (c.get("cf") or {}).items():
                self.cf[k] += n
            for e in c.get("ev") or []:
                self.recon.append({"t": now_ms(), "text": e})
                self.event("conflict", e)
            if self.story.get("run_id") and c.get("run") != self.story["run_id"]:
                return   # the story's zones and gossip come from its own run only (not an older folder)
            for cid, x, y in c.get("zones") or []:
                self.zones[cid] = (x, y)
            for key, rows in (("rows", c.get("dr")), ("fwd", c.get("fr"))):
                for r in rows or []:
                    w = self.waves.get(r[2])
                    if w is None:
                        w = self.waves[r[2]] = {"rows": [], "fwd": [], "first": now_ms()}
                        for k in sorted(self.waves, key=lambda k: self.waves[k]["first"])[:-12]:
                            del self.waves[k]
                    w[key].append(r)

    def wave_view(self, mid):
        """One message's spread for the story view: every copy (who from, hops left, new or
        duplicate, when) and every client of its zone, so coverage = reached / members."""
        w = self.waves.get(mid)
        push = self.pushes.get(mid) or {}
        if not w and not push:
            return None
        rows = sorted((w or {}).get("rows", []), key=lambda r: (r[8], r[1] == 0))
        zone = tuple(push.get("zone") or ())
        origin = next((r[3] for r in rows), None)
        named = {str(p.info["id"]): n for n, p in self.peers.items()}
        members = [cid for cid, z in self.zones.items() if z == zone]
        members += [p.info["id"] for p in self.peers.values() if tuple(p.zone) == zone and p.state in ("online", "offline")]
        fwd = sorted((w or {}).get("fwd", []), key=lambda r: r[4])
        return {"id": mid, "zone": list(zone), "origin": origin, "rows": rows, "fwd": fwd, "members": sorted(set(members)),
                "names": named, "from": push.get("name"), "t": push.get("t")}

    def ingest_node(self, st, msg):
        d = msg.get("dir")
        if not d:
            return
        with self.lock:
            if d.get("digest"):
                st["digest"] = dict(d["digest"], seen=now_ms())
            for k, n in (d.get("calls") or {}).items():
                self.dir_calls[k] += n

    def event(self, kind, text, frm=None, to=None):
        self.events.append({"t": now_ms(), "kind": kind, "text": text, "from": frm, "to": to})

    def snapshot(self, machines, edge):
        with self.lock:
            span = 180
            secs = list(range(edge - span + 1, edge + 1))
            ser = {"t": [x * 1000 for x in secs]}
            for k in ("ans", "silent", "granted", "other", "new", "dup", "cloud"):
                ser[k] = [(self.sec.get(x) or {}).get(k, 0) for x in secs]

            def window(k, n):
                v = []
                for x in secs[-n:]:
                    v.extend((self.sec.get(x) or {}).get(k, []))
                v.sort()
                return v
            q, lat, acq = window("qlat", 30), window("lat", 30), window("acq", 60)
            pc = lambda v, p: v[min(len(v) - 1, int(p * len(v)))] if v else None  # noqa: E731
            dig = {}
            for st in machines.values():
                if st["role"] == "node" and st.get("digest"):
                    d = st["digest"]
                    dig[int(st["id"])] = {"digest": d["digest"], "entries": d["entries"], "ready": d["ready"],
                                          "age": round((now_ms() - d["seen"]) / 1000.0, 1)}
            fresh = [v for v in dig.values() if v["age"] < 15]
            agree = len(fresh) == 3 and all(v["ready"] for v in fresh) and len({v["digest"] for v in fresh}) == 1
            n5 = lambda k: sum(ser[k][-5:]) / 5.0  # noqa: E731
            dis_all = self.tot["new"] + self.tot["dup"]
            needs = sum(self.needs.values())
            kpi = {
                "entries": {i: dig.get(i, {}).get("entries") for i in NODE_IDS}, "agree": agree, "digests": dig,
                "peer_ps": round(n5("ans") + n5("silent"), 1), "silent_pct": round(100.0 * self.tot["silent"] / max(1, self.tot["ans"] + self.tot["silent"]), 2),
                "peer_p50": pc(lat, 0.5), "peer_p99": pc(lat, 0.99), "query_p50": pc(q, 0.5), "query_p99": pc(q, 0.99),
                "needs": needs, "granted_pct": round(100.0 * self.needs["granted"] / needs, 1) if needs else None,
                "needs_ps": round(n5("granted") + n5("other"), 1), "acq_p50": pc(acq, 0.5),
                "dup_pct": round(100.0 * self.tot["dup"] / dis_all, 2) if dis_all else None, "messages": self.tot["orig"],
                "reconnects": self.off.get("reconnected", 0), "in_recon": self.off.get("IN_RECONCILIATION", 0),
                "kept": self.off.get("kept", 0), "dropped": self.off.get("dropped", 0), "notes": self.off.get("note_delivered", 0),
                "faults": self.cf.get("DISCONNECT", 0) + self.cf.get("KILL", 0), "cloud": dict(self.cloud),
                "registers": sum(n for k, n in self.dir_calls.items() if k.lower().startswith("register")),
            }
            peers = {n: p.view() for n, p in self.peers.items()}
            st = copy.deepcopy(self.story)
            zc = Counter("%d,%d" % z for z in self.zones.values())
            st["zone_counts"] = dict(zc)
            st["sim_clients"] = len(self.zones)
            st["wave"] = self.wave_view(st.get("message")) if st.get("message") else None
            # Where the crowd's owners are, for leases a named client holds from one of them.
            ids = {int(h["owner"]) for p in self.peers.values() for h in p.held.values() if str(h.get("owner", "")).isdigit()}
            ids |= {r["owner"] for r in ((st.get("pipeline_out") or {}).get("responders") or []) if r.get("owner")}
            ids |= {r["rec_owner"] for r in ((st.get("pipeline_out") or {}).get("responders") or []) if r.get("rec_owner")}
            ids |= {int(h["owner"]) for h in ((st.get("claim") or {}).get("held") or {}).values() if h and str(h.get("owner", "")).isdigit()}
            st["owner_zones"] = {i: list(self.zones[i]) for i in ids if i in self.zones}
            return {"series": ser, "kpi": kpi, "peers": peers, "clients": client_files_cached(), "story": st,
                    "events": list(self.events)[-150:], "recon": list(self.recon)[-20:], "runs": dict(self.runs),
                    "exp": copy.deepcopy(self.exp), "presets": PRESETS}


_CF = {"t": 0, "v": {}}


def client_files_cached():
    if time.time() - _CF["t"] > 30:
        try:
            _CF["v"] = client_files()
        except OSError:
            pass
        _CF["t"] = time.time()
    return _CF["v"]


# ======================================================================== named peers

class PeerSession:
    """One named client (`peer --me config/clients/<name>.toml`) running on a client PC, its stdin
    and stdout carried by one SSH connection: the browser's buttons become its commands, its
    output lines become the live state and the arrows on the zone map."""

    def __init__(self, p2, name, info, m, s, run_id, cfg):
        self.p2, self.name, self.info, self.m = p2, name, info, m
        self.lines = deque(maxlen=300)
        self.state = "starting"
        self.epoch = None
        self.zone = list(info["zone"])
        self.held = {}   # lease -> {owner, resource, v, ms, at}
        self.lent = {}   # lease -> {to, resource, ms, at}
        self.started = now_ms()
        self.run_id = run_id
        self.quiet = deque()   # resource types of queries the story sends for labels only (no event)
        ip = (m.get("ip") or "").strip()
        me = "results/%s/%s.toml" % (run_id, name)
        self.me = me
        script = fill(r'''
set -u
cd @@repo@@ || { echo "ERROR: repo folder not found"; exit 3; }
[ -x target/release/peer ] || { echo "ERROR: target/release/peer is missing: cargo build --release"; exit 4; }
mkdir -p results/@@rid@@/logs
sed -E 's/^listen_addr = .*/listen_addr = "@@ip@@:@@port@@"/' config/clients/@@name@@.toml > @@me@@
pkill -9 -f "target/release/peer --me @@me@@" 2>/dev/null
exec ./target/release/peer --me @@me@@ --cluster @@cfg@@ --log-dir results/@@rid@@/logs --run-id @@rid@@ 2>&1
''', repo=remote_path(s["paths"]["repo"]), rid=run_id, ip=ip, port=info["port"], name=name, me=me, cfg=cfg)
        b64 = base64.b64encode(script.encode()).decode()
        cmd = ssh_base(m, s) + ["echo %s | base64 -d > /tmp/rm-peer-%s.sh && exec bash /tmp/rm-peer-%s.sh" % (b64, name, name)]
        flags = getattr(subprocess, "CREATE_NO_WINDOW", 0)
        self.proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                                     creationflags=flags)
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for raw in self.proc.stdout:
            line = re.sub(r"\x1b\[[0-9;]*m", "", raw.decode("utf-8", "replace")).rstrip()
            if not line:
                continue
            with self.p2.lock:
                self.lines.append([now_ms(), line])
                try:
                    self.parse(line)
                except Exception:  # noqa: BLE001 - a line we cannot read is still shown
                    traceback.print_exc()
        with self.p2.lock:
            if self.state not in ("killed", "quit"):
                self.state = "stopped"
            self.p2.event("info", "%s's program ended" % self.name, self.name)

    def send(self, cmd):
        if self.proc.poll() is not None:
            raise RuntimeError("%s is not running" % self.name)
        with self.p2.lock:
            self.lines.append([now_ms(), "> " + cmd])
        self.proc.stdin.write((cmd.strip() + "\n").encode())
        self.proc.stdin.flush()

    def stop(self):
        try:
            self.proc.stdin.close()   # end of input = `quit`: Deregister, then exit
        except OSError:
            pass

    def kv(self, line):
        return dict(re.findall(r"(\w+)=(\S+)", line))

    def who(self, cid):
        for n, info in client_files_cached().items():
            if str(info["id"]) == str(cid):
                return n
        return str(cid)

    def parse(self, line):
        P, E = self.p2, self.p2.event
        kv = self.kv(line)
        w = line.split()
        head = w[0] if w else ""
        if head == "READY":
            self.state, self.epoch = "online", kv.get("epoch")
            E("ready", "%s registered (epoch %s, answered by %s, %s notes)" % (self.name, self.epoch, kv.get("answered_by"), kv.get("notes")), self.name, "cloud")
        elif head == "GRANTED":
            o = self.who(kv.get("owner"))
            self.held[kv["lease"]] = {"owner": o, "resource": kv.get("resource"), "v": w[2] if len(w) > 2 else "", "ms": kv.get("ms"), "at": now_ms()}
            E("grant", "%s got resource %s from %s (lease %s %s, %s ms; tried %s)" % (self.name, kv.get("resource"), o, kv["lease"][:8], w[2] if len(w) > 2 else "", kv.get("ms"), kv.get("tried")), o, self.name)
        elif head in ("NONE", "OFFLINE") and "tried=" in line:
            E("warn", "%s found no resource: %s" % (self.name, line), self.name, None)
        elif head == "RELEASED":
            key = next((k for k in self.held if k.startswith(kv.get("lease", "~"))), None)
            h = self.held.pop(key, None) if key else None
            E("release", "%s: %s" % (self.name, line), self.name, h and h["owner"])
        elif head == "RENEWED":
            for k, h in self.held.items():
                if k.startswith(kv.get("lease", "~")):
                    h["v"], h["ms"], h["at"] = w[2] if len(w) > 2 else h["v"], kv.get("ms"), now_ms()
                    # the owner prints nothing when it renews: restart its side of the lease too
                    for o in list(P.peers.values()):
                        if k in o.lent:
                            o.lent[k].update(at=now_ms(), ms=kv.get("ms") or o.lent[k].get("ms"), v=h["v"])
                    E("renew", "%s renewed lease %s (%s)" % (self.name, k[:8], h["v"]), self.name, h["owner"])
        elif head == "USED":
            if "offline=logged" in line:
                E("offline", "%s used lease %s while offline: logged, speculative until checked" % (self.name, kv.get("lease", "")[:8]), self.name)
            else:
                E("info", "%s: %s" % (self.name, line), self.name)
        elif head == "REVOKED":
            l = self.lent.pop(kv.get("lease"), None)
            to = self.who(kv.get("holder"))
            E("note", "%s took lease %s back from %s (%s): told by push, and a note left in the cloud" % (
                self.name, kv.get("lease", "")[:8], to, w[3] if len(w) > 3 else ""), self.name, to)
        elif head == "INFO" and "assignment update quorum" in line:
            m = re.search(r"lease=(\S+) (v\d+) acknowledgements=(\d+)/(\d+)", line)
            if m:
                q = P.story.setdefault("quorum", {})
                q[m.group(1)] = {"v": m.group(2), "acks": int(m.group(3)), "of": int(m.group(4)), "t": now_ms()}
                if len(q) > 60:
                    for k in sorted(q, key=lambda k: q[k]["t"])[:20]:
                        q.pop(k)
        elif head == "REFUSED":
            E("warn", "%s: %s" % (self.name, line), self.name)
        elif head == "DISCONNECTED":
            self.state = "offline"
            E("offline", "%s is cut off from the cloud and its peers" % self.name, self.name)
        elif head == "RECONNECTING":
            E("info", "%s reconnecting" % self.name, self.name)
        elif head == "MOVED":
            z = re.search(r"zone=\((\d+),(\d+)\)", line)
            if z:
                self.zone = [int(z.group(1)), int(z.group(2))]
            E("move", "%s: %s" % (self.name, line), self.name, "cloud")
        elif head == "FOUND":
            hits = [{"id": int(i), "zone": [int(x), int(y)], "epoch": int(e), "name": self.who(i)}
                    for i, x, y, e in re.findall(r"(\d+)@\((\d+),(\d+)\)e(\d+)", line)]
            if self.quiet and self.quiet[0] == "*all":
                # "query" with no type: everyone online, with their zones
                self.quiet.popleft()
                P.story["online"] = {"by": self.name, "answered_by": (re.search(r"node(\d+)", line) or [None, None])[1],
                                     "hits": hits, "t": now_ms()}
                E("query", "%s asked the directory who is online: %d clients (node %s)" % (
                    self.name, len(hits), P.story["online"]["answered_by"]), self.name, "cloud")
                return
            if self.quiet:
                kind = self.quiet.popleft()
                tm = P.story.setdefault("owner_types", {})
                for h in hits:
                    tm[h["id"]] = kind
                return
            E("query", "%s queried the directory: %s" % (self.name, line[6:]), self.name, "cloud")
            P.story["found"] = {"by": self.name, "answered_by": (re.search(r"node(\d+)", line) or [None, None])[1],
                                "hits": hits, "t": now_ms()}
        elif head == "PUSHED":
            z = re.search(r"zone=\((\d+),(\d+)\)", line)
            mid = kv.get("message")
            if mid:
                P.pushes[mid] = {"name": self.name, "zone": [int(z.group(1)), int(z.group(2))] if z else list(self.zone), "t": now_ms()}
                P.story["message"] = mid
            E("summary", "%s sent an incident report to its zone (message %s)" % (self.name, (mid or "?")[:8]), self.name, None)
        elif head == "DEREGISTERED":
            self.state = "quit"
            E("info", "%s left the directory (Deregister)" % self.name, self.name, "cloud")
        elif head == "INCIDENT":
            # The spec's workflow in one line: the cloud's plan, then each recommended resource and
            # what its owner answered, then the zone summary (PUSHED ...).
            resp = []
            for ro, rr, got, go, gr, lease, fb in re.findall(r"(\d+)/(\d+)->(cloud|none|(\d+)/(\d+):lease=([0-9a-f-]+))(:fallback)?", line):
                resp.append({"rec_owner": int(ro), "rec_res": int(rr), "kind": "lease" if go else got,
                             "owner": int(go) if go else None, "res": int(gr) if gr else None, "lease": lease or None,
                             "fallback": bool(fb), "owner_name": self.who(go) if go else None, "rec_name": self.who(ro)})
            z = re.search(r"zone=\((\d+),(\d+)\)", line)
            mid = kv.get("message")
            to = re.search(r"to=\[([^\]]*)\]", line)
            P.story["pipeline_out"] = {"by": self.name, "incident": kv.get("id"), "via": kv.get("via"),
                                       "plan_ms": float(kv.get("plan_ms") or 0), "queued_ms": int(kv.get("queued_ms") or 0),
                                       "responders": resp, "message": mid,
                                       "pushed_to": len([x for x in (to.group(1).split(",") if to else []) if x.strip()]),
                                       "t": now_ms()}
            if mid:
                P.pushes[mid] = {"name": self.name, "zone": [int(z.group(1)), int(z.group(2))] if z else list(self.zone), "t": now_ms()}
                P.story["message"] = mid
            E("summary", "%s reported an incident: the cloud planned it in %s ms; %d resource(s) recommended" % (
                self.name, kv.get("plan_ms"), len(resp)), self.name, "cloud")
        elif head == "RESOLVED":
            P.story["resolved"] = {"by": self.name, "incident": kv.get("incident"), "released": kv.get("released"), "t": now_ms()}
            E("release", "%s resolved incident %s: %s lease(s) released, the cloud closed it" % (self.name, kv.get("incident"), kv.get("released")), self.name, "cloud")
        elif head == "SENT" or head.startswith("INCIDENT"):
            E("summary", "%s: %s" % (self.name, line), self.name, None)
        elif head == "EVENT":
            ev = w[1] if len(w) > 1 else ""
            if ev == "LENT":
                to = self.who(kv.get("to"))
                self.lent[kv["lease"]] = {"to": to, "resource": kv.get("resource"), "ms": kv.get("ms"), "at": now_ms()}
                E("lend", "%s lent resource %s to %s (lease %s, %s ms)" % (self.name, kv.get("resource"), to, kv["lease"][:8], kv.get("ms")), self.name, to)
            elif ev == "REFUSED":
                E("busy", "%s refused %s: resource %s busy for %s ms" % (self.name, self.who(kv.get("to")), kv.get("resource"), kv.get("busy_for_ms")), self.name, self.who(kv.get("to")))
            elif ev in ("RETURNED", "EXPIRED"):
                l = self.lent.pop(kv.get("lease"), None)
                E("info" if ev == "RETURNED" else "expire", "%s: lease %s %s%s" % (self.name, kv.get("lease", "")[:8], ev.lower(), (" (holder %s)" % self.who(kv.get("holder"))) if kv.get("holder") else ""), self.name, l and l["to"])
            elif ev == "RECONNECTED":
                self.state, self.epoch = "online", kv.get("epoch")
                E("ready", "%s reconnected: new epoch %s, %s notes handled first" % (self.name, self.epoch, kv.get("notes")), self.name, "cloud")
            elif ev == "NOTE":
                if "RETURN_RESOURCE" in line:   # the holder drops its copy before anything else
                    for k in list(self.held):
                        if k == kv.get("lease"):
                            self.held.pop(k)
                E("note", "%s got a note: %s" % (self.name, line[11:]), self.who(kv.get("from")), self.name)
            elif ev == "CHECK":
                kind = "conflict" if "IN_RECONCILIATION" in line else "check"
                E(kind, "%s reconnect check: %s" % (self.name, line[12:]), self.name)
            elif ev == "COPY_DROPPED":
                for k in list(self.held):
                    if k.startswith(kv.get("lease", "~")):
                        self.held.pop(k)
                E("check", "%s dropped its copy: %s" % (self.name, line[19:]), self.name)
            elif ev == "INCIDENT_SUMMARY":
                E("summary", "%s received an incident summary from %s (zone %s, %s hops left)" % (self.name, self.who(kv.get("from")), kv.get("zone"), kv.get("hops_left")), self.who(kv.get("from")), self.name)
            elif ev == "FORWARD":
                E("summary", "%s: forward from %s (%s hops left)" % (self.name, self.who(kv.get("from")), kv.get("hops_left")), self.who(kv.get("from")), self.name)
            elif ev == "UPDATE":
                E("info", "%s: %s" % (self.name, line[6:]), self.name)
            elif ev == "IN_RECONCILIATION":
                E("conflict", "%s (the owner) also flags lease %s IN_RECONCILIATION: an old copy (%s) came back, current %s" % (
                  self.name, kv.get("lease", "")[:8], (w[4] if len(w) > 4 else "").replace("attempted_", ""),
                  (w[5] if len(w) > 5 else "").replace("current_", "")), self.name)
            elif ev == "RELEASE_SENT":
                E("release", "%s sent a release made offline" % self.name, self.name)
            else:
                E("info", "%s: %s" % (self.name, line[6:]), self.name)
        elif head == "ERR" or line.startswith("ERROR"):
            E("warn", "%s: %s" % (self.name, line), self.name)

    def view(self):
        now = now_ms()
        held = {k: dict(v, left=max(0, (v["at"] + int(v.get("ms") or 0)) - now) if v.get("ms") else None) for k, v in self.held.items()}
        lent = {k: dict(v, left=max(0, (v["at"] + int(v.get("ms") or 0)) - now) if v.get("ms") else None) for k, v in self.lent.items()}
        running = self.proc.poll() is None
        return {"name": self.name, "pc": self.m["name"], "state": self.state if running or self.state in ("killed", "quit") else "stopped",
                "epoch": self.epoch, "zone": self.zone, "held": held, "lent": lent, "id": self.info["id"],
                "lines": list(self.lines)[-120:], "run_id": self.run_id}


# ======================================================================== actions

class Phase2Actions:
    """Mixed into server.Actions: uses self.hub, self.par, self.step, self.common, self.weed_env."""

    # ---------------- helpers
    def p2(self):
        return self.hub.p2

    def panel_event(self, run_id, event, target=""):
        """Faults the panel causes, for the time marks on the figures (results/<run>/panel-events.csv)."""
        if not run_id:
            return
        d = os.path.join(results_root(self.hub.settings), run_id)
        os.makedirs(d, exist_ok=True)
        p = os.path.join(d, "panel-events.csv")
        new = not os.path.exists(p)
        with open(p, "a", encoding="utf-8") as f:
            if new:
                f.write("run_id,event,target,wall_ts_us\n")
            f.write("%s,%s,%s,%d\n" % (run_id, event, target, int(time.time() * 1e6)))

    def clients_up(self, p):
        names = p.get("pcs") or list(CLIENT_NAMES)
        ms = [self.hub.client_cfg(n) for n in names]
        self.check_ips(ms)
        return ms

    # ---------------- version check (same build on all 6: issue #81)
    def do_p2_versions(self, a, p):
        ms = [m for m in self.hub.settings["machines"] if (m.get("ip") or "").strip()]
        self.check_ips(ms)

        def script(m):
            bins = "node inject" if m["role"] == "node" else "peer simulator loadgen clockcheck"
            return fill(SCRIPTS2["version"], bins=bins)
        ok = self.par(a, "Build and commit on every PC", ms, script, timeout=30)
        res = a["steps"][-1].get("results", {})
        commits = {k: (re.search(r"commit (\S+)", v) or [None, "?"])[1] for k, v in res.items()}
        missing = sorted({"%s:%s" % (k, b) for k, v in res.items() for b in re.findall(r"bin (\S+) MISSING", v)})
        same = len(set(commits.values())) == 1
        a["summary"] = ("same commit %s on all %d PCs" % (list(commits.values())[0], len(commits)) if same else
                        "DIFFERENT commits: %s" % ", ".join("%s=%s" % kv for kv in sorted(commits.items()))) + \
                       ("; missing: " + ", ".join(missing) if missing else "")
        return ok and same and not missing

    # ---------------- named peers (the live demo)
    def do_p2_peers_start(self, a, p):
        s = self.hub.settings
        P = p2_settings(s)
        files = client_files()
        names = p.get("names") or list(P["peers"].keys())
        run_id = (p.get("run_id") or P.get("demo_run_id") or "p2-demo").strip()
        cfg = shlex.quote(s["paths"]["config"])
        st = self.step(a, "Start the named clients: %s (run %s)" % (", ".join(names), run_id))
        ok = True
        for n in names:
            if n not in files:
                st["hosts"][n] = {"status": "fail", "out": "no config/clients/%s.toml" % n}
                ok = False
                continue
            m = self.hub.client_cfg(P["peers"].get(n, "A"))
            self.check_ips([m])
            old = self.p2().peers.get(n)
            if old and old.proc.poll() is None:
                st["hosts"][n] = {"status": "ok", "out": "already running on %s" % m["label"]}
                continue
            self.p2().peers[n] = PeerSession(self.p2(), n, files[n], m, s, run_id, cfg)
            st["hosts"][n] = {"status": "ok", "out": "starting on %s (%s:%d)" % (m["label"], m["ip"], files[n]["port"])}
        st["status"] = "ok" if ok else "fail"
        a["summary"] = "named clients starting: watch them register on the Phase 2 tab"
        return ok

    def do_p2_peer_cmd(self, a, p):
        n, cmd = p.get("name"), (p.get("cmd") or "").strip()
        sess = self.p2().peers.get(n)
        if not sess:
            raise RuntimeError("%s is not started" % n)
        if not re.match(r"^[A-Za-z0-9_ .:\-]+$", cmd):
            raise RuntimeError("only plain commands (letters, digits, spaces)")
        sess.send(cmd)
        a["title"] = "%s: %s" % (n, cmd)
        a["summary"] = "sent"
        return True

    def do_p2_peer_kill(self, a, p):
        n = p.get("name")
        sess = self.p2().peers.get(n)
        if not sess:
            raise RuntimeError("%s is not started" % n)
        ok = self.par(a, "Kill %s (crash: no Deregister)" % n, [sess.m], lambda m: fill(SCRIPTS2["peer_kill"], me=sess.me), timeout=20)
        sess.state = "killed"
        self.p2().event("offline", "%s crashed (kill -9): its entry stays until the 30 s presence lease runs out" % n, n)
        return ok

    def do_p2_peers_stop(self, a, p):
        for n, sess in list(self.p2().peers.items()):
            if p.get("name") and n != p["name"]:
                continue
            sess.stop()
        a["summary"] = "the named clients quit (Deregister)"
        return True

    # ---------------- simulator
    def sim_params(self, sim, n_pcs):
        P = p2_settings(self.hub.settings)["sim"]
        v = dict(P)
        v.update({k: x for k, x in (sim or {}).items() if x not in (None, "")})
        if v.get("clients_total"):
            v["clients"] = max(1, int(round(float(v["clients_total"]) / max(1, n_pcs))))
        return v

    def start_sim(self, a, run_id, sim, pcs):
        ms = self.clients_up({"pcs": pcs})
        v = self.sim_params(sim, len(ms))
        c = self.common()
        idx = {n: i for i, n in enumerate(CLIENT_NAMES)}
        extra = re.sub(r"[^A-Za-z0-9_ .=\-]", "", str(v.get("extra") or ""))

        def script(m):
            i = idx[m["name"]]
            return fill(SCRIPTS2["sim_start"], cfg=c["cfg"], rid=shlex.quote(run_id), clients=int(v["clients"]),
                        first=11000 + 1000 * i, ip=m["ip"].strip(), port=int(v["base_port"]), secs=int(v["secs"]),
                        seed=int(v["seed"]), owner=float(v["owner_share"]), need=int(v["need_every_ms"]),
                        offline=int(v["offline_every_ms"]), kill=float(v["kill_share"]),
                        dis="true" if v.get("disseminate", True) else "false", pc="pc%d" % (i + 1), extra=extra)
        ok = self.par(a, "Start the simulator: %d clients per PC on %s, %d s, run %s" % (int(v["clients"]), ", ".join(m["name"] for m in ms), int(v["secs"]), run_id),
                      ms, script, timeout=40)
        return ok, v, ms

    def do_p2_sim_start(self, a, p):
        run_id = (p.get("run_id") or "").strip() or "sim-%s" % time.strftime("%H%M%S")
        ok, v, _ = self.start_sim(a, run_id, p.get("sim") or {}, p.get("pcs"))
        a["summary"] = "simulator running: run %s" % run_id if ok else "the simulator did not start everywhere"
        return ok

    def do_p2_sim_stop(self, a, p):
        ms = [m for m in self.hub.clients() if (m.get("ip") or "").strip()]
        return self.par(a, "Stop the simulator", ms, lambda m: SCRIPTS2["sim_stop"], timeout=40)

    # ---------------- clock check (N8) and storage stop
    def clockcheck(self, a, run_id, tag):
        m = self.hub.client_cfg("A")
        n = int(p2_settings(self.hub.settings).get("clock_samples") or 30)
        return self.par(a, "Clock offsets %s the run (N8, from %s)" % (tag, m["label"]), [m],
                        lambda m: fill(SCRIPTS2["clockcheck"], cfg=self.common()["cfg"], rid=shlex.quote(run_id), n=n, tag=tag), timeout=60)

    def do_p2_clockcheck(self, a, p):
        return self.clockcheck(a, (p.get("run_id") or "clock").strip(), p.get("tag") or "now")

    def do_p2_storage_stop(self, a, p):
        nodes = self.hub.nodes()
        self.check_ips(nodes)
        env = self.weed_env()
        ok = self.par(a, "Stop SeaweedFS on all 3 node PCs (the shared storage is gone; the nodes keep their own copies)", nodes,
                      lambda m: fill(SCRIPTS2["weed_stop_all"], env=env), timeout=40)
        self.panel_event(p.get("run_id"), "storage_stop")
        return ok

    def do_p2_storage_start(self, a, p):
        ok = self.do_weed_start(a, p)
        self.panel_event(p.get("run_id"), "storage_start")
        return ok

    # ---------------- collect one run from all 6 PCs
    def collect_run(self, a, run_id, window=None):
        s = self.hub.settings
        root = results_root(s)
        dest = os.path.join(root, run_id)
        os.makedirs(dest, exist_ok=True)
        st = self.step(a, "Collect run %s from all 6 PCs into %s" % (run_id, dest))
        got = 0
        for m in self.hub.clients():
            if not (m.get("ip") or "").strip():
                continue
            rc, data = run_remote(m, s, fill(SCRIPTS2["collect_client"], rid=shlex.quote(run_id)), timeout=600, binary=True)
            n = self._untar(data, os.path.join(dest, "client-" + m["name"]), strip=run_id) if rc == 0 and data else 0
            got += n
            st["hosts"][m["label"]] = {"status": "ok" if rc == 0 else "fail",
                                       "out": "%d files (%d KB)" % (n, len(data or b"") // 1024) if rc == 0 else "SSH failed (exit %d)" % rc}
        if window is None:
            window = run_window(dest)
        if window:
            t0, t1 = window[0] - 120_000_000, window[1] + 120_000_000
            py = shlex.quote(s["paths"]["python"] or "python3")
            for m in self.hub.nodes():
                if not (m.get("ip") or "").strip():
                    continue
                rc, data = run_remote(m, s, fill(SCRIPTS2["collect_node"], t0=int(t0), t1=int(t1), py=py), timeout=600, binary=True)
                n = self._untar(data, os.path.join(dest, "node%d" % int(m["id"]))) if rc == 0 and data else 0
                got += n
                st["hosts"][m["label"]] = {"status": "ok" if rc == 0 else "fail",
                                           "out": "%d node log files, rows inside the run's window (%d KB)" % (n, len(data or b"") // 1024) if rc == 0 else "SSH failed (exit %d)" % rc}
        else:
            st["hosts"]["nodes"] = {"status": "fail", "out": "no client rows with this run ID, so no time window for the node logs"}
        st["status"] = "ok" if got else "fail"
        a["summary"] = "%d files in %s" % (got, dest)
        return got > 0

    def _untar(self, data, dest, strip=None):
        n = 0
        with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as tar:
            for mem in tar.getmembers():
                if not mem.isfile():
                    continue
                name = mem.name
                if strip and (name == strip or name.startswith(strip + "/")):
                    name = name[len(strip) + 1:]
                parts = [x for x in name.split("/") if x not in ("", ".", "..")]
                if not parts:
                    continue
                path = os.path.join(dest, *parts)
                os.makedirs(os.path.dirname(path), exist_ok=True)
                with open(path, "wb") as f:
                    f.write(tar.extractfile(mem).read())
                n += 1
        return n

    def do_p2_collect(self, a, p):
        run_id = (p.get("run_id") or "").strip()
        if not run_id or not re.match(r"^[A-Za-z0-9_.\-]+$", run_id):
            raise RuntimeError("give the run ID to collect (letters, digits, - _ .)")
        return self.collect_run(a, run_id)

    # ---------------- the experiment queue
    def do_p2_queue(self, a, p):
        """Runs a list of experiments one after another, each repeated r1..rN under the same
        settings: clock check, simulator (or loadgen), the fault at its time, wait, clock check,
        collect. Progress lives in hub.p2.exp."""
        P2 = self.p2()
        with P2.lock:
            if P2.exp and P2.exp.get("status") == "running":
                raise RuntimeError("an experiment queue is already running")
        items = p.get("items") or []
        if not items:
            raise RuntimeError("the queue is empty")
        reps = max(1, min(10, int(p.get("reps") or 3)))
        first_rep = max(1, int(p.get("first_rep") or 1))
        secs = int(p.get("secs") or p2_settings(self.hub.settings)["sim"]["secs"])
        pcs = p.get("pcs") or list(CLIENT_NAMES)
        plan = []
        for it in items:
            pre = next((x for x in PRESETS if x["id"] == it.get("id")), None) or {"id": it.get("id", "custom"), "title": it.get("id", "custom"), "sim": {}, "fault": None}
            name = re.sub(r"[^A-Za-z0-9_.\-]", "", it.get("name") or pre["id"]) or "run"
            for r in range(first_rep, first_rep + reps):
                plan.append({"run_id": "%s-r%d" % (name, r), "preset": pre, "sim": dict(pre.get("sim") or {}, **(it.get("sim") or {})),
                             "status": "pending", "note": "", "started": None, "ended": None})
        # The hop-limit sweep needs the simulator's --hop-limit flag (asked of P6 on #88): refuse
        # it up front instead of failing every run of it on the PCs.
        if any("--hop-limit" in (r["sim"].get("extra") or "") for r in plan) and not simulator_has_flag("hop_limit"):
            raise RuntimeError("the hop-limit runs need the simulator's --hop-limit flag, which this build does not have yet: "
                               "remove the hops-* items from the queue (or merge P6's flag and rebuild on every PC)")
        with P2.lock:
            P2.exp = {"id": a["id"], "status": "running", "secs": secs, "runs": plan, "current": 0, "phase": "", "started": now_ms(),
                      "until": None}
        self.hub.demo_cancel.clear()
        done = 0
        try:
            for i, r in enumerate(plan):
                if self.hub.demo_cancel.is_set():
                    break
                with P2.lock:
                    P2.exp["current"] = i
                    r["status"], r["started"] = "running", now_ms()
                try:
                    ok = self.one_run(a, r, secs, pcs)
                except Exception as e:  # noqa: BLE001
                    traceback.print_exc()
                    ok, r["note"] = False, str(e)
                with P2.lock:
                    r["status"] = "stopped" if self.hub.demo_cancel.is_set() else ("done" if ok else "fail")
                    r["ended"] = now_ms()
                done += ok
                if i < len(plan) - 1 and not self.hub.demo_cancel.is_set():
                    self.exp_phase("settling %d s before the next run" % p2_settings(self.hub.settings)["settle_secs"], p2_settings(self.hub.settings)["settle_secs"])
                    self.exp_sleep(int(p2_settings(self.hub.settings)["settle_secs"]))
        finally:
            with P2.lock:
                for r in plan:
                    if r["status"] == "pending":
                        r["status"] = "skipped"
                P2.exp["status"] = "stopped" if self.hub.demo_cancel.is_set() else "done"
                P2.exp["phase"], P2.exp["until"] = "", None
            self.hub.demo_cancel.clear()
        a["summary"] = "%d of %d runs done and collected" % (done, len(plan))
        return done == len(plan)

    def exp_phase(self, text, secs=None):
        with self.p2().lock:
            self.p2().exp["phase"] = text
            self.p2().exp["until"] = now_ms() + int(secs * 1000) if secs else None

    def exp_sleep(self, secs):
        end = time.time() + secs
        while time.time() < end:
            if self.hub.demo_cancel.is_set():
                return False
            time.sleep(min(1.0, end - time.time()) if end > time.time() else 0)
        return True

    def one_run(self, a, r, secs, pcs):
        run_id, pre = r["run_id"], r["preset"]
        self.hub.event("action", "Experiment %s started" % run_id)
        self.exp_phase("%s: clock offsets before" % run_id)
        self.clockcheck(a, run_id, "before")
        t_start = int(time.time() * 1e6)
        self.panel_event(run_id, "run_start")
        if pre.get("loadgen"):
            ms = self.clients_up({"pcs": pcs})
            L = self.hub.settings["load"]
            rate, clients = float(L["rate"]), int(L["clients"])
            idx = {n: i for i, n in enumerate(CLIENT_NAMES)}
            base = int(time.time()) * 10000000
            ok = self.par(a, "%s: start loadgen on %s" % (run_id, ", ".join(m["name"] for m in ms)), ms,
                          lambda m: fill(SCRIPTS2["loadgen_run"], cfg=self.common()["cfg"], rid=shlex.quote(run_id), seed=base + idx[m["name"]] * 2000000,
                                         req=int(rate * secs), rate=rate, clients=clients, pc="pc%d" % (idx[m["name"]] + 1)), timeout=40)
            wait_script, what = "loadgen_wait", "loadgen"
        else:
            sim = dict(r["sim"], secs=secs)
            ok, _, ms = self.start_sim(a, run_id, sim, pcs)
            wait_script, what = "sim_wait", "simulator"
        if not ok:
            r["note"] = "%s did not start" % what
            return False
        f = pre.get("fault")
        t0 = time.time()
        if f:
            at = max(5, int(secs * float(f.get("at_frac", 0.4))))
            self.exp_phase("%s: %s running, %s at %d s" % (run_id, what, f["kind"].replace("_", " "), at), at)
            if not self.exp_sleep(at):
                return self.abort_run(a, run_id)
            self.inject(a, run_id, f)
        rest = secs - (time.time() - t0)
        self.exp_phase("%s: %s running" % (run_id, what), max(0, rest))
        if not self.exp_sleep(max(0, rest)):
            return self.abort_run(a, run_id)
        self.exp_phase("%s: waiting for the %s to finish" % (run_id, what), 120)
        self.par(a, "%s: wait for the %s to finish" % (run_id, what), ms,
                 lambda m: fill(SCRIPTS2[wait_script], secs=180, rid=shlex.quote(run_id)), timeout=200)
        self.panel_event(run_id, "run_end")
        self.exp_phase("%s: clock offsets after" % run_id)
        self.clockcheck(a, run_id, "after")
        self.exp_phase("%s: collecting the logs from all 6 PCs" % run_id)
        t_end = int(time.time() * 1e6)
        ok = self.collect_run(a, run_id, window=(t_start, t_end))
        r["note"] = a["summary"]
        return ok

    def abort_run(self, a, run_id):
        self.do_p2_sim_stop(a, {})
        self.par(a, "Stop loadgen", [m for m in self.hub.clients() if (m.get("ip") or "").strip()], lambda m: SCRIPTS2["loadgen_wait"].replace("@@secs@@", "1"), timeout=30)
        self.panel_event(run_id, "run_stopped")
        return False

    def inject(self, a, run_id, f):
        kind = f["kind"]
        node = int(f.get("node") or 0)
        if node == 0:   # the busiest node
            share = self.hub.snapshot()["kpi"]["share30"]
            node = max(NODE_IDS, key=lambda i: share.get(i) or 0)
        secs = int(f.get("secs") or 20)
        self.panel_event(run_id, kind, "node%d" % node if kind != "storage_stop" else "all")
        if kind == "mute":
            self.do_mute(a, {"node": node, "secs": min(20, secs)})
        elif kind == "power_cut":
            self.do_power_cut(a, {"node": node})
            self.exp_phase("%s: node %d's PC is off for %d s" % (run_id, node, secs), secs)
            self.exp_sleep(secs)
            self.panel_event(run_id, "power_on", "node%d" % node)
            self.do_power_on(a, {"node": node})
        elif kind == "storage_stop":
            self.do_p2_storage_stop(a, {})
            self.exp_phase("%s: storage stopped for %d s" % (run_id, secs), secs)
            self.exp_sleep(secs)
            self.panel_event(run_id, "storage_start", "all")
            self.do_weed_start(a, {})

    def do_p2_queue_stop(self, a, p):
        self.hub.demo_cancel.set()
        a["summary"] = "the queue stops after the current step (the simulator is stopped, the run is not collected)"
        return True


def simulator_has_flag(field):
    """True if the simulator's argument list (in this repo's source) has `field` (clap names it
    --field-with-dashes). The PCs run the same commit, so the local source answers for them."""
    try:
        with open(os.path.join(REPO, "crates", "loadgen", "src", "bin", "simulator.rs"), encoding="utf-8") as f:
            return re.search(r"\b%s\s*:" % re.escape(field), f.read()) is not None
    except OSError:
        return False


def run_window(path):
    """The first and last wall_ts_us of the client-side rows in a run folder (for the node logs)."""
    lo = hi = None
    for f in results.files_in(path):
        k = results.classify(f)
        if k not in ("peer_calls", "sim", "dissemination", "offline", "client_faults", "loadgen"):
            continue
        for r in results.read_csv(f):
            t = results.to_int(r.get("wall_ts_us"))
            if t is None and k == "loadgen":
                t = (results.to_int(r.get("timestamp")) or 0) * 1000 or None
            if t:
                lo = t if lo is None or t < lo else lo
                hi = t if hi is None or t > hi else hi
    return (lo, hi) if lo else None


TITLES2 = {
    "p2_versions": "Same build on all PCs", "p2_peers_start": "Start named clients", "p2_peer_cmd": "Client command",
    "p2_peer_kill": "Crash a client", "p2_peers_stop": "Stop named clients", "p2_sim_start": "Start simulator",
    "p2_sim_stop": "Stop simulator", "p2_clockcheck": "Clock offsets (N8)", "p2_storage_stop": "Stop the storage",
    "p2_storage_start": "Start the storage", "p2_collect": "Collect a run", "p2_queue": "Experiment queue",
    "p2_queue_stop": "Stop the experiment queue",
}
