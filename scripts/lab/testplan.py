#!/usr/bin/env python3
"""The report's test plan (docs/test-plan.md), run from the control PC over SSH. Terminal only:
the demo panel is not needed (this script reuses its SSH helpers and remote commands from
demo/server.py and demo/phase2.py, so both drive the lab PCs the same way). Standard library only.

    python3 scripts/lab/testplan.py list                        # every test, main or extra, and what it shows
    python3 scripts/lab/testplan.py check                       # SSH, binaries, same commit on all 6 PCs
    python3 scripts/lab/testplan.py run main                    # main, extra, all, or test IDs: run p2-base p2-churn
    python3 scripts/lab/testplan.py run all                     # main first (3 runs each), then extra (2 each)
    python3 scripts/lab/testplan.py run dec5                    # a named list (GROUPS): dec5, dec5-extra
    python3 scripts/lab/testplan.py analyze all                 # phase1 / phase2 / lease audit / e2e steps per test
    python3 scripts/lab/testplan.py stop [--weed]               # stop simulators, loadgen, nodes (and SeaweedFS)

In the background (keeps running if the terminal closes; follow it with tail -f):
    nohup python3 scripts/lab/testplan.py run all > results/testplan.out 2>&1 &

The 6 PCs come from demo/settings.json (scripts/demo-up.sh writes it), or from the flags
--ips N1,N2,N3,A,B,C --user <ssh user> --repo <folder on the lab PCs>.

Every run, the same steps (so runs of one test are under the same conditions):
  1. stop any simulator / loadgen; stop the 3 nodes;
  2. empty the shared storage (delete the bucket; SeaweedFS keeps running), wait 10 s;
  3. write the test's config on all 6 PCs (config/demo.toml) and start the 3 nodes with the run
     ID and the test's node options (Phase 2: --resource-count 0, the cloud owns nothing; their
     old logs are moved to old-logs/, so each run's node logs hold only that run);
  4. clock offsets before (clockcheck, issue N8), then the load: Phase 1 = loadgen on client A,
     Phase 2 = the simulator on clients A, B, C (300 clients by default), plus the test's
     faults at fixed times;
  5. wait for the load to end, clock offsets after, then copy everything into
     results/<run_id>/ on this PC (client-A/, client-B/, client-C/, node1/, node2/, node3/) and
     write results/<run_id>/testplan-run.json. A finished run gets a DONE file and is skipped if
     the same command runs again (so a stopped plan continues where it was; --redo runs it again).
Run IDs: <test>-r<N>; seed N for run N (same seeds in every test, so tests differ only in what
they change).
"""
import argparse
import base64
import io
import json
import os
import re
import shlex
import subprocess
import sys
import tarfile
import threading
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
sys.path.insert(0, os.path.join(REPO, "demo"))
import server  # noqa: E402  (the panel's SSH helpers and remote scripts; its web server is not started)
import phase2  # noqa: E402

phase2.bind(fill=server.fill, run_remote=server.run_remote, ssh_base=server.ssh_base,
            remote_path=server.remote_path, now_ms=server.now_ms, REPO=REPO)
fill, run_remote, SCRIPTS, SCRIPTS2 = server.fill, server.run_remote, server.SCRIPTS, phase2.SCRIPTS2

RESULTS = os.path.join(REPO, "results")
LOG_PATH = os.path.join(RESULTS, "testplan.log")
CLIENTS = ("A", "B", "C")

# ======================================================================== the tests
# kind: "p1" = loadgen on client A (Phase 1 workload, the cloud's own resources);
#       "p2" = the simulator on A, B, C (Phase 2 workload, empty cloud); "e2e" = the scripted
#       end-to-end check on client A.
# faults: (kind, at, secs[, target]); at = seconds after the load starts (p1) or a fraction of the
#       run (p2, < 1). Kinds: mute, node_stop, storage_stop, client_freeze.
P1_RAMP = {"stages": "1,2,4,8,16", "stage_secs": 30}
# Phase 1 load as in the Phase 1 report's ramps (docs/phase2-fixes-after-run.md, run-plan fix A):
# every assigned incident is resolved after a mission of up to 1 s, so resources come back, and
# the cloud has 100 resources (ramp-100). Without this the first incidents kept every resource.
P1_RESOLVE_MS = 1000
P1_RESOURCES = 100
P2_BASE = {"clients_total": 300, "secs": 180, "owner_share": 0.3, "need_every_ms": 10000,
           "offline_every_ms": 0, "kill_share": 0.2, "extra": ""}

# tier 1 = "main": every required scenario and metric, 3 runs each, run first.
# tier 2 = "extra": comparisons and edge cases, 2 runs each, after the main tests.
TESTS = [
    # ======== MAIN (tier 1)
    # ---- A: the workflow, step by step
    dict(id="e2e", tier=1, kind="e2e", reps=3, what="A1: the scripted end-to-end check (all 15 steps: register, "
         "discover, zone update, lease, renew/release, owner down, offline note, conflict, reconnect, zone move, "
         "node muted, clean exit, crash, incident -> plan -> owner, owner refuses -> fallback), on client A"),
    # ---- B: Phase 1 on the final build
    dict(id="p1-ramp", tier=1, kind="p1", load=P1_RAMP, what="B1: load ramp 1-16 clients: latency, throughput, "
         "elections, which node wins as load grows"),
    # The failure and load-balancing tests run below capacity (1000 resources, as p1-ramp-plenty),
    # so their numbers show the failure or the election, not the queue collapse past capacity
    # (Dec 5 rerun, finding L1). p1-ramp keeps 100 resources: it shows behaviour past capacity.
    dict(id="p1-failrecover", tier=1, kind="p1", load={"stages": "1,2,4,8", "stage_secs": 15}, resources=1000,
         faults=[("mute", 17, 8.4, 2), ("mute", 47, 8, 3)],
         what="B3: nodes 2 and 3 muted in turn under the ramp (1000 resources): detection, failover, recovery time; "
              "N5: the interrupted requests by request_id"),
    dict(id="p1-reliability", tier=1, kind="p1", load={"stages": "4", "stage_secs": 50}, resources=1000,
         faults=[("mute", 10, 10, 2), ("mute", 30, 8, 3)], what="B4: reliability with two nodes muted in turn (1000 resources)"),
    dict(id="p1-nodestop", tier=1, kind="p1", load={"stages": "4", "stage_secs": 60}, resources=1000,
         faults=[("node_stop", 20, 30, 2)],
         what="N12: node 2's program stopped 30 s under Phase 1 load, then restarted: it refills its copy of the "
              "committed plans from a peer; nothing lost"),
    dict(id="p1-imbalance", tier=1, kind="p1", load={"stages": "2,4,8,16", "stage_secs": 30}, resources=1000,
         node_extra={2: "--planner-iterations 30000"},
         what="B2: node 2 slowed (10x planner work, 1000 resources): its win share drops"),
    # ---- D: Phase 2 baseline and scale (300 clients = the default; the cloud owns nothing)
    dict(id="p2-base", tier=1, kind="p2", what="D1: baseline, 300 clients: every Phase 2 metric"),
    dict(id="p2-scale100", tier=1, kind="p2", sim={"clients_total": 100}, what="D2: 100 clients"),
    dict(id="p2-scale200", tier=1, kind="p2", sim={"clients_total": 200}, what="D2: 200 clients"),
    # ---- F, G: offline clients, conflicts, failures during Phase 2 activity
    dict(id="p2-churn", tier=1, kind="p2", sim={"offline_every_ms": 60000},
         what="F1: every client goes offline about once a minute (2-20 s, 20% killed): notes, reconciliation"),
    dict(id="p2-conflict", tier=1, kind="p2", sim={"owner_share": 0.1, "need_every_ms": 3000, "offline_every_ms": 30000},
         what="G1: few owners, frequent needs, frequent churn: conflicts by type, the no-double-hold audit"),
    dict(id="p2-nodestop", tier=1, kind="p2", sim={"offline_every_ms": 60000}, faults=[("node_stop", 0.4, 30, 2)],
         what="F2: node 2's program stopped at 40% for 30 s, then restarted, with clients coming and going "
              "meanwhile: clients go on through nodes 1 and 3; how long node 2 takes to match them again"),
    dict(id="p2-nodemute", tier=1, kind="p2", faults=[("mute", 0.4, 20, 1)],
         what="F2b: node 1 muted 20 s (the spec's longest failure) mid-run"),
    dict(id="p2-storage", tier=1, kind="p2", faults=[("storage_stop", 0.35, 60)],
         what="F3: SeaweedFS stopped on all 3 node PCs for 60 s: the directory, notes and leases go on from memory"),
    # ======== EXTRA (tier 2)
    dict(id="p2-scale400", tier=2, kind="p2", sim={"clients_total": 400}, what="D3: 400 clients (past the plan)"),
    dict(id="p2-scale500", tier=2, kind="p2", sim={"clients_total": 500}, what="D3: 500 clients"),
    dict(id="p2-scale600", tier=2, kind="p2", sim={"clients_total": 600}, what="D3: 600 clients (where does it bend?)"),
    dict(id="p2-hops2", tier=2, kind="p2", sim={"extra": "--hop-limit 2"}, what="E1: hop limit 2 (3 = p2-base): coverage vs copies"),
    dict(id="p2-hops4", tier=2, kind="p2", sim={"extra": "--hop-limit 4"}, what="E1: hop limit 4"),
    dict(id="p2-fanout2", tier=2, kind="p2", sim={"extra": "--fanout 2"}, what="E2: fan-out 2 (3 = p2-base): coverage vs copies"),
    dict(id="p2-fanout4", tier=2, kind="p2", sim={"extra": "--fanout 4"}, what="E2: fan-out 4"),
    dict(id="p2-clientfreeze", tier=2, kind="p2", faults=[("client_freeze", 0.4, 25, "B")],
         what="F6: client PC B frozen 25 s (its 100 clients stop answering, as if its cable were out), then back"),
    dict(id="p2-load5s", tier=2, kind="p2", sim={"need_every_ms": 5000}, what="D4: a need every 5 s per client (2x load)"),
    dict(id="p2-load2s", tier=2, kind="p2", sim={"need_every_ms": 2000}, what="D4: a need every 2 s per client (5x load)"),
    dict(id="p2-autofaults", tier=2, kind="p2", auto_faults=True, sim={"secs": 300},
         what="F4: the nodes' own elected random faults (up to 20 s) during a 5-minute Phase 2 run"),
    dict(id="p1-weights-queue", tier=2, kind="p1", load={"stages": "2,4,8,16", "stage_secs": 30}, resources=1000,
         node_extra={2: "--planner-iterations 30000"}, weights=(1.0, 0.0, 0.0),
         what="B5 (N7): B2 with the load score = queue length only"),
    dict(id="p1-weights-cpu", tier=2, kind="p1", load={"stages": "2,4,8,16", "stage_secs": 30}, resources=1000,
         node_extra={2: "--planner-iterations 30000"}, weights=(0.0, 1.0, 0.0),
         what="B5 (N7): B2 with the load score = CPU only"),
    dict(id="p1-weights-service", tier=2, kind="p1", load={"stages": "2,4,8,16", "stage_secs": 30}, resources=1000,
         node_extra={2: "--planner-iterations 30000"}, weights=(0.0, 0.0, 1.0),
         what="B5 (N7): B2 with the load score = service time only"),
    dict(id="p1-ramp-plenty", tier=2, kind="p1", load=P1_RAMP, resources=1000,
         what="B6 (N9): the ramp with 1000 resources, so conflicts are rare: is the ceiling the storage or the conflicts?"),
    dict(id="p2-soak", tier=2, kind="p2", reps=1, sim={"secs": 1500},
         what="D5: 25 minutes at 300 clients: memory and update latency stay flat after the first 10 min (fix 1 forgets ended leases after 10 min)"),
]
TIER_NAMES = {"main": 1, "extra": 2, "tier1": 1, "tier2": 2}
# Named lists, in run order (docs/phase2-fixes-after-run.md, Dec 5): the reruns after the gossip fix.
GROUPS = {
    "dec5": ["p2-base", "p2-hops2", "p2-hops4", "p2-fanout2", "p2-fanout4",
             "p1-failrecover", "p1-reliability", "p1-nodestop"],
    "dec5-extra": ["p2-scale600", "p1-imbalance", "p1-weights-queue", "p1-weights-cpu", "p1-weights-service"],
}
DEFAULT_REPS = {1: 3, 2: 2}
BY_ID = {t["id"]: t for t in TESTS}


def select(names):
    out = []
    for n in names:
        if n == "all":
            out += TESTS
        elif n in TIER_NAMES:
            out += [t for t in TESTS if t["tier"] == TIER_NAMES[n]]
        elif n in GROUPS:
            out += [BY_ID[i] for i in GROUPS[n]]
        elif n in BY_ID:
            out.append(BY_ID[n])
        else:
            sys.exit("unknown test or tier %r (see: testplan.py list)" % n)
    seen, uniq = set(), []
    for t in out:
        if t["id"] not in seen:
            seen.add(t["id"])
            uniq.append(t)
    return uniq


# ======================================================================== plumbing

_log_lock = threading.Lock()


def log(msg):
    line = "[%s] %s" % (time.strftime("%H:%M:%S"), msg)
    with _log_lock:
        print(line, flush=True)
        os.makedirs(RESULTS, exist_ok=True)
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(line + "\n")


class Lab:
    def __init__(self, args):
        s = server.load_settings()
        if args.user:
            s["ssh"]["user"] = args.user
        if args.repo:
            s["paths"]["repo"] = args.repo
        if args.ips:
            ips = [x.strip() for x in args.ips.split(",")]
            if len(ips) != 6:
                sys.exit("--ips needs 6 addresses: N1,N2,N3,A,B,C")
            for m, ip in zip(s["machines"], ips):
                m["ip"] = ip
        missing = [m["label"] for m in s["machines"] if not (m.get("ip") or "").strip()]
        if missing:
            sys.exit("no IP for %s: run scripts/demo-up.sh once (it writes demo/settings.json), or pass --ips" % ", ".join(missing))
        self.s = s
        self.nodes = [m for m in s["machines"] if m["role"] == "node"]
        self.clients = [m for m in s["machines"] if m["role"] == "client"]
        self.cfg = shlex.quote(s["paths"]["config"])
        self.py = shlex.quote(s["paths"]["python"] or "python3")

    def node(self, nid):
        return next(m for m in self.nodes if int(m["id"]) == int(nid))

    def client(self, name):
        return next(m for m in self.clients if m["name"] == name)

    def run(self, m, script, timeout=90, binary=False):
        return run_remote(m, self.s, script, timeout=timeout, binary=binary)

    def par(self, title, machines, script_fn, timeout=90, quiet=False):
        """script_fn(m) on every machine at once. Returns {label: (rc, out)}; logs failures."""
        res = {}

        def one(m):
            try:
                res[m["label"]] = self.run(m, script_fn(m), timeout=timeout)
            except Exception as e:  # noqa: BLE001
                res[m["label"]] = (1, "ERROR: %s" % e)
        ts = [threading.Thread(target=one, args=(m,)) for m in machines]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        bad = {k: v for k, v in res.items() if v[0] != 0}
        if not quiet or bad:
            log("%s: %s" % (title, "ok" if not bad else "FAILED on " + ", ".join(sorted(bad))))
        for k, (rc, out) in sorted(bad.items()):
            for line in (out or "").strip().splitlines()[-8:]:
                log("    %s | %s" % (k, line))
        return res

    def ok(self, res):
        return all(rc == 0 for rc, _ in res.values())


def push_config(lab, test):
    """The test's config on all 6 PCs: the panel's config (IPs, s3 backend), plus this test's
    automatic faults and load-score weights."""
    s = json.loads(json.dumps(lab.s))
    s["cluster"]["faults_enabled"] = bool(test.get("auto_faults"))
    text = server.build_config(s)
    if test.get("weights"):
        q, c, v = test["weights"]
        text = re.sub(r"(?m)^queue_weight = [0-9.]+", "queue_weight = %s" % q, text)
        text = re.sub(r"(?m)^cpu_weight = [0-9.]+", "cpu_weight = %s" % c, text)
        text = re.sub(r"(?m)^service_weight = [0-9.]+", "service_weight = %s" % v, text)
    b64 = base64.b64encode(text.encode()).decode()
    res = lab.par("write %s on all 6 PCs" % lab.s["paths"]["config"], lab.s["machines"],
                  lambda m: fill(SCRIPTS["push_config"], b64=b64, cfg=lab.cfg), timeout=30, quiet=True)
    return lab.ok(res), text


def node_extra(test, nid):
    res = test.get("resources", P1_RESOURCES)
    parts = []
    if test["kind"] == "p2":
        parts.append("--resource-count 0")          # design B: every resource is a client's offer
    elif test["kind"] == "p1":
        parts.append("--resource-count %d" % res)   # Phase 1: 100 (ramp-plenty 1000), as in the Phase 1 report
    if test.get("node_extra", {}).get(nid):
        parts.append(test["node_extra"][nid])
    return " ".join(parts)


def start_node(lab, test, nid, rid, clear):
    m = lab.node(nid)
    script = fill(SCRIPTS["node_start"], id=nid, clear="1" if clear else "0", extra=node_extra(test, nid),
                  cfg=lab.cfg, py=lab.py, weed=shlex.quote(lab.s["paths"]["weed"]), run=shlex.quote(rid))
    return lab.run(m, script, timeout=60)


def weed_env(lab):
    env = "WEED_BIN=%s" % shlex.quote(lab.s["paths"]["weed"])
    if lab.s["paths"].get("seaweed_dir"):
        env += " SEAWEED_DIR=%s" % server.remote_path(lab.s["paths"]["seaweed_dir"])
    return env


def weed_start(lab):
    ips = ",".join(m["ip"].strip() for m in sorted(lab.nodes, key=lambda m: m["id"]))
    env = weed_env(lab)
    return lab.par("start SeaweedFS on the 3 node PCs", lab.nodes,
                   lambda m: fill(SCRIPTS["weed_start"], env=env, ip=m["ip"].strip(), ips=ips), timeout=150)


def stop_load(lab):
    lab.par("stop any simulator", lab.clients, lambda m: SCRIPTS2["sim_stop"], timeout=40, quiet=True)
    lab.par("stop any loadgen", lab.clients, lambda m: SCRIPTS["load_stop"], timeout=45, quiet=True)
    lab.par("thaw any frozen simulator", lab.clients,
            lambda m: "pkill -CONT -f 'target/release/simulator ' 2>/dev/null; exit 0", timeout=20, quiet=True)


def reset_cluster(lab, test, rid):
    """Steps 1-3 of every run. True when the 3 nodes are up with this run's ID."""
    stop_load(lab)
    lab.par("stop the 3 nodes", lab.nodes, lambda m: fill(SCRIPTS["node_stop"], id=m["id"]), timeout=30, quiet=True)
    st = lab.par("SeaweedFS status", lab.nodes, lambda m: fill(SCRIPTS["weed_status"], env=weed_env(lab)), timeout=30, quiet=True)
    if not lab.ok(st):
        log("SeaweedFS is not up everywhere: starting it")
        if not lab.ok(weed_start(lab)):
            return False
    n1 = lab.node(1)
    weed = lab.s["paths"]["weed"]
    for attempt in (1, 2, 3):
        rc, out = lab.run(n1, 'echo "s3.bucket.delete -name rescuemesh" | %s shell -master=127.0.0.1:9333 -filer=127.0.0.1:8888 2>&1 | tail -n 3' % weed, timeout=60)
        if rc == 0:
            break
        log("bucket delete attempt %d: rc %d %s" % (attempt, rc, out[-200:]))
        time.sleep(5)
    time.sleep(10)  # SeaweedFS answers 403 for a few seconds after a bucket reset
    ok, _ = push_config(lab, test)
    if not ok:
        return False
    for attempt in (1, 2):
        res = {}

        def one(nid):
            res[nid] = start_node(lab, test, nid, rid, clear=True)
        ts = [threading.Thread(target=one, args=(m["id"],)) for m in lab.nodes]
        for t in ts:
            t.start()
        for t in ts:
            t.join()
        bad = {k: v for k, v in res.items() if v[0] != 0}
        if not bad:
            log("3 nodes started (run %s; %s)" % (rid, ", ".join("node %s %s" % (k, node_extra(test, int(k)) or "default")
                                                               for k in sorted(res))))
            time.sleep(5)  # rejoin: reload + a peer heartbeat before the first election
            return True
        for k, (rc, out) in bad.items():
            log("node %s did not start: %s" % (k, out.strip().splitlines()[-1] if out.strip() else rc))
        time.sleep(10)
    return False


# ======================================================================== faults

def apply_fault(lab, test, rid, f, notes):
    kind = f[0]
    secs = float(f[2])
    t0 = time.time()
    if kind == "mute":
        nid = int(f[3])
        lab.par("mute node %d for %.1f s" % (nid, secs), [lab.node(nid)],
                lambda m: fill(SCRIPTS["mute"], id=nid, secs=int(round(secs)), cfg=lab.cfg), timeout=60)
    elif kind == "node_stop":
        nid = int(f[3])
        lab.par("STOP node %d's program" % nid, [lab.node(nid)], lambda m: fill(SCRIPTS["node_stop"], id=nid), timeout=30)
        notes.append({"event": "node_stop", "node": nid, "wall_ts_us": int(time.time() * 1e6)})
        time.sleep(secs)
        rc, out = start_node(lab, test, nid, rid, clear=False)
        log("restart node %d (same run ID): %s" % (nid, "ok" if rc == 0 else "FAILED " + out[-200:]))
        notes.append({"event": "node_start", "node": nid, "ok": rc == 0, "wall_ts_us": int(time.time() * 1e6)})
        return
    elif kind == "storage_stop":
        env = weed_env(lab)
        lab.par("STOP SeaweedFS on all 3 node PCs", lab.nodes, lambda m: fill(SCRIPTS2["weed_stop_all"], env=env), timeout=40)
        notes.append({"event": "storage_stop", "wall_ts_us": int(time.time() * 1e6)})
        time.sleep(secs)
        weed_start(lab)
        notes.append({"event": "storage_start", "wall_ts_us": int(time.time() * 1e6)})
        return
    elif kind == "client_freeze":
        name = f[3]
        m = lab.client(name)
        lab.par("FREEZE client PC %s's simulator (SIGSTOP) for %.0f s" % (name, secs), [m],
                lambda m: "pkill -STOP -f 'target/release/simulator ' && echo frozen", timeout=20)
        notes.append({"event": "client_freeze", "pc": name, "wall_ts_us": int(time.time() * 1e6)})
        time.sleep(secs)
        lab.par("thaw client PC %s's simulator (SIGCONT)" % name, [m],
                lambda m: "pkill -CONT -f 'target/release/simulator ' && echo thawed", timeout=20)
        notes.append({"event": "client_thaw", "pc": name, "wall_ts_us": int(time.time() * 1e6)})
        return
    notes.append({"event": kind, "target": f[3] if len(f) > 3 else "", "secs": secs, "wall_ts_us": int(t0 * 1e6)})


def schedule_faults(lab, test, rid, load_secs, notes):
    threads = []
    for f in test.get("faults") or []:
        at = float(f[1])
        at = at * load_secs if at < 1 else at

        def go(f=f, at=at):
            time.sleep(at)
            apply_fault(lab, test, rid, f, notes)
        t = threading.Thread(target=go, daemon=True)
        t.start()
        threads.append(t)
    return threads


# ======================================================================== one run

P1_LOAD = r'''
[ -x target/release/loadgen ] || { echo "ERROR: target/release/loadgen is missing"; exit 4; }
mkdir -p results/@@rid@@
nohup ./target/release/loadgen --config @@cfg@@ --run-id @@rid@@ --out results/@@rid@@ --seed @@seed@@ --stages @@stages@@ --stage-secs @@stage_secs@@ --attempts 3 --attempt-timeout-ms 2000 --resolve-after-ms @@resolve@@ </dev/null >results/@@rid@@/loadgen-pc1.out 2>&1 &
sleep 1
if kill -0 $! 2>/dev/null; then echo "loadgen started (pid $!), run @@rid@@"; else tail -n 20 results/@@rid@@/loadgen-pc1.out; exit 1; fi
'''

E2E = r'''
[ -f "$HOME/.cargo/env" ] && . "$HOME/.cargo/env"   # cargo is not on PATH in a non-interactive SSH shell
P=$(pgrep -f "target/release/(simulator|loadgen) " | head -1)
[ -z "$P" ] || { echo "ERROR: a simulator or loadgen is running here"; exit 5; }
mkdir -p results/@@rid@@
@@py@@ scripts/e2e/phase2_e2e.py --out results/@@rid@@/e2e > results/@@rid@@/e2e.out 2>&1
rc=$?
tail -n 22 results/@@rid@@/e2e.out
exit $rc
'''


def run_once(lab, test, rep, args):
    rid = "%s-r%d" % (test["id"], rep)
    dest = os.path.join(RESULTS, rid)
    if os.path.exists(os.path.join(dest, "DONE")) and not args.redo:
        log("%s: already done (results/%s/DONE), skipped" % (rid, rid))
        return True
    if os.path.exists(dest):  # an earlier attempt that did not finish: keep it, but not mixed in
        old = os.path.join(RESULTS, "invalid-attempts", "%s-%s" % (rid, time.strftime("%Y%m%d-%H%M%S")))
        os.makedirs(os.path.dirname(old), exist_ok=True)
        os.rename(dest, old)
        log("%s: an earlier attempt's folder moved to %s" % (rid, os.path.relpath(old, REPO)))
    os.makedirs(dest, exist_ok=True)
    meta = {"run_id": rid, "test": test["id"], "rep": rep, "seed": rep, "what": test["what"], "tier": test["tier"],
            "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "control_pc_commit": git("rev-parse", "--short", "HEAD"),
            "events": []}
    log("===== %s (%s)" % (rid, test["what"]))
    t_start = time.time()

    # A repeated run (after a stopped or failed attempt, or the same run ID from an earlier plan)
    # must not add to the old attempt's client files: the simulator appends to results/<run>/logs,
    # the e2e writes into results/<run>/, and collect copies the whole folder. Done for every kind
    # of run, the e2e included.
    lab.par("move any earlier attempt of %s aside on the client PCs" % rid, lab.clients,
            lambda m: fill('if [ -d results/@@rid@@ ]; then mkdir -p results-invalid && mv results/@@rid@@ results-invalid/@@rid@@-$(date +%Y%m%d-%H%M%S) && echo "moved an earlier attempt aside"; fi; exit 0\n',
                           rid=shlex.quote(rid)), timeout=30, quiet=True)

    if test["kind"] == "e2e":
        a = lab.client("A")
        stop_load(lab)
        rc, out = lab.run(a, fill(E2E, rid=shlex.quote(rid), py=lab.py), timeout=900)
        for line in out.strip().splitlines()[-18:]:
            log("    A | " + line)
        ok = rc == 0
        collect(lab, rid, dest, nodes=False, clients=["A"])
        return finish(meta, dest, ok, t_start, "15 of 15" if ok else "FAILED (rc %d)" % rc)

    if not reset_cluster(lab, test, rid):
        return finish(meta, dest, False, t_start, "the cluster did not start")
    if test.get("auto_faults"):
        meta["events"].append({"event": "auto_faults_on", "wall_ts_us": int(time.time() * 1e6)})

    clock(lab, rid, "before")
    meta["load_start_us"] = int(time.time() * 1e6)
    if test["kind"] == "p1":
        L = test["load"]
        stages = [int(x) for x in L["stages"].split(",")]
        load_secs = len(stages) * int(L["stage_secs"])
        a = lab.client("A")
        r = lab.par("loadgen on client A: stages %s x %d s" % (L["stages"], L["stage_secs"]), [a],
                    lambda m: fill(P1_LOAD, rid=shlex.quote(rid), cfg=lab.cfg, seed=rep, stages=L["stages"],
                                   stage_secs=int(L["stage_secs"]), resolve=P1_RESOLVE_MS), timeout=40)
        if not lab.ok(r):
            return finish(meta, dest, False, t_start, "loadgen did not start")
        load_ms, wait_script = [a], "loadgen_wait"
        meta["load"] = L
    else:
        sim = dict(P2_BASE, **(test.get("sim") or {}))
        if args.secs and "secs" not in (test.get("sim") or {}):
            sim["secs"] = args.secs
        per_pc = max(1, int(round(sim["clients_total"] / 3.0)))
        load_secs = int(sim["secs"])
        extra = re.sub(r"[^A-Za-z0-9_ .=\-]", "", sim.get("extra") or "")

        def sim_script(m):
            i = CLIENTS.index(m["name"])
            return fill(SCRIPTS2["sim_start"], cfg=lab.cfg, rid=shlex.quote(rid), clients=per_pc, first=11000 + 1000 * i,
                        ip=m["ip"].strip(), port=61000, secs=load_secs, seed=rep, owner=sim["owner_share"],
                        need=int(sim["need_every_ms"]), offline=int(sim["offline_every_ms"]), kill=sim["kill_share"],
                        dis="true", pc="pc%d" % (i + 1), extra=extra)
        r = lab.par("simulator on A, B, C: %d clients each, %d s%s" % (per_pc, load_secs, (", " + extra) if extra else ""),
                    lab.clients, sim_script, timeout=40)
        if not lab.ok(r):
            stop_load(lab)
            return finish(meta, dest, False, t_start, "the simulator did not start everywhere")
        load_ms, wait_script = lab.clients, "sim_wait"
        meta["sim"] = dict(sim, clients_per_pc=per_pc)

    fault_threads = schedule_faults(lab, test, rid, load_secs, meta["events"])
    deadline = time.time() + load_secs
    while time.time() < deadline:
        time.sleep(min(30, max(0, deadline - time.time())))
        left = int(deadline - time.time())
        if left > 0:
            log("%s: load running, %d s left" % (rid, left))
    for t in fault_threads:
        t.join(timeout=200)
    res = lab.par("wait for the load to finish", load_ms,
                  lambda m: fill(SCRIPTS2[wait_script], secs=240, rid=shlex.quote(rid)), timeout=260)
    for k, (rc, out) in sorted(res.items()):
        tail = [l for l in out.splitlines() if l.strip()][-1:] if out else []
        if tail:
            log("    %s | %s" % (k, tail[0][:300]))
    meta["load_end_us"] = int(time.time() * 1e6)
    clock(lab, rid, "after")
    n = collect(lab, rid, dest, nodes=True, clients=[m["name"] for m in load_ms])
    ok = lab.ok(res) and n > 0
    return finish(meta, dest, ok, t_start, "%d files collected" % n)


def clock(lab, rid, tag):
    a = lab.client("A")
    lab.par("clock offsets %s (clockcheck on A)" % tag, [a],
            lambda m: fill(SCRIPTS2["clockcheck"], cfg=lab.cfg, rid=shlex.quote(rid), n=30, tag=tag), timeout=60, quiet=True)


def untar(data, dest, strip=None):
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


def collect(lab, rid, dest, nodes, clients):
    n = 0
    for name in clients:
        m = lab.client(name)
        rc, data = lab.run(m, fill(SCRIPTS2["collect_client"], rid=shlex.quote(rid)), timeout=900, binary=True)
        got = untar(data, os.path.join(dest, "client-" + name), strip=rid) if rc == 0 and data else 0
        n += got
        log("collect client %s: %d files" % (name, got))
    if nodes:
        for m in lab.nodes:
            # This run's node logs only: they were moved to old-logs/ when the nodes started.
            rc, data = lab.run(m, SCRIPTS["collect_node"], timeout=900, binary=True)
            got = untar(data, os.path.join(dest, "node%d" % int(m["id"]))) if rc == 0 and data else 0
            n += got
            log("collect node %d: %d files" % (int(m["id"]), got))
    return n


def finish(meta, dest, ok, t_start, note):
    meta.update(ok=ok, note=note, took_s=round(time.time() - t_start, 1), ended=time.strftime("%Y-%m-%dT%H:%M:%S%z"))
    with open(os.path.join(dest, "testplan-run.json"), "w", encoding="utf-8") as f:
        json.dump(meta, f, indent=1)
    if ok:
        open(os.path.join(dest, "DONE"), "w").close()
    log("%s: %s (%s, %.0f s)" % (meta["run_id"], "DONE" if ok else "FAILED", note, meta["took_s"]))
    return ok


def git(*a):
    try:
        return subprocess.run(["git", "-C", REPO] + list(a), capture_output=True, text=True, timeout=10).stdout.strip()
    except Exception:  # noqa: BLE001
        return ""


# ======================================================================== commands

def reps_of(t, args=None):
    """Runs of a test: --reps, else the test's own, else 3 for main and 2 for extra."""
    return (args.reps if args is not None and getattr(args, "reps", None) else None) or t.get("reps") or DEFAULT_REPS[t["tier"]]


def cmd_list(args):
    est = {1: 0, 2: 0}
    for tier, name in ((1, "main (run first)"), (2, "extra")):
        print("%s:" % name)
        for t in TESTS:
            if t["tier"] == tier:
                print("  %-20s %-3s x%d  %s" % (t["id"], t["kind"], reps_of(t, args), t["what"]))
    for t in TESTS:
        # Measured on the lab (Dec 4): about 40 s around a Phase 1 load, 90 s around a Phase 2 one.
        if t["kind"] == "e2e":
            one = 90
        elif t["kind"] == "p1":
            one = len(t["load"]["stages"].split(",")) * t["load"]["stage_secs"] + 40
        else:
            one = int((t.get("sim") or {}).get("secs", P2_BASE["secs"])) + 90
        est[t["tier"]] += one * reps_of(t, args)
    print("estimated time: main %.1f h, extra %.1f h, all %.1f h" % (est[1] / 3600, est[2] / 3600, (est[1] + est[2]) / 3600))


def cmd_check(lab, args):
    def script(m):
        bins = "node inject" if m["role"] == "node" else "simulator loadgen clockcheck peer"
        return fill(SCRIPTS2["version"], bins=bins) + "ulimit -Hn | sed 's/^/open-files hard limit /'\n"
    res = lab.par("build, commit and clock on all 6 PCs", lab.s["machines"], script, timeout=30)
    commits = {}
    for k, (rc, out) in sorted(res.items()):
        mo = re.search(r"commit (\S+) dirty=(\d+)", out or "")
        commits[k] = mo.group(1) if mo else "?"
        missing = re.findall(r"bin (\S+) MISSING", out or "")
        log("  %-9s commit %s%s%s" % (k, commits[k], " (uncommitted changes)" if mo and mo.group(2) != "0" else "",
                                     ("  MISSING: " + " ".join(missing)) if missing else ""))
    local = git("rev-parse", "--short", "HEAD")
    same = len(set(commits.values())) == 1
    log("same commit on all 6: %s%s; this PC: %s" % ("yes" if same else "NO", (" (" + list(commits.values())[0] + ")") if same else "", local))
    return 0 if same and lab.ok(res) else 1


def cmd_run(lab, args):
    tests = select(args.tests)
    os.makedirs(RESULTS, exist_ok=True)
    log("plan: %s, %s runs each%s" % (", ".join(t["id"] for t in tests), args.reps or "default",
                                       (", %d s per Phase 2 run" % args.secs) if args.secs else ""))
    if cmd_check(lab, args) != 0 and not args.force:
        log("not the same build everywhere (or a PC is missing a binary): fix it, or pass --force")
        return 1
    done = failed = 0
    for t in tests:
        reps = reps_of(t, args)
        for rep in range(args.first_rep, args.first_rep + reps):
            try:
                ok = run_once(lab, t, rep, args)
            except KeyboardInterrupt:
                log("interrupted: stopping the load")
                stop_load(lab)
                raise
            except Exception as e:  # noqa: BLE001
                log("%s-r%d: ERROR %s" % (t["id"], rep, e))
                stop_load(lab)
                ok = False
            done += ok
            failed += not ok
            if not ok and args.retry_failed:
                log("%s-r%d failed: running it once more" % (t["id"], rep))
                args.redo = True
                ok = run_once(lab, t, rep, args)
                args.redo = False
                done += ok
                failed -= ok
    stop_load(lab)
    log("plan finished: %d runs done, %d failed. Next: python3 scripts/lab/testplan.py analyze %s" % (done, failed, " ".join(args.tests)))
    return 0 if not failed else 1


def local_bin(name):
    for p in (os.path.join(REPO, "target", "release", name), os.path.join(REPO, "target", "release", name + ".exe")):
        if os.path.exists(p):
            return [p]
    return ["cargo", "run", "--quiet", "--release", "-p", "loadgen", "--bin", name, "--"]


def build_analysis_tools():
    """Phase 2 fixes (docs/phase2-fixes-after-run.md): build phase1 and phase2 from THIS checkout
    before every analysis. Dec 4: an old phase2 binary left on the control PC printed no
    client-workflow section, which looked like missing data."""
    r = subprocess.run(["cargo", "build", "--release", "-p", "loadgen", "--bin", "phase1", "--bin", "phase2"],
                       cwd=REPO, capture_output=True, text=True)
    if r.returncode != 0:
        sys.exit("cannot build the analysis tools (phase1, phase2) here:\n" + r.stderr[-2000:])
    print("analysis tools built from commit %s" % git("describe", "--always", "--dirty"))


# The e2e runs: every step of every run, with its time, from client-A/e2e/steps.csv.
E2E_TABLE = r"""
import csv, glob, os, sys
for r in sys.argv[1:]:
    name = os.path.basename(r)
    steps = glob.glob(os.path.join(r, "client-A", "e2e", "steps.csv"))
    out = glob.glob(os.path.join(r, "client-A", "e2e.out"))
    last = open(out[0], encoding="utf-8", errors="replace").read().strip().splitlines()[-1:] if out else []
    print("== %s: %s" % (name, last[0] if last else "no e2e.out"))
    if steps:
        for row in csv.DictReader(open(steps[0], encoding="utf-8")):
            print("   %-4s %2s. %-42s %6s-%6s s  %s" % (row["result"], row["step"], row["name"], row["start_s"],
                                                    row["end_s"], row["detail"][:160]))
    else:
        print("   (no steps.csv: a run from before the Phase 2 fixes)")
"""


def cmd_analyze(lab, args):
    tests = select(args.tests)
    outdir = os.path.join(RESULTS, "analysis")
    os.makedirs(outdir, exist_ok=True)
    build_analysis_tools()
    for t in tests:
        runs = sorted(d for d in (os.path.join(RESULTS, "%s-r%d" % (t["id"], r)) for r in range(1, 11))
                      if os.path.exists(os.path.join(d, "DONE")))
        if not runs:
            print("%s: no finished runs" % t["id"])
            continue
        cmds = []
        if t["kind"] == "p1":
            cmds.append(("phase1", local_bin("phase1") + runs))
            cmds.append(("Phase 1 feedback checks (N5 interrupted requests, N6 elections, N8 clocks, N12 peer copies)",
                         [sys.executable, os.path.join(HERE, "feedback_checks.py")] + runs))
        elif t["kind"] == "p2":
            cmds.append(("phase2", local_bin("phase2") + runs))
            cmds.append(("lease audit", [sys.executable, os.path.join(HERE, "lease_audit.py")] + runs))
            # Every run's directory numbers (register spread, presence convergence, rejoin catch-up).
            for run in runs:
                node_logs = [os.path.join(run, "node%d" % i, "logs") for i in (1, 2, 3)]
                cmds.append(("directory (%s)" % os.path.basename(run),
                             [sys.executable, os.path.join(REPO, "scripts", "directory_metrics.py")] + node_logs))
        else:
            cmds.append(("e2e steps", [sys.executable, "-c", E2E_TABLE] + runs))
        text = ["# %s: %s\n# runs: %s\n# analysed with commit %s\n" % (t["id"], t["what"], ", ".join(os.path.basename(r) for r in runs),
                                                                    git("describe", "--always", "--dirty"))]
        for title, cmd in cmds:
            r = subprocess.run(cmd, capture_output=True, text=True, cwd=REPO)
            text.append("## %s\n%s%s\n" % (title, r.stdout, ("\n[stderr]\n" + r.stderr[-3000:]) if r.returncode else ""))
        path = os.path.join(outdir, "%s.txt" % t["id"])
        with open(path, "w", encoding="utf-8") as f:
            f.write("\n".join(text))
        print("%s: %d runs -> %s" % (t["id"], len(runs), path))
    return 0


def cmd_stop(lab, args):
    stop_load(lab)
    lab.par("stop the 3 nodes", lab.nodes, lambda m: fill(SCRIPTS["node_stop"], id=m["id"]), timeout=30)
    if args.weed:
        lab.par("stop SeaweedFS", lab.nodes, lambda m: fill(SCRIPTS["weed_stop"], env=weed_env(lab)), timeout=30)
    return 0


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["list", "check", "run", "analyze", "stop"])
    ap.add_argument("tests", nargs="*", default=["main"], help="main, extra, all, or test IDs (default main)")
    ap.add_argument("--reps", type=int, help="runs per test (default: 3 for main, 2 for extra; the soak test 1)")
    ap.add_argument("--first-rep", type=int, default=1, help="first run number (e.g. 4 to add r4, r5, ...)")
    ap.add_argument("--secs", type=int, help="Phase 2 load length per run (default 180 s)")
    ap.add_argument("--redo", action="store_true", help="run again even if results/<run>/DONE exists")
    ap.add_argument("--retry-failed", action="store_true", help="run a failed run once more")
    ap.add_argument("--force", action="store_true", help="run even if the PCs are not on the same commit")
    ap.add_argument("--weed", action="store_true", help="stop: also stop SeaweedFS")
    ap.add_argument("--ips", help="N1,N2,N3,A,B,C (default: demo/settings.json)")
    ap.add_argument("--user", help="SSH user on the lab PCs (default: demo/settings.json)")
    ap.add_argument("--repo", help="the repo folder on the lab PCs (default: demo/settings.json, ~/Group3/RescueMesh)")
    args = ap.parse_args()
    if args.command == "list":
        return cmd_list(args)
    if args.command == "analyze":
        return cmd_analyze(None, args)  # reads results/ on this PC only: no lab needed
    lab = Lab(args)
    return {"check": cmd_check, "run": cmd_run, "analyze": cmd_analyze, "stop": cmd_stop}[args.command](lab, args)


if __name__ == "__main__":
    sys.exit(main() or 0)
