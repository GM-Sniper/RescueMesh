#!/usr/bin/env python3
"""Phase 2 end-to-end run on one machine (P1 leads the E2E; Build Plan "E2E: the master scenario").

Starts the 3 cloud nodes (config/nodes.e2e.toml: localhost, ports 50071-50073; in-memory storage) and 4 `peer` clients
(config/clients/), drives them through the whole Phase 2 story, checks each step and prints
PASS / FAIL per step. Everything goes to results/e2e-<time>/: every program's output, the peer
call logs (CSV), and summary.md.

    python scripts/e2e/phase2_e2e.py              # builds first, then runs (about 3 minutes)
    python scripts/e2e/phase2_e2e.py --no-build   # skip the build
    python scripts/e2e/phase2_e2e.py --out results/e2e-r1/e2e   # write into this folder

Logs (Phase 2 fixes, docs/phase2-fixes-after-run.md): summary.md and steps.csv (each step's result
and its start/end time since the run began), every program's output, the peers' call / lease /
offline logs, and node-logs/ (this run's rows of the 3 nodes' CSVs: elections, requests,
directory, sync, digests, faults), so every step can be checked against what each side logged.

The clients:
    10001 hospital      zone (2,2)  lends 1 ambulance   (resource 101)
    10002 clinic        zone (3,2)  lends 1 ambulance   (resource 201), further away
    10003 fire station  zone (2,2)  needs ambulances    (lends a fire truck)
    10004 shelter       zone (1,2)  needs ambulances

Steps:
    1  register           all 4 clients are listed on all 3 nodes
    2  discover           a requester's zone query finds both ambulance owners
    3  zone update        a client in the zone gets the incident summary pushed to its
                          zone's subscribers; a client in another zone does not
    4  request -> lease   the nearest owner grants (version 1); the holder uses it
    5  renew, release     version 2, then given back
    6  owner down         a silent owner is reported suspect (on every node), left a NEED note,
                          and the next owner grants instead
    7  offline note       the owner comes back: the note is handled first; its new epoch clears
                          the suspect label
    8  conflict           a holder goes offline and keeps using the lease while the owner takes it
                          back; on reconnect the note comes first and the use is IN_RECONCILIATION
    9  after a reconnect  a lease held across a reconnect can still be renewed and released,
                          and a release made offline reaches the owner (it really frees the resource)
    10 zone move          the new zone's epoch is on all 3 nodes
    11 node muted         a muted node does not block a client, and catches up after the mute
    12 clean exit         Deregister removes the client from every node at once
    13 crash              a killed client (no Deregister) is dropped after the 30 s lease
    14 incident           report to the cloud; with no cloud resources (--resource-count 0, the
                          final system) its plan names the hospital, which lends directly (#100, #101)
    15 owner refuses      a second incident is recommended the lent ambulance: the owner says
                          busy and the client falls back to a search (none left); resolve gives it back (#101)

Exit code 0 = every step passed.
"""

import csv
import glob
import argparse
import json
import os
import queue
import re
import socket
import subprocess
import sys
import threading
import time

REPO = os.path.abspath(os.path.join(os.path.dirname(__file__), "..", ".."))
EXE = ".exe" if os.name == "nt" else ""
CLUSTER = "config/nodes.e2e.toml"  # not nodes.toml: in the lab, port 50051 of client A is taken by another group
CLIENTS = {
    10001: "hospital.toml",
    10002: "clinic.toml",
    10003: "fire-station.toml",
    10004: "shelter.toml",
}
NAMES = {10001: "hospital", 10002: "clinic", 10003: "fire", 10004: "shelter"}


# ---------------------------------------------------------------- processes

class Peer:
    """One `peer` program: send a command, wait for a line that matches."""

    def __init__(self, client_id, run_dir):
        self.id = client_id
        self.name = NAMES[client_id]
        self.lines = []
        self.lock = threading.Lock()
        self.out = open(os.path.join(run_dir, f"peer-{client_id}.out"), "w", encoding="utf-8")
        exe = os.path.join(REPO, "target", "debug", "peer" + EXE)
        self.proc = subprocess.Popen(
            [exe, "--me", f"config/clients/{CLIENTS[client_id]}", "--cluster", CLUSTER,
             "--log-dir", run_dir, "--run-id", os.path.basename(run_dir)],
            cwd=REPO, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
            text=True, bufsize=1, encoding="utf-8")
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in iter(self.proc.stdout.readline, ""):
            line = line.rstrip()
            with self.lock:
                self.lines.append(line)
            self.out.write(line + "\n")
            self.out.flush()

    def mark(self):
        with self.lock:
            return len(self.lines)

    def wait_for(self, pattern, since, timeout):
        """The first line from `since` on that matches `pattern`, or None after `timeout` s."""
        rx = re.compile(pattern)
        end = time.time() + timeout
        while time.time() < end:
            with self.lock:
                for line in self.lines[since:]:
                    if rx.search(line):
                        return line
            time.sleep(0.05)
        return None

    def ask(self, command, pattern, timeout=10):
        since = self.mark()
        self.out.write(f">>> {command}\n")
        self.proc.stdin.write(command + "\n")
        self.proc.stdin.flush()
        return self.wait_for(pattern, since, timeout)

    def send(self, command):
        self.out.write(f">>> {command}\n")
        self.proc.stdin.write(command + "\n")
        self.proc.stdin.flush()

    def kill(self):
        if self.proc.poll() is None:
            self.proc.kill()


class DirTool:
    """scripts/lab/dirtool: asks ONE node at a time what it lists (client_id, epoch, suspect)."""

    def __init__(self, nodes, run_dir):
        exe = os.path.join(REPO, "scripts", "lab", "dirtool", "target", "debug", "dirtool" + EXE)
        spec = ",".join(f"{i}={a}" for i, a in nodes)
        self.proc = subprocess.Popen([exe, "--nodes", spec], cwd=REPO, stdin=subprocess.PIPE,
                                     stdout=subprocess.PIPE, stderr=open(os.path.join(run_dir, "dirtool.err"), "w"),
                                     text=True, bufsize=1, encoding="utf-8")
        self.answers = queue.Queue()
        threading.Thread(target=self._read, daemon=True).start()
        self.next_id = 0

    def _read(self):
        for line in iter(self.proc.stdout.readline, ""):
            try:
                self.answers.put(json.loads(line))
            except ValueError:
                pass

    def query(self, node):
        """{client_id: (epoch, suspect)} as this node lists it, or None if it did not answer."""
        self.next_id += 1
        rid = self.next_id
        self.proc.stdin.write(json.dumps({"id": rid, "op": "query", "node": node}) + "\n")
        self.proc.stdin.flush()
        end = time.time() + 10
        while time.time() < end:
            try:
                ans = self.answers.get(timeout=end - time.time())
            except queue.Empty:
                break
            if ans.get("id") == rid:
                if not ans.get("ok"):
                    return None
                return {c: (e, s) for c, e, s in ans.get("registrations", [])}
        return None

    def every_node(self, check, timeout, nodes=(1, 2, 3)):
        """Waits until `check(listing)` is true on every node; returns (ok, {node: listing})."""
        end = time.time() + timeout
        last = {}
        while True:
            last = {n: self.query(n) for n in nodes}
            if all(v is not None and check(v) for v in last.values()):
                return True, last
            if time.time() > end:
                return False, last
            time.sleep(0.5)

    def close(self):
        if self.proc.poll() is None:
            try:
                self.proc.stdin.write(json.dumps({"id": 0, "op": "quit"}) + "\n")
                self.proc.stdin.flush()
                self.proc.wait(timeout=3)
            except Exception:
                self.proc.kill()


def cluster_nodes():
    """[(id, addr)] from the e2e cluster file (CLUSTER)."""
    text = open(os.path.join(REPO, CLUSTER), encoding="utf-8").read()
    ids = [int(x) for x in re.findall(r"^\s*id\s*=\s*(\d+)", text, re.M)]
    addrs = re.findall(r'^\s*addr\s*=\s*"([^"]+)"', text, re.M)
    return list(zip(ids, addrs))[:3]


def port_free(addr):
    """True if a program here could listen on this port. The nodes listen on 0.0.0.0, so try that:
    a connect to the address alone missed a listener bound to the PC's own IP (another group's
    node on client A's IP:50051), and the nodes then failed with "Address already in use"."""
    _, port = addr.rsplit(":", 1)
    with socket.socket() as s:
        s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)  # as the nodes do: a closed port in TIME_WAIT is free
        try:
            s.bind(("0.0.0.0", int(port)))
            return True
        except OSError:
            return False


# ---------------------------------------------------------------- the run

class Run:
    def __init__(self, run_dir):
        self.dir = run_dir
        self.results = []
        self.t0 = time.time()
        self.last = self.t0  # the previous step's end: this step's start

    def step(self, number, name, ok, detail):
        now = time.time()
        self.results.append((number, name, ok, detail, self.last - self.t0, now - self.t0))
        self.last = now
        print(f"  {'PASS' if ok else 'FAIL'}  {number:>2}. {name} ({now - self.t0:6.1f} s): {detail}", flush=True)


def epoch_of(line):
    m = re.search(r"epoch=(\d+)", line or "")
    return int(m.group(1)) if m else None


def lease_of(line):
    m = re.search(r"lease=([0-9a-f-]+)", line or "")
    return m.group(1) if m else None


def scenario(run, p, dt):
    # 1. register
    ok, seen = dt.every_node(lambda v: all(c in v for c in CLIENTS), 15)
    run.step(1, "register", ok, "all 4 clients listed on nodes 1, 2, 3" if ok
             else f"listed: { {n: sorted(v) if v else v for n, v in seen.items()} }")

    # 2. discover
    line = p[10003].ask("query ambulance", r"^(FOUND|ERR)")
    ok = bool(line) and "10001@" in line and "10002@" in line
    run.step(2, "discover", ok, line or "no answer")

    # 3. zone update: the fire station (zone 2,2) subscribed at the hospital (same zone) when it
    #    registered; the hospital starts an incident summary (dissemination) to its zone's subscribers
    subs = p[10001].ask("status", r"^STATUS")
    since_fire, since_shelter = p[10003].mark(), p[10004].mark()
    pushed = p[10001].ask("incident fire in building A", r"^(PUSHED|ERR)")
    got = p[10003].wait_for(r"EVENT INCIDENT_SUMMARY from=10001 zone=\(2,2\)", since_fire, 5)
    other_zone = p[10004].wait_for(r"EVENT INCIDENT_SUMMARY", since_shelter, 2)
    ok = bool(subs) and "subscribers=[10003]" in subs and bool(pushed) and "to=[10003]" in pushed         and bool(got) and "fire in building A" in got and not other_zone
    run.step(3, "zone update", ok, f"{pushed} | fire station got it: {bool(got)} | shelter (other zone) got it: {bool(other_zone)}")

    # 4. request -> lease
    line = p[10003].ask("need ambulance 1 8", r"^(GRANTED|NONE|OFFLINE|ERR)", 15)
    ok = bool(line) and line.startswith("GRANTED") and "owner=10001" in line and " v1 " in line
    used = p[10003].ask("use", r"^(USED|REFUSED|ERR)")
    run.step(4, "request -> lease", ok and bool(used) and used.startswith("USED"),
             f"{line} | {used}")

    # 5. renew, release
    renewed = p[10003].ask("renew", r"^(RENEWED|STALE|REFUSED|SILENT|ERR)")
    since = p[10001].mark()
    released = p[10003].ask("release", r"^(RELEASED|SILENT|ERR|OFFLINE)")
    returned = p[10001].wait_for(r"EVENT RETURNED", since, 5)
    ok = bool(renewed) and renewed.startswith("RENEWED") and " v2 " in renewed \
        and bool(released) and released == f"RELEASED lease={lease_of(released)}" and bool(returned)
    run.step(5, "renew, release", ok, f"{renewed} | {released} | owner saw it returned: {bool(returned)}")

    # 6. owner down: the hospital is cut off; the shelter's request goes to the clinic instead
    p[10001].ask("disconnect", r"^DISCONNECTED")
    line = p[10004].ask("need ambulance 1 6", r"^(GRANTED|NONE|OFFLINE|ERR)", 20)
    granted_by_next = bool(line) and line.startswith("GRANTED") and "owner=10002" in line \
        and "10001:silent" in line
    suspect, seen = dt.every_node(lambda v: 10001 in v and v[10001][1], 10)
    run.step(6, "owner down -> next owner", granted_by_next and suspect,
             f"{line} | 10001 suspect on every node: {suspect}")

    # 7. offline note: the hospital comes back, handles the NEED note first; its new epoch
    #    clears the suspect label
    since = p[10001].mark()
    p[10001].send("reconnect")
    note = p[10001].wait_for(r"EVENT NOTE NOTE_KIND_NEED_RESOURCE from=10004", since, 15)
    back = p[10001].wait_for(r"EVENT RECONNECTED", since, 15)
    first = bool(note) and bool(back) and p[10001].lines.index(note, since) < p[10001].lines.index(back, since)
    cleared, seen = dt.every_node(lambda v: 10001 in v and not v[10001][1], 15)
    run.step(7, "offline note, suspect cleared", first and cleared,
             f"note handled before the reconnect finished: {first} | suspect cleared on every node: {cleared}")
    p[10004].ask("release", r"^(RELEASED|ERR|SILENT)")

    # 8. conflict
    line = p[10003].ask("need ambulance 1 8", r"^(GRANTED|NONE|OFFLINE|ERR)", 15)
    got = bool(line) and line.startswith("GRANTED") and "owner=10001" in line
    p[10003].ask("disconnect", r"^DISCONNECTED")
    offline_use = p[10003].ask("use", r"^(USED|REFUSED|ERR)")
    revoked = p[10001].ask("revoke", r"^(REVOKED|ERR)")
    since = p[10003].mark()
    p[10003].send("reconnect")
    note = p[10003].wait_for(r"EVENT NOTE NOTE_KIND_RETURN_RESOURCE from=10001", since, 15)
    verdict = p[10003].wait_for(r"EVENT CHECK .*IN_RECONCILIATION", since, 15)
    ok = got and bool(offline_use) and "offline=logged" in offline_use and bool(revoked) \
        and revoked.startswith("REVOKED") and bool(note) and bool(verdict) \
        and p[10003].lines.index(note, since) < p[10003].lines.index(verdict, since)
    run.step(8, "conflict -> IN_RECONCILIATION", ok, verdict or f"grant={got} use={offline_use} revoke={revoked} note={bool(note)}")

    # 9. after a reconnect: P3's check asks the owner with a Renew, which moves the lease's
    #    version; the holder must carry on with the new version (#82 review)
    line = p[10003].ask("need ambulance 1 8", r"^(GRANTED|NONE|OFFLINE|ERR)", 15)
    held = bool(line) and line.startswith("GRANTED")
    since = p[10003].mark()
    p[10003].ask("disconnect", r"^DISCONNECTED")
    p[10003].send("reconnect")
    back = p[10003].wait_for(r"EVENT RECONNECTED", since, 15)
    time.sleep(1)  # the check finishes after the RECONNECTED line
    renewed = p[10003].ask("renew", r"^(RENEWED|STALE|REFUSED|SILENT|ERR)")
    since = p[10001].mark()
    released = p[10003].ask("release", r"^(RELEASED|SILENT|ERR|OFFLINE)")
    returned = p[10001].wait_for(r"EVENT RETURNED", since, 5)
    online_ok = held and bool(back) and bool(renewed) and renewed.startswith("RENEWED")         and bool(released) and "STALE" not in released and bool(returned)
    # ... and a release made while offline
    line = p[10003].ask("need ambulance 1 8", r"^(GRANTED|NONE|OFFLINE|ERR)", 15)
    p[10003].ask("disconnect", r"^DISCONNECTED")
    offline_release = p[10003].ask("release", r"^(RELEASED|ERR)")
    since_owner, since = p[10001].mark(), p[10003].mark()
    p[10003].send("reconnect")
    sent = p[10003].wait_for(r"EVENT RELEASE_SENT", since, 15)
    returned_later = p[10001].wait_for(r"EVENT RETURNED", since_owner, 10)
    lent = p[10001].ask("status", r"^STATUS")
    offline_ok = bool(line) and line.startswith("GRANTED") and bool(offline_release)         and "offline=logged" in offline_release and bool(sent) and bool(returned_later)         and bool(lent) and "lent=[]" in lent
    run.step(9, "after a reconnect: renew, release", online_ok and offline_ok,
             f"renew={renewed} | release={released} | owner got it back: {bool(returned)} | "
             f"offline release reached the owner: {bool(returned_later)} | owner {lent}")

    # 10. zone move
    moved = p[10004].ask("move 4 4", r"^MOVED", 10)
    e = epoch_of(moved)
    ok, seen = dt.every_node(lambda v: 10004 in v and v[10004][0] == e, 10)
    run.step(10, "zone move", bool(e) and ok, f"{moved} | new epoch on every node: {ok}")

    # 11. node muted: node 1 silent for 8 s; the client's move is done at the first OK from the
    #    others, and node 1 catches up after the mute (background resend or the next heartbeat)
    inject = subprocess.run([os.path.join(REPO, "target", "debug", "inject" + EXE), "--node", "1", "--duration", "8s",
                             "--config", CLUSTER], cwd=REPO, capture_output=True, text=True, timeout=20)
    t0 = time.time()
    moved = p[10004].ask("move 0 0", r"^MOVED", 10)
    took = time.time() - t0
    e = epoch_of(moved)
    not_blocked = bool(e) and took < 3
    caught_up, seen = dt.every_node(lambda v: 10004 in v and v[10004][0] == e, 40)
    run.step(11, "node muted", inject.returncode == 0 and not_blocked and caught_up,
             f"inject rc={inject.returncode} | move answered in {took:.1f} s | node 1 caught up: {caught_up}")

    # 12. clean exit
    gone_line = p[10002].ask("quit", r"^(DEREGISTERED|ERR)", 10)
    gone, seen = dt.every_node(lambda v: 10002 not in v, 5)
    run.step(12, "clean exit (Deregister)", bool(gone_line) and gone_line == "DEREGISTERED" and gone,
             f"{gone_line} | removed from every node: {gone}")

    # 13. crash: kill the shelter without a Deregister; the 30 s lease runs out
    t0 = time.time()
    p[10004].kill()
    dropped, seen = dt.every_node(lambda v: 10004 not in v, 50)
    run.step(13, "crash -> lease expiry", dropped, f"dropped from every node after {time.time() - t0:.0f} s")

    # 14. the spec's workflow (#100, #101): report to the cloud, get its plan, ask the owner it
    # names, tell the zone. The nodes hold no resources of their own, so the plan can only name
    # a client's offer: the hospital's ambulance (the clinic left in step 12).
    line = p[10003].ask("incident medical 3", r"^(INCIDENT|OFFLINE|ERR)", 30)
    lent = "10001/101->10001/101:lease=" in (line or "")
    ok = bool(line) and "via=cloud" in line and lent and ":fallback" not in line and "PUSHED" in line
    run.step(14, "incident -> plan names the owner -> owner lends", ok, line)
    first = re.search(r"INCIDENT id=(\d+)", line or "")

    # 15. the recommended owner refuses: the ambulance is still lent, the cloud recommends it
    # again (the owner's lease decides, not the plan), the hospital says busy, and the client
    # falls back to a search, which finds no other ambulance ("->none"; ":fallback" would mark
    # a grant from another owner). Then both are resolved, and the first one's lease goes back
    # to the hospital.
    since = p[10001].mark()
    again = p[10003].ask("incident medical 3", r"^(INCIDENT|OFFLINE|ERR)", 30)
    said_busy = p[10001].wait_for(r"EVENT REFUSED resource=101 to=10003", since, 5)
    refused = bool(again) and "via=cloud" in again and "10001/101->none" in again and bool(said_busy)
    second = re.search(r"INCIDENT id=(\d+)", again or "")
    if second:
        p[10003].ask(f"resolve {second.group(1)}", r"^(RESOLVED|OFFLINE|ERR)", 30)
    since = p[10001].mark()
    done = p[10003].ask(f"resolve {first.group(1)}", r"^(RESOLVED|OFFLINE|ERR)", 30) if first else None
    returned = p[10001].wait_for(r"EVENT RETURNED", since, 5)
    back = bool(done) and done.startswith("RESOLVED") and "released=1" in done and bool(returned)
    run.step(15, "owner refuses -> fallback; resolve returns the lease", refused and back,
             f"{again} | owner said busy: {bool(said_busy)} | {done} | owner got it back: {bool(returned)}")


def copy_node_logs(run_id, dest):
    """This run's rows of the nodes' CSV logs (logs/*-node<N>.csv, the rows whose run_id is
    this run's), so the run folder holds what each node saw. Files without run_id are skipped."""
    os.makedirs(dest, exist_ok=True)
    for path in sorted(glob.glob(os.path.join(REPO, "logs", "*-node[0-9]*.csv"))):
        with open(path, newline="", encoding="utf-8", errors="replace") as f:
            rows = list(csv.reader(f))
        if not rows or "run_id" not in rows[0]:
            continue
        i = rows[0].index("run_id")
        mine = [r for r in rows[1:] if len(r) > i and r[i] == run_id]
        if mine:
            with open(os.path.join(dest, os.path.basename(path)), "w", newline="", encoding="utf-8") as f:
                csv.writer(f).writerows([rows[0]] + mine)


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    ap.add_argument("--no-build", action="store_true", help="skip cargo build")
    ap.add_argument("--out", help="the run folder (default: results/e2e-<time>)")
    args = ap.parse_args()

    stamp = time.strftime("%Y%m%d-%H%M%S")
    run_dir = os.path.abspath(args.out) if args.out else os.path.join(REPO, "results", f"e2e-{stamp}")
    os.makedirs(run_dir, exist_ok=True)
    print(f"Phase 2 E2E run, results in {run_dir}", flush=True)

    if not args.no_build:
        print("building node, peer, inject and dirtool ...", flush=True)
        for cmd in (["cargo", "build", "-p", "node", "-p", "client", "-p", "injector", "--bins"],
                    ["cargo", "build", "--manifest-path", "scripts/lab/dirtool/Cargo.toml"]):
            if subprocess.run(cmd, cwd=REPO).returncode != 0:
                sys.exit("build failed")

    nodes = cluster_nodes()
    busy = [a for _, a in nodes] + [f"127.0.0.1:{60000 + (c - 10000)}" for c in CLIENTS]
    busy = [a for a in busy if not port_free(a)]
    if busy:
        sys.exit(f"these ports are already in use (another run still going?): {busy}. Stop those programs first.")

    started = []
    peers = {}
    dt = None
    run = Run(run_dir)
    try:
        for i, _ in nodes:
            out = open(os.path.join(run_dir, f"node{i}.out"), "w", encoding="utf-8")
            started.append(subprocess.Popen([os.path.join(REPO, "target", "debug", "node" + EXE), "--id", str(i),
                                             "--config", CLUSTER, "--resource-count", "0", "--run-id", os.path.basename(run_dir)],
                                            cwd=REPO, stdout=out, stderr=subprocess.STDOUT))
        dt = DirTool(nodes, run_dir)
        ready, _ = dt.every_node(lambda v: True, 30)
        if not ready:
            sys.exit("the nodes did not start answering within 30 s (see node*.out)")
        for c in CLIENTS:
            peers[c] = Peer(c, run_dir)
            if not peers[c].wait_for(r"^READY", 0, 20):
                sys.exit(f"client {c} did not register (see peer-{c}.out)")
        print("3 nodes and 4 clients up; running the steps", flush=True)
        scenario(run, peers, dt)
    finally:
        for p in peers.values():
            if p.proc.poll() is None:
                try:
                    p.send("quit")
                except OSError:
                    pass
        time.sleep(2)
        for p in peers.values():
            p.kill()
        if dt:
            dt.close()
        for s in started:
            if s.poll() is None:
                s.kill()

    copy_node_logs(os.path.basename(run_dir), os.path.join(run_dir, "node-logs"))
    with open(os.path.join(run_dir, "steps.csv"), "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["step", "name", "result", "start_s", "end_s", "detail"])
        for n, name, ok, d, t1, t2 in run.results:
            w.writerow([n, name, "PASS" if ok else "FAIL", f"{t1:.2f}", f"{t2:.2f}", d])
    passed = sum(1 for r in run.results if r[2])
    commit = subprocess.run(["git", "describe", "--always", "--dirty"], cwd=REPO, capture_output=True, text=True).stdout.strip()
    lines = [f"# Phase 2 E2E run {stamp}", "", f"Commit: {commit}. {passed} of {len(run.results)} steps passed "
             f"in {time.time() - run.t0:.1f} s.", "",
             "| # | Step | Result | Time (s) | Detail |", "|---|---|---|---|---|"]
    lines += [f"| {n} | {name} | {'PASS' if ok else 'FAIL'} | {t1:.1f}-{t2:.1f} | {d.replace('|', '/')} |"
              for n, name, ok, d, t1, t2 in run.results]
    open(os.path.join(run_dir, "summary.md"), "w", encoding="utf-8").write("\n".join(lines) + "\n")
    print(f"\n{passed} of {len(run.results)} steps passed. Summary: {os.path.join(run_dir, 'summary.md')}", flush=True)
    sys.exit(0 if passed == len(run.results) and run.results else 1)


if __name__ == "__main__":
    main()
