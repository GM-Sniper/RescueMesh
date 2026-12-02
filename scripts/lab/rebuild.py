#!/usr/bin/env python3
"""Rebuild: one RescueMesh node is hard-killed and restarted. How long until all 3 directories agree?

Needs the memory-first directory and its sync (p4/directory, D-17 to D-19 and D-23) in the nodes and
scripts/lab/dirtool built.

Per repeat:
  1. 300 fake clients register and heartbeat (P1's Presence client in dirtool); wait until all 3
     digests match.
  2. The node on [rebuild] victim is SIGKILLed (its node_kill command, over SSH or by you).
  3. While it is down: 20 new clients register and 10 of the 300 deregister, so the rebuild has
     real differences to fix. Then --down-s more.
  4. The digests of all 3 nodes are read every --poll-s (100 ms), each node on its own, starting
     BEFORE the node is started again (its node_start command). Recorded, on this PC's clock:
       time_to_match_s             start command returned (ssh) or your Enter (manual) -> all 3 match
       time_to_match_from_answer_s the restarted node's first answer of any kind (its gRPC is up,
                                   even if not ready) -> all 3 match. Machine-measured in both modes;
                                   in manual mode the first figure starts late by your reaction time
       boot_s                      start command -> first answer
  5. Clean-up: the remaining clients deregister.

Digest: each node's DirectorySync.Digest (D-23) when dirtool is built with it and the node has it;
otherwise dirtool hashes that node's Query answer. The source is recorded with every poll.
Raw: digests.jsonl (every poll), registers.jsonl, events.jsonl.

  python3 scripts/lab/rebuild.py
"""

import argparse
import concurrent.futures as cf
import os
import sys
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lablib as L  # noqa: E402


def digests(dt, lab, pool):
    futs = {p.node_id: pool.submit(dt.call, "digest", node=p.node_id) for p in lab.cloud}
    return {n: f.result() for n, f in futs.items()}


def matched(ds):
    """All 3 answered, none is still rebuilding (ready=false, node digests only), same source and digest."""
    return (all(d.get("ok") and d.get("ready", True) for d in ds.values())
            and len({(d.get("source"), d.get("digest")) for d in ds.values()}) == 1)


def poll_row(run, rep, phase, tp, t_ref, ds):
    run.row("digests.jsonl", {"repeat": rep, "phase": phase, "t": round(tp, 3), "since_ref_s": round(tp - t_ref, 3),
                              "nodes": {str(n): {k: d.get(k) for k in ("ok", "ready", "reachable", "source", "digest",
                                                                        "count", "tombstones", "ms", "error")}
                                        for n, d in ds.items()}})


def wait_match(dt, lab, pool, max_s, poll_s, run, rep, phase):
    t0 = time.time()
    while time.time() - t0 < max_s:
        tp = time.time()
        ds = digests(dt, lab, pool)
        poll_row(run, rep, phase, tp, t0, ds)
        if matched(ds):
            return tp, ds
        time.sleep(max(0.0, tp + poll_s - time.time()))
    return None, None


class Poller(threading.Thread):
    """Reads all 3 digests every poll_s until they match after the victim answered again."""

    def __init__(self, dt, lab, pool, victim, a, run, rep):
        super().__init__(daemon=True)
        self.dt, self.lab, self.pool, self.victim, self.a, self.out, self.rep = dt, lab, pool, victim, a, run, rep
        self.t_first_answer = self.t_match = self.ds = None
        self.t_start = time.time()
        self.stop = threading.Event()

    def run(self):
        while not self.stop.is_set() and time.time() - self.t_start < self.a.max_wait_s:
            tp = time.time()
            ds = digests(self.dt, self.lab, self.pool)
            t_done = time.time()  # all 3 answers are in: the moment a match is known
            poll_row(self.out, self.rep, "around_restart", tp, self.t_start, ds)
            v = ds[self.victim.node_id]
            if self.t_first_answer is None and (v.get("ok") or v.get("reachable")):
                self.t_first_answer = min(t_done, tp + (v.get("ms") or 0) / 1000.0)  # when its answer arrived
            if self.t_first_answer is not None and matched(ds):
                self.t_match, self.ds = t_done, ds
                return
            time.sleep(max(0.0, tp + self.a.poll_s - time.time()))


def batch(dt, run, rep, op, ids, label):
    t0 = time.time()
    ans = dt.call(op, ids=ids)
    for r in ans.get("results", []):
        run.row("registers.jsonl", dict(r, repeat=rep, op=op, batch=label))
    run.event(op, repeat=rep, batch=label, clients=len(ids), failed=ans.get("failed"),
              seconds=round(time.time() - t0, 2), error=ans.get("error"))
    return ans


def one_repeat(lab, a, run, dt, rep, victim, pool):
    base = a.first_client_id + (rep - 1) * 1000
    ids = list(range(base, base + a.clients))
    new = list(range(base + a.clients, base + a.clients + a.new_clients))
    gone = ids[:a.deregister]
    res = {"repeat": rep, "victim": victim.name, "ids": [base, base + a.clients + a.new_clients - 1]}

    r = batch(dt, run, rep, "register", ids, "initial")
    res["register_initial_failed"] = r.get("failed")
    t_pre, ds = wait_match(dt, lab, pool, a.max_wait_s, 0.5, run, rep, "before_kill")
    if t_pre is None:
        raise SystemExit("the 3 digests did not match within %.0f s before the kill; see digests.jsonl" % a.max_wait_s)
    res["digest_before"] = {str(n): d.get("digest") for n, d in ds.items()}
    res["digest_source"] = next(iter(ds.values())).get("source")

    k = L.run_on(victim, "SIGKILL the RescueMesh node", victim.node_kill, run)
    t_kill = k["t1"]
    # Make sure it is really down before changing the directory.
    for _ in range(50):
        if not dt.call("query", node=victim.node_id).get("ok"):
            break
        time.sleep(0.2)
    else:
        raise SystemExit("node %s still answers after the kill command" % victim.name)
    run.event("victim_down", repeat=rep, pc=victim.name, since_kill_s=round(time.time() - t_kill, 2))

    r1 = batch(dt, run, rep, "register", new, "while_down")
    r2 = batch(dt, run, rep, "deregister", gone, "while_down")
    res["register_while_down_failed"] = r1.get("failed")
    res["deregister_while_down_failed"] = r2.get("failed")
    time.sleep(a.down_s)

    poller = Poller(dt, lab, pool, victim, a, run, rep)
    poller.start()
    s = L.run_on(victim, "start the RescueMesh node again", victim.node_start, run)
    t_restart = s["t1"]
    poller.join()
    res["down_s"] = round(t_restart - t_kill, 2)
    rnd = lambda x: round(x, 3) if x is not None else None
    tm, tf = poller.t_match, poller.t_first_answer
    res["time_to_match_s"] = rnd(tm - t_restart) if tm else None
    res["time_to_match_from_answer_s"] = rnd(tm - tf) if tm and tf else None
    res["boot_s"] = rnd(tf - t_restart) if tf else None
    res["restart_mode"] = victim.mode
    if poller.ds:
        res["digest_after"] = next(iter(poller.ds.values())).get("digest")
        res["digest_source_after"] = next(iter(poller.ds.values())).get("source")
    q = dt.call("query", node=victim.node_id)
    res["victim_count_after"] = q.get("count")
    res["expected_count"] = a.clients + a.new_clients - a.deregister
    run.event("rebuilt", repeat=rep, time_to_match_s=res["time_to_match_s"],
              time_to_match_from_answer_s=res["time_to_match_from_answer_s"], boot_s=res["boot_s"],
              victim_count=q.get("count"),
              expected=res["expected_count"])

    batch(dt, run, rep, "deregister", sorted(set(ids + new) - set(gone)), "cleanup")
    time.sleep(a.gap_s)
    return res


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    L.common_args(ap)
    ap.add_argument("--victim", help="override [rebuild] victim (a cloud PC name)")
    ap.add_argument("--clients", type=int, default=300, help="clients registered before the kill (default 300)")
    ap.add_argument("--new-clients", type=int, default=20, help="clients registered while the node is down (default 20)")
    ap.add_argument("--deregister", type=int, default=10, help="clients deregistered while the node is down (default 10)")
    ap.add_argument("--first-client-id", type=int, default=700000,
                    help="client ids start here; each repeat uses the next 1000 (default 700000)")
    ap.add_argument("--down-s", type=float, default=5.0, help="extra seconds down after those changes (default 5)")
    ap.add_argument("--poll-s", type=float, default=0.1, help="digest poll interval after the restart (default 0.1)")
    ap.add_argument("--max-wait-s", type=float, default=180.0, help="give up waiting for a match after this (default 180)")
    ap.add_argument("--gap-s", type=float, default=10.0, help="pause between repeats (default 10)")
    ap.add_argument("--call-timeout-ms", type=int, default=1000, help="Presence per-node call timeout (default 1000)")
    a = ap.parse_args()
    lab = L.Lab(a.config)
    victim = lab.pc(a.victim or lab.section("rebuild").get("victim", "PC3"))
    if victim.role != "cloud" or not victim.node_kill or not victim.node_start:
        raise SystemExit("victim %s needs role cloud, node_kill and node_start in the config" % victim.name)
    run = L.Run("rebuild", a, lab)
    run.event("plan", victim=victim.name, clients=a.clients, new=a.new_clients, deregister=a.deregister,
              repeats=a.repeats)
    L.confirm_start(a, "Rebuild: %d clients, SIGKILL %s's node, +%d / -%d clients while down, restart, time "
                       "until the 3 digests match; %d repeat(s)." % (a.clients, victim.name, a.new_clients,
                                                                     a.deregister, a.repeats))
    dt = L.DirTool(lab, run, a.call_timeout_ms)
    reps = []
    try:
        with cf.ThreadPoolExecutor(max_workers=3) as pool:
            for rep in range(1, a.repeats + 1):
                run.event("repeat_start", repeat=rep)
                reps.append(one_repeat(lab, a, run, dt, rep, victim, pool))
    finally:
        dt.close()
    agg = {k: L.describe([r.get(k) for r in reps])
           for k in ("time_to_match_s", "time_to_match_from_answer_s", "boot_s", "down_s")}
    md = ["# Rebuild: %s" % run.run_id, "",
          "%d clients; %s's node SIGKILLed; +%d / -%d clients while down; digests polled every %d ms after the "
          "restart. %d repeat(s)." % (a.clients, victim.name, a.new_clients, a.deregister, int(a.poll_s * 1000), len(reps)), "",
          "| repeat | digest source | down s | restart via | time to match s | from first answer s | boot s | victim count after / expected |",
          "|---|---|---|---|---|---|---|---|"]
    for r in reps:
        md.append("| %d | %s | %s | %s | %s | %s | %s | %s / %s |" % (
            r["repeat"], r.get("digest_source_after"), r["down_s"], r["restart_mode"], r["time_to_match_s"],
            r["time_to_match_from_answer_s"], r["boot_s"], r["victim_count_after"], r["expected_count"]))
    md += ["", "- time until all 3 digests match, from the restart: %s" % L.fmt_desc(agg["time_to_match_s"], " s"),
           "- the same, from the restarted node's first answer: %s" % L.fmt_desc(agg["time_to_match_from_answer_s"], " s")]
    if victim.mode == "manual":
        md.append("- restart was manual: 'from the restart' starts at your Enter (late by your reaction time; "
                  "can be 0 or negative); use 'from first answer'")
    run.finish({"test": "rebuild", "run_id": run.run_id, "victim": victim.name, "repeats": len(reps),
                "results": agg, "per_repeat": reps}, "\n".join(md) + "\n")


if __name__ == "__main__":
    main()
