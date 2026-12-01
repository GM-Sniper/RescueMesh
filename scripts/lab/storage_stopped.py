#!/usr/bin/env python3
"""Storage stopped: with SeaweedFS killed on all 3 PCs, do Queries and new Registrations still work?

Needs the memory-first directory (p4/directory, D-17/D-18) in the nodes and scripts/lab/dirtool built.

Per repeat:
  1. 50 fake clients register (P1's Presence client in dirtool: Register to all 3 nodes, then a
     heartbeat every 10 s) and are seen by every node's Query. Then --backup-settle-s for the backup.
  2. SeaweedFS is SIGKILLed on all 3 cloud PCs at once (SSH, or one manual prompt).
  3. During the outage: 50 NEW clients register, then every --query-every-s for --outage-s each
     node is queried on its own. "Works" = every Register returned OK AND every Query returned OK
     with all 100 clients.
  4. SeaweedFS is started on all 3 PCs. Backup catch-up: every --poll-s the stored record of each
     of the 100 clients (directory/<id> in the app bucket, read through a gateway) is compared with
     the nodes' memory (each node's Query): same epoch and suspect flag on all 3 nodes. Pass =
     match within --catchup-limit-s of the gateways answering again.
  5. The 100 clients deregister (clean exit).

Read-only on the app bucket: nothing in it is ever deleted by this script.
Raw: registers.jsonl, queries.jsonl, catchup.jsonl, events.jsonl.

  python3 scripts/lab/storage_stopped.py
"""

import argparse
import concurrent.futures as cf
import json
import os
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lablib as L  # noqa: E402


def register(dt, run, rep, ids, label):
    t0 = time.time()
    ans = dt.call("register", ids=ids)
    for r in ans.get("results", []):
        run.row("registers.jsonl", dict(r, repeat=rep, batch=label))
    run.event("register", repeat=rep, batch=label, clients=len(ids), failed=ans.get("failed"),
              ok=ans.get("ok"), seconds=round(time.time() - t0, 2), error=ans.get("error"))
    return ans


def query_all(dt, lab, pool):
    futs = {p.node_id: pool.submit(dt.call, "query", node=p.node_id) for p in lab.cloud}
    return {n: f.result() for n, f in futs.items()}


def wait_seen(dt, lab, pool, ids, max_s):
    want = set(ids)
    t0 = time.time()
    while time.time() - t0 < max_s:
        q = query_all(dt, lab, pool)
        if all(a.get("ok") and want <= {r[0] for r in a["registrations"]} for a in q.values()):
            return round(time.time() - t0, 2)
        time.sleep(1)
    return None


def stored_records(lab, ids, pool):
    """{id: (epoch, suspect) or None} from directory/<id> in the app bucket, via the first gateway up."""
    gw = next((p.gateway for p in lab.cloud if L.gateway_up(p.gateway)), None)
    if gw is None:
        return None

    def one(cid):
        st, data, _, err = L.http_call("%s/%s/directory/%d" % (gw, lab.app_bucket, cid), timeout=5)
        if st != 200:
            return cid, None
        try:
            j = json.loads(data)
        except ValueError:
            return cid, None
        return cid, (j.get("epoch"), bool(j.get("suspect")))

    return dict(pool.map(one, ids))


def one_repeat(lab, a, run, dt, rep, pool):
    base = a.first_client_id + (rep - 1) * 1000
    ids_a = list(range(base, base + a.clients))
    ids_b = list(range(base + a.clients, base + 2 * a.clients))
    everyone = set(ids_a + ids_b)
    res = {"repeat": rep, "ids": [base, base + 2 * a.clients - 1]}

    if L.wait_gateways([p.gateway for p in lab.cloud], up=True, max_s=120) is None:
        raise SystemExit("not all 3 gateways answer: start SeaweedFS on every cloud PC first")
    ra = register(dt, run, rep, ids_a, "before")
    res["register_before_failed"] = ra.get("failed")
    res["seen_before_s"] = wait_seen(dt, lab, pool, ids_a, 30)
    run.event("seen_before", repeat=rep, seconds=res["seen_before_s"])
    time.sleep(a.backup_settle_s)

    L.kill_weed(lab.cloud, run, "storage-stopped test, all 3 PCs")
    res["gateways_down_after_s"] = L.wait_gateways([p.gateway for p in lab.cloud], up=False, max_s=60)
    t_out = time.time()
    run.event("storage_down", repeat=rep, waited_s=res["gateways_down_after_s"])
    if res["gateways_down_after_s"] is None:
        raise SystemExit("a gateway still answers 60 s after the kill: the kill did not work")

    rb = register(dt, run, rep, ids_b, "during_outage")
    res["register_during_failed"] = rb.get("failed")
    res["register_during_ms_max"] = max((r.get("ms", 0) for r in rb.get("results", [])), default=None)
    queries = failed = incomplete = 0
    t_end = time.time() + a.outage_s
    while time.time() < t_end:
        t0 = time.time()
        q = query_all(dt, lab, pool)
        for n, ans in q.items():
            got = {r[0] for r in ans.get("registrations", [])} if ans.get("ok") else set()
            missing = sorted(everyone - got)
            queries += 1
            failed += not ans.get("ok")
            incomplete += bool(ans.get("ok") and missing)
            run.row("queries.jsonl", {"repeat": rep, "t": round(t0, 3), "since_outage_s": round(t0 - t_out, 2),
                                      "node": n, "ok": ans.get("ok"), "ms": ans.get("ms"), "count": ans.get("count"),
                                      "missing": missing[:20], "missing_n": len(missing), "error": ans.get("error")})
        time.sleep(max(0.0, t0 + a.query_every_s - time.time()))
    res.update(queries=queries, queries_failed=failed, queries_incomplete=incomplete)
    res["works"] = (res["register_during_failed"] == 0 and failed == 0 and incomplete == 0)
    res["heartbeats"] = dt.call("hb_stats")
    run.event("outage_done", repeat=rep, queries=queries, failed=failed, incomplete=incomplete, works=res["works"])

    start = L.start_weed(lab.cloud, lab, run, "after storage-stopped outage")
    up = L.wait_gateways([p.gateway for p in lab.cloud], up=True, max_s=300)
    if up is None:
        raise SystemExit("the gateways do not all answer 300 s after the start")
    t_up = time.time()
    res["storage_down_s"] = round(t_up - t_out, 2)
    run.event("storage_up", repeat=rep, waited_s=up, start_commands={k: v.get("rc") for k, v in start.items()})

    ids = sorted(everyone)
    match_s = None
    t_stop = t_up + a.catchup_max_s
    while time.time() < t_stop:
        t0 = time.time()
        stored = stored_records(lab, ids, pool)
        q = query_all(dt, lab, pool)
        mem = {}
        ok_nodes = all(ans.get("ok") for ans in q.values())
        for n, ans in q.items():
            mem[n] = {r[0]: (r[1], bool(r[2])) for r in ans.get("registrations", [])} if ans.get("ok") else {}
        diff = []
        for cid in ids:
            s = stored.get(cid) if stored else None
            ms = {n: m.get(cid) for n, m in mem.items()}
            if s is None or any(v != s for v in ms.values()):
                diff.append(cid)
        run.row("catchup.jsonl", {"repeat": rep, "t": round(t0, 3), "since_up_s": round(t0 - t_up, 2),
                                  "nodes_ok": ok_nodes, "stored_missing": sum(1 for c in ids if not stored or stored.get(c) is None),
                                  "differ": len(diff), "differ_ids": diff[:20]})
        if ok_nodes and not diff:
            match_s = round(t0 - t_up, 2)
            break
        time.sleep(max(0.0, t0 + a.poll_s - time.time()))
    res["catchup_s"] = match_s
    res["catchup_pass"] = match_s is not None and match_s <= a.catchup_limit_s
    run.event("catchup", repeat=rep, seconds=match_s, passed=res["catchup_pass"])

    d = dt.call("deregister", ids=ids)
    res["deregister_failed"] = d.get("failed")
    time.sleep(a.gap_s)
    return res


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    L.common_args(ap)
    ap.add_argument("--clients", type=int, default=50, help="clients before the outage, and new ones during it (default 50)")
    ap.add_argument("--first-client-id", type=int, default=600000,
                    help="client ids start here; each repeat uses the next 1000 (default 600000)")
    ap.add_argument("--outage-s", type=float, default=60.0, help="how long to query during the outage (default 60)")
    ap.add_argument("--query-every-s", type=float, default=1.0, help="query interval (default 1)")
    ap.add_argument("--backup-settle-s", type=float, default=10.0, help="wait before the kill, for the backup (default 10)")
    ap.add_argument("--catchup-limit-s", type=float, default=30.0, help="backup must match within this (default 30)")
    ap.add_argument("--catchup-max-s", type=float, default=180.0, help="stop polling after this (default 180)")
    ap.add_argument("--poll-s", type=float, default=1.0, help="catch-up poll interval (default 1)")
    ap.add_argument("--gap-s", type=float, default=10.0, help="pause between repeats (default 10)")
    ap.add_argument("--call-timeout-ms", type=int, default=1000, help="Presence per-node call timeout (default 1000)")
    a = ap.parse_args()
    lab = L.Lab(a.config)
    run = L.Run("storage", a, lab)
    run.event("plan", clients=a.clients, outage_s=a.outage_s, repeats=a.repeats, app_bucket=lab.app_bucket)
    L.confirm_start(a, "Storage stopped: %d clients, SIGKILL SeaweedFS on all 3 PCs, %d new clients and a Query "
                       "every %.0f s for %.0f s, then restart; %d repeat(s)." % (
                           a.clients, a.clients, a.query_every_s, a.outage_s, a.repeats))
    dt = L.DirTool(lab, run, a.call_timeout_ms)
    reps = []
    try:
        with cf.ThreadPoolExecutor(max_workers=16) as pool:
            for rep in range(1, a.repeats + 1):
                run.event("repeat_start", repeat=rep)
                reps.append(one_repeat(lab, a, run, dt, rep, pool))
    finally:
        dt.close()
    keys = ["register_during_failed", "queries_failed", "queries_incomplete", "register_during_ms_max",
            "catchup_s", "storage_down_s"]
    agg = {k: L.describe([r.get(k) for r in reps]) for k in keys}
    agg["works_all"] = all(r["works"] for r in reps)
    agg["catchup_pass_all"] = all(r["catchup_pass"] for r in reps)
    md = ["# Storage stopped: %s" % run.run_id, "",
          "%d clients before, %d registered during a %.0f s outage of SeaweedFS on all 3 PCs; Query to each node "
          "every %.0f s. %d repeat(s)." % (a.clients, a.clients, a.outage_s, a.query_every_s, len(reps)), "",
          "| repeat | works | Registers failed during | Queries | failed | missing clients | catch-up s | catch-up <= %.0f s |" % a.catchup_limit_s,
          "|---|---|---|---|---|---|---|---|"]
    for r in reps:
        md.append("| %d | %s | %s | %d | %d | %d | %s | %s |" % (
            r["repeat"], r["works"], r["register_during_failed"], r["queries"], r["queries_failed"],
            r["queries_incomplete"], r["catchup_s"], r["catchup_pass"]))
    md += ["", "- works in every repeat: %s" % agg["works_all"],
           "- backup catch-up: %s" % L.fmt_desc(agg["catchup_s"], " s"),
           "- slowest Register during the outage: %s" % L.fmt_desc(agg["register_during_ms_max"], " ms")]
    run.finish({"test": "storage", "run_id": run.run_id, "repeats": len(reps), "results": agg, "per_repeat": reps},
               "\n".join(md) + "\n")


if __name__ == "__main__":
    main()
