#!/usr/bin/env python3
"""Lease audit for Phase 2 runs (test plan G1-G3, docs/test-plan.md). Standard library only.

    python3 scripts/lab/lease_audit.py results/p2-base-r1 [results/p2-base-r2 ...]

Reads every leases*.csv (the owners' decisions, client/src/lease_log.rs) and every
directory-node*.csv (the nodes' log, rows with call = assignment_update) found anywhere under each
run folder, keeps the rows of that run (run_id = the folder name, or --run-id), and prints:

1. No double hold (G2). Each owner's rows are replayed in the order the owner wrote them (one owner
   decides under one lock, so file order = decision order). At every GRANTED, the units held by the
   owner's other live leases of that resource plus the new lease must fit in what it offers. A
   lease stops holding at RELEASED, EXPIRED or REVOKED, or when its ends_at_ms has passed. Only one
   owner's clock is used for each check (owner_ms and ends_at_ms), never two machines' clocks.
2. Conflicts by type (G1): STALE rows (a renew or release the owner refused because its version
   check failed), by conflict_type, and the number of distinct leases involved.
3. Lease reports at the cloud (G3): every state change an owner made is sent to all 3 nodes as an
   AssignmentUpdate whose request_id the owner logs as update_id and each node logs as request_id.
   For each update: on how many nodes it was logged. For each lease: did its LAST version reach
   2 of 3 (the quorum) and 3 of 3. Matched by ID, so no clocks are compared.

Writes <run>/lease-audit.json and, for 2 runs or more, prints mean and sample SD per number.
Exit code 1 if any run has a double hold.
"""

import argparse
import csv
import json
import os
import statistics
import sys
from collections import Counter, defaultdict

ENDS = ("RELEASED", "EXPIRED", "REVOKED")


def csv_files(root, prefix):
    out = []
    for d, _, files in os.walk(root):
        for f in files:
            if f.startswith(prefix) and f.endswith(".csv"):
                out.append(os.path.join(d, f))
    return sorted(out)


def rows_of(path, run_id):
    with open(path, newline="", encoding="utf-8", errors="replace") as f:
        for r in csv.DictReader(f):
            if run_id is None or r.get("run_id") in (run_id, None, ""):
                yield r


def to_int(v, default=None):
    try:
        return int(v)
    except (TypeError, ValueError):
        return default


def audit_run(folder, run_id=None, node_run_filter=False):
    run_id = run_id or os.path.basename(os.path.normpath(folder))
    lease_files = csv_files(folder, "leases")
    out = {"run": run_id, "lease_files": len(lease_files)}
    if not lease_files:
        out["error"] = "no leases*.csv under %s" % folder
        return out

    # ---- 1. no double hold, per owner, in the owner's own order
    by_owner = defaultdict(list)
    for p in lease_files:
        for r in rows_of(p, run_id):
            by_owner[r["owner"]].append(r)
    events = Counter()
    grants = violations = 0
    examples = []
    max_use = {}  # (owner, resource) -> (most units held at once, units offered)
    for owner, rows in by_owner.items():
        live = defaultdict(dict)  # resource -> {lease_id: (units, ends_at_ms)}
        for r in rows:
            ev = r["event"]
            events[ev] += 1
            res, lid = r["resource_id"], r["lease_id"]
            now = to_int(r.get("owner_ms"), 0)
            leases = live[res]
            for k in [k for k, (_, end) in leases.items() if end is not None and end <= now]:
                del leases[k]  # ran out on the owner's clock (EXPIRED may be logged a moment later)
            if ev == "GRANTED":
                grants += 1
                units = to_int(r.get("units"), 1)
                cap = to_int(r.get("capacity"), 0)
                held = sum(u for u, _ in leases.values())
                if held + units > cap:
                    violations += 1
                    if len(examples) < 10:
                        examples.append("owner %s resource %s: lease %s for %d unit(s) granted while %d of %d were held (%s)"
                                        % (owner, res, lid, units, held, cap, ", ".join(sorted(leases))))
                leases[lid] = (units, to_int(r.get("ends_at_ms")))
                key = (owner, res)
                max_use[key] = max(max_use.get(key, (0, cap))[0], held + units), cap
            elif ev == "RENEWED" and lid in leases:
                leases[lid] = (leases[lid][0], to_int(r.get("ends_at_ms")))
            elif ev in ENDS:
                leases.pop(lid, None)
    out.update(owners=len(by_owner), events=dict(events), grants_checked=grants,
               double_holds=violations, double_hold_examples=examples,
               resources_used=len(max_use),
               resources_fully_lent=sum(1 for use, cap in max_use.values() if cap and use >= cap))

    # ---- 2. conflicts by type
    stale = [r for rows in by_owner.values() for r in rows if r["event"] == "STALE"]
    out["stale_rows"] = len(stale)
    out["conflicts_by_type"] = dict(Counter(r.get("conflict_type") or "stale" for r in stale))
    out["conflict_leases"] = len({r["lease_id"] for r in stale})
    decided = grants + events["REFUSED_BUSY"] + events["RENEWED"] + events["RELEASED"] + len(stale)
    out["stale_per_1000_owner_calls"] = round(1000.0 * len(stale) / decided, 3) if decided else None

    # ---- 3. lease reports at the cloud
    updates = []  # (lease_id, version, update_id), in owner order
    for rows in by_owner.values():
        for r in rows:
            if r.get("update_id"):
                updates.append((r["lease_id"], to_int(r["version"], 0), r["update_id"]))
    seen = defaultdict(set)  # update_id -> node ids that logged it
    node_files = csv_files(folder, "directory-node")
    wanted = {u for _, _, u in updates}
    for p in node_files:
        for r in rows_of(p, None):  # the node's run_id may differ from the client run's name
            if r.get("call") == "assignment_update" and r.get("request_id") in wanted and not r.get("outcome", "").startswith("error"):
                seen[r["request_id"]].add(r.get("node_id"))
    out["node_log_files"] = len(node_files)
    if updates and node_files:
        per = Counter(len(seen[u]) for _, _, u in updates)
        n = len(updates)
        out["updates_sent"] = n
        out["updates_on_nodes"] = {"%d_of_3" % k: per.get(k, 0) for k in (3, 2, 1, 0)}
        out["updates_quorum_pct"] = round(100.0 * sum(v for k, v in per.items() if k >= 2) / n, 3)
        out["updates_all3_pct"] = round(100.0 * per.get(3, 0) / n, 3)
        last = {}
        for lid, ver, uid in updates:
            if lid not in last or ver >= last[lid][0]:
                last[lid] = (ver, uid)
        fin = Counter(len(seen[uid]) for _, uid in last.values())
        out["leases"] = len(last)
        out["final_version_quorum_pct"] = round(100.0 * sum(v for k, v in fin.items() if k >= 2) / len(last), 3)
        out["final_version_all3_pct"] = round(100.0 * fin.get(3, 0) / len(last), 3)
    else:
        out["updates_sent"] = len(updates)
        out["replication_note"] = "no node logs in the run folder" if not node_files else "no updates"
    return out


def describe(xs):
    xs = [x for x in xs if isinstance(x, (int, float))]
    if not xs:
        return "n/a"
    sd = statistics.stdev(xs) if len(xs) > 1 else 0.0
    return "%.3f +- %.3f (n=%d)" % (statistics.mean(xs), sd, len(xs))


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("runs", nargs="+", help="run folders (results/<run_id>)")
    ap.add_argument("--run-id", help="the run_id to keep (default: each folder's name)")
    args = ap.parse_args()
    results = []
    for folder in args.runs:
        r = audit_run(folder, args.run_id)
        results.append(r)
        with open(os.path.join(folder, "lease-audit.json"), "w", encoding="utf-8") as f:
            json.dump(r, f, indent=1)
        print("== %s" % r["run"])
        if "error" in r:
            print("   %s" % r["error"])
            continue
        print("   owners %d, events %s" % (r["owners"], r["events"]))
        print("   no double hold: %d grants checked, %d double holds%s"
              % (r["grants_checked"], r["double_holds"], " <-- FAIL" if r["double_holds"] else " (PASS)"))
        for e in r["double_hold_examples"]:
            print("     " + e)
        print("   conflicts: %d STALE rows on %d leases, by type %s; %.3f per 1000 owner calls"
              % (r["stale_rows"], r["conflict_leases"], r["conflicts_by_type"], r["stale_per_1000_owner_calls"] or 0))
        if "updates_on_nodes" in r:
            print("   lease reports: %d sent; on nodes %s; quorum (2+ of 3) %.2f%%, all 3 %.2f%%"
                  % (r["updates_sent"], r["updates_on_nodes"], r["updates_quorum_pct"], r["updates_all3_pct"]))
            print("   each lease's last version: quorum %.2f%%, all 3 %.2f%% (%d leases)"
                  % (r["final_version_quorum_pct"], r["final_version_all3_pct"], r["leases"]))
        else:
            print("   lease reports: %s" % r.get("replication_note"))
    good = [r for r in results if "error" not in r]
    if len(good) >= 2:
        print("== mean +- SD over %d runs" % len(good))
        for k in ("grants_checked", "double_holds", "stale_rows", "conflict_leases", "stale_per_1000_owner_calls",
                  "updates_quorum_pct", "updates_all3_pct", "final_version_quorum_pct", "final_version_all3_pct"):
            print("   %-28s %s" % (k, describe([r.get(k) for r in good])))
    return 1 if any(r.get("double_holds") for r in good) else 0


if __name__ == "__main__":
    sys.exit(main())
