#!/usr/bin/env python3
"""P4: discovery latency and presence-table convergence from the nodes' directory logs.

Reads, from one or more folders (each node's `logs/`, or one folder with all nodes' files):
  directory-node<ID>.csv         one row per Directory call (P1's log, plus AssignmentUpdate)
  directory-sync-node<ID>.csv    one row per anti-entropy round
  directory-digest-node<ID>.csv  the digest every 5 s
Columns are found by header name (P6's rule), so added columns do not break it. Only the
standard library is used. Clocks: rows from different PCs are compared by wall_ts_us, so keep the
lab clocks synced (as for P5's and P6's logs).

  python scripts/directory_metrics.py logs/                     # one folder
  python scripts/directory_metrics.py pc1/logs pc2/logs pc3/logs [--run-id RUN]

Prints:
1. Discovery latency on the node side: Query handling time (p50/p95/p99/max), all nodes and per
   node; the same for the other calls.
2. Register propagation: per (client_id, epoch) written on a node (created/replaced, or a retry),
   the spread between the first and the last node's row, and how many reached all 3 nodes.
3. Presence-table convergence from the digests: for each Register that changed the table
   (created/replaced), the time from its first row to the first 5 s sample at which all nodes'
   digests are equal and ready (resolution: the sample period). Also the share of samples where
   all nodes agree.
4. Anti-entropy rounds per node: count, rounds that moved entries, pulled/pushed, duration.
"""
import argparse
import csv
import glob
import os
import statistics
import sys
from bisect import bisect_right
from collections import defaultdict


def read(pattern_dirs, name, run_id):
    rows = []
    for d in pattern_dirs:
        for f in sorted(glob.glob(os.path.join(d, f"{name}-node*.csv"))):
            with open(f, newline="", encoding="utf-8") as fh:
                for r in csv.DictReader(fh):
                    if run_id and r.get("run_id") != run_id:
                        continue
                    rows.append(r)
    return rows


def pct(v, p):
    if not v:
        return float("nan")
    v = sorted(v)
    return v[min(len(v) - 1, max(0, int(round(p * len(v) + 0.5)) - 1))]


def ms(us):
    return us / 1000.0


def line(label, values_us):
    if not values_us:
        return f"  {label}: none"
    return (f"  {label}: n={len(values_us)} p50 {ms(pct(values_us, .5)):.2f} ms, p95 {ms(pct(values_us, .95)):.2f} ms, "
            f"p99 {ms(pct(values_us, .99)):.2f} ms, max {ms(max(values_us)):.2f} ms")


def main():
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("dirs", nargs="+", help="folders with the nodes' directory-*.csv files")
    ap.add_argument("--run-id", default=None, help="only rows of this run_id")
    a = ap.parse_args()

    calls = read(a.dirs, "directory", a.run_id)
    syncs = read(a.dirs, "directory-sync", a.run_id)
    digests = read(a.dirs, "directory-digest", a.run_id)
    if not calls and not digests:
        sys.exit("no directory-node*.csv or directory-digest-node*.csv found in " + ", ".join(a.dirs))
    nodes = sorted({r["node_id"] for r in calls} | {r["node_id"] for r in digests})
    print(f"nodes: {', '.join(nodes)}; call rows {len(calls)}, sync rows {len(syncs)}, digest rows {len(digests)}")

    # 1. Discovery latency (node side) and the other calls.
    print("\n1. Call handling time on the nodes (discovery latency = query)")
    by_call = defaultdict(list)
    by_call_node = defaultdict(list)
    errors = defaultdict(int)
    for r in calls:
        d = int(r["duration_us"])
        by_call[r["call"]].append(d)
        by_call_node[(r["call"], r["node_id"])].append(d)
        if r["outcome"].startswith("error:"):
            errors[(r["call"], r["outcome"])] += 1
    for call in ["query"] + sorted(c for c in by_call if c != "query"):
        if call in by_call:
            print(line(call, by_call[call]))
            if call == "query":
                for n in nodes:
                    print(line(f"  query on node {n}", by_call_node[(call, n)]))
    for (call, outcome), n in sorted(errors.items()):
        print(f"  errors: {call} {outcome}: {n}")

    # 2. Register propagation across nodes.
    print("\n2. Register propagation (first node's row to the last node's, same client_id and epoch)")
    seen = defaultdict(dict)  # (client, epoch) -> node -> first wall_ts_us
    for r in calls:
        if r["call"] == "register" and r["outcome"] in ("created", "replaced", "retry"):
            key = (r["client_id"], r["epoch"])
            t = int(r["wall_ts_us"])
            n = r["node_id"]
            if n not in seen[key] or t < seen[key][n]:
                seen[key][n] = t
    spreads = [max(v.values()) - min(v.values()) for v in seen.values() if len(v) == len(nodes) and len(nodes) > 1]
    partial = sum(1 for v in seen.values() if len(v) < len(nodes))
    print(f"  registrations: {len(seen)}; reached all {len(nodes)} nodes: {len(spreads)}; fewer nodes: {partial}")
    if spreads:
        print(line("spread first -> last node", spreads))

    # 3. Presence convergence from the digest samples.
    print("\n3. Presence-table convergence (digest samples)")
    if not digests:
        print("  no digest samples")
    else:
        per_node = defaultdict(list)  # node -> [(t, digest, ready)]
        for r in digests:
            per_node[r["node_id"]].append((int(r["wall_ts_us"]), r["digest"], r["ready"] == "true"))
        for v in per_node.values():
            v.sort()
        times = sorted({t for v in per_node.values() for t, _, _ in v})
        dn = sorted(per_node)

        def state_at(t):
            out = []
            for n in dn:
                v = per_node[n]
                i = bisect_right([x[0] for x in v], t) - 1
                out.append(v[i] if i >= 0 else None)
            return out

        agree_times = []
        for t in times:
            s = state_at(t)
            if all(x is not None and x[2] for x in s) and len({x[1] for x in s}) == 1:
                agree_times.append(t)
        print(f"  samples: {len(times)}; all {len(dn)} nodes equal and ready at {len(agree_times)} "
              f"({100.0 * len(agree_times) / max(1, len(times)):.1f}%)")
        changes = sorted(min(v.values()) for k, v in seen.items()) if seen else []
        changes = [t for t in changes]
        conv = []
        unconverged = 0
        for t in changes:
            i = bisect_right(agree_times, t)
            if i < len(agree_times):
                conv.append(agree_times[i] - t)
            else:
                unconverged += 1
        if conv:
            print(line("Register -> all digests equal", conv) + "  (resolution: the 5 s sample period)")
        if unconverged:
            print(f"  registrations with no later agreeing sample: {unconverged}")

    # 4. Anti-entropy rounds.
    print("\n4. Anti-entropy rounds")
    if not syncs:
        print("  none logged")
    for n in nodes:
        rs = [r for r in syncs if r["node_id"] == n]
        if not rs:
            continue
        ok = [r for r in rs if r["outcome"] == "ok"]
        moved = [r for r in ok if int(r["pulled"]) + int(r["pushed"]) > 0]
        dur = [int(r["duration_us"]) for r in ok]
        print(f"  node {n}: rounds {len(rs)} (ok {len(ok)}, start {sum(1 for r in rs if r['kind'] == 'start')}), "
              f"moved entries in {len(moved)}, pulled {sum(int(r['pulled']) for r in ok)}, pushed {sum(int(r['pushed']) for r in ok)}"
              + (f", duration p50 {ms(statistics.median(dur)):.2f} ms, max {ms(max(dur)):.2f} ms" if dur else ""))
        for r in rs:
            if r["outcome"] != "ok":
                print(f"    {r['kind']} round: {r['outcome']}")


if __name__ == "__main__":
    main()
