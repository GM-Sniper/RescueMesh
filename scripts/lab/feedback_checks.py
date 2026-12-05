#!/usr/bin/env python3
"""Phase 1 feedback checks from a lab run's logs (docs/phase2-fixes-after-run.md, Dec 5). Standard
library only; reads files, changes nothing.

    python3 scripts/lab/feedback_checks.py results/p1-failrecover-r1 [results/p1-failrecover-r2 ...]

Every file is found anywhere under each run folder, so it works on testplan.py's layout
(client-A/, node1/ ...) and on a flat folder. For each run it prints:

N5  Interrupted requests. For every mute (MUTE_START in a node's fault log): the requests the muted
    node had won and was still handling (the log's won_request_ids), then every client request
    sent from one attempt timeout before the mute to its end that needed a retry. For each, by the same
    request_id: how the client's request ended (status, attempts, latency, the node whose plan
    came back) and what every node's request log says about it (START / END and why). So a
    request caught by a failure can be followed to the survivor that finished it.
N6  Elections: how many split, how many of the split ones had a missing bid, how often a node
    waited the full bid timeout, late bids, and the duration percentiles against that timeout.
N8  Clock offsets: clockcheck's before/after measurement (clock-offsets.csv), per node, with the
    error bar (half the best round trip), and the largest offset between two nodes.
N12 Peer copies: every "peer-sync: copy refilled" line in the nodes' text logs (where a starting
    or restarted node got its copy of the committed plans: from a peer or from the store, how
    many records, how long).
"""
import argparse
import collections
import csv
import glob
import os
import re
import statistics

ANSI = re.compile(r"\x1b\[[0-9;]*m")


def files(run, pattern):
    return sorted(glob.glob(os.path.join(run, "**", pattern), recursive=True))


def rows(path, run_id=None):
    with open(path, newline="", errors="replace") as f:
        for r in csv.DictReader(f):
            if run_id is None or r.get("run_id") in (None, "", run_id):
                yield r


def pct(values, p):
    if not values:
        return float("nan")
    v = sorted(values)
    return v[min(len(v) - 1, int(round(p / 100 * (len(v) - 1))))]


def loadgen_rows(run, rid):
    """The client's last row for each request_id (the loadgen CSV has a header with executor_node)."""
    out = {}
    for path in files(run, "*.csv"):
        with open(path, newline="", errors="replace") as f:
            head = f.readline()
        if "executor_node" not in head or "request_id" not in head:
            continue
        for r in rows(path, rid):
            out[r["request_id"]] = r  # later rows (follow-ups, the final one) replace earlier ones
    return out


def n5(run, rid, attempt_ms):
    print("N5. Interrupted requests, followed by request_id")
    mutes = []
    for path in files(run, "faults-node*.csv"):
        for r in rows(path, rid):
            if r.get("event") == "MUTE_START":
                # A log started before N4 has the old 7-column header: the last 3 fields are extras.
                extra = r.pop(None, None) or []
                for k, v in zip(("in_flight", "won_in_flight", "won_request_ids"), extra):
                    r.setdefault(k, v)
                mutes.append(r)
    if not mutes:
        print("  no MUTE_START in the fault logs (no mute in this run)\n")
        return
    client = loadgen_rows(run, rid)
    node_rows = collections.defaultdict(list)
    for path in files(run, "requests-node*.csv"):
        for r in rows(path, rid):
            if r.get("event") in ("START", "END"):
                node_rows[r["request_id"]].append(r)
    for m in sorted(mutes, key=lambda r: int(r.get("wall_ts_us") or 0)):
        ids = [i for i in (m.get("won_request_ids") or "").split(";") if i]
        node = m.get("node_id")
        print("  mute of node %s for %s ms: %s requests in progress, %s it had won" % (
            node, m.get("duration_ms"), m.get("in_flight") or "?", m.get("won_in_flight") or len(ids)))
        finished = collections.Counter()
        for i in ids:
            c = client.get(i)
            if c is None:
                finished["not in the client log"] += 1
            elif c.get("status") != "ok":
                finished["client got no plan (%s)" % c.get("status")] += 1
            elif c.get("executor_node") == node:
                finished["the muted node itself, after it woke"] += 1
            else:
                finished["another node (a survivor)"] += 1
        for k, v in finished.most_common():
            print("    finished by %s: %d" % (k, v))
        # The client's view: requests sent from one attempt timeout before the mute to its end
        # that needed a retry (the failure caught them), whichever node they had reached.
        start_ms = int(m.get("wall_ts_us") or 0) / 1000
        end_ms = start_ms + int(m.get("duration_ms") or 0)
        caught = [i for i, c in client.items()
                  if start_ms - attempt_ms <= int(c.get("timestamp") or 0) <= end_ms and int(c.get("attempts") or 1) > 1]
        by = collections.Counter("ok, plan from node %s" % client[i].get("executor_node") if client[i].get("status") == "ok"
                                 else client[i].get("status") for i in caught)
        print("    client requests retried around the mute: %d (%s)" % (
            len(caught), ", ".join("%s: %d" % kv for kv in sorted(by.items())) or "none"))
        ids = ids + [i for i in sorted(caught, key=lambda i: int(client[i].get("timestamp") or 0)) if i not in ids]
        print("    %-38s %-7s %-8s %-10s %-9s %s" % ("request_id", "status", "attempts", "latency_ms", "plan_from", "node log (node: event detail)"))
        for i in ids[:20]:
            c = client.get(i, {})
            lat = c.get("latency_us")
            trail = "; ".join("%s: %s %s" % (r.get("node_id"), r.get("event"), r.get("detail") or "")
                              for r in sorted(node_rows.get(i, []), key=lambda r: int(r.get("wall_ts_us") or 0)))
            print("    %-38s %-7s %-8s %-10s %-9s %s" % (i, c.get("status", "-"), c.get("attempts", "-"),
                                                       "%.1f" % (int(lat) / 1000) if lat else "-",
                                                       c.get("executor_node") or "-",
                                                       (trail[:240] + " ...") if len(trail) > 240 else (trail or "-")))
        if len(ids) > 20:
            print("    ... %d more" % (len(ids) - 20))
    print()


def n6(run, rid, bid_timeout_ms):
    print("N6. Elections: splits, missing bids and the bid-timeout tail")
    paths = files(run, "elections-node*.csv")
    if not paths:
        print("  no election logs\n")
        return
    views = [r for p in paths for r in rows(p, rid)]
    by_election = collections.defaultdict(list)
    for r in views:
        by_election[(r["request_id"], r.get("round", "0"))].append(r)

    def bids(r):
        return len([b for b in (r.get("bids") or "").split(";") if b])

    split = [e for e, rs in by_election.items() if any(int(r.get("split_decision") or 0) > 0 for r in rs)]
    split_missing = [e for e in split if any(bids(r) < 3 for r in by_election[e])]
    full = [r for r in views if (r.get("waited_full_t") or "").lower() == "true"]
    dur = [int(r["duration_us"]) / 1000 for r in views if r.get("duration_us")]
    near_t = [d for d in dur if d >= 0.95 * bid_timeout_ms]
    late = sum(int(r.get("late_bids") or 0) for r in views)
    print("  elections %d (node views %d); split %d, of which with a missing bid %d" % (
        len(by_election), len(views), len(split), len(split_missing)))
    print("  node views that waited the full %d ms bid timeout: %d (%.2f%%); views lasting >= 95%% of it: %d" % (
        bid_timeout_ms, len(full), 100 * len(full) / max(1, len(views)), len(near_t)))
    print("  late bids (after the decision): %d" % late)
    print("  duration per node view: p50 %.2f ms, p95 %.2f, p99 %.2f, max %.2f" % (
        pct(dur, 50), pct(dur, 95), pct(dur, 99), max(dur) if dur else float("nan")))
    print()


def n8(run):
    print("N8. Clock offsets (clockcheck, Cristian's method; +- half the best round trip)")
    paths = files(run, "clock-offsets.csv")
    if not paths:
        print("  no clock-offsets.csv\n")
        return
    by_tag = collections.defaultdict(dict)
    for p in paths:
        for r in rows(p):
            if r.get("answered") in (None, "", "0"):
                continue
            by_tag[r.get("tag", "")][r["node"]] = (int(r["offset_us"]) / 1000, int(r["error_us"]) / 1000)
    for tag, nodes in sorted(by_tag.items()):
        line = ", ".join("node %s %+.3f +- %.3f ms" % (n, o, e) for n, (o, e) in sorted(nodes.items()))
        pair = max((abs(a[0] - b[0]), a[1] + b[1]) for a in nodes.values() for b in nodes.values())
        print("  %-7s %s; largest node-to-node offset %.3f +- %.3f ms" % (tag, line, pair[0], pair[1]))
    print()


def n12(run):
    print("N12. Peer copies: where each starting node got its copy of the committed plans")
    found = 0
    for p in files(run, "node*.log"):
        with open(p, errors="replace") as f:
            for line in f:
                line = ANSI.sub("", line)
                if "peer-sync: copy refilled" in line or "peer-sync: incarnation claimed" in line:
                    print("  %s: %s" % (os.path.relpath(p, run), line.strip()[-220:]))
                    found += 1
    if not found:
        print("  no peer-sync lines in the node text logs (memory backend, or the logs were not collected)")
    print()


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("runs", nargs="+")
    ap.add_argument("--run-id", help="keep only rows with this run_id (default: each folder's name)")
    ap.add_argument("--attempt-timeout-ms", type=int, default=2000, help="the loadgen's per-attempt timeout (default 2000)")
    ap.add_argument("--bid-timeout-ms", type=int, default=300, help="the nodes' [timing] bid_timeout_ms (default 300)")
    a = ap.parse_args()
    for run in a.runs:
        rid = a.run_id or os.path.basename(os.path.normpath(run))
        print("== %s" % rid)
        n5(run, rid, a.attempt_timeout_ms)
        n6(run, rid, a.bid_timeout_ms)
        n8(run)
        n12(run)


if __name__ == "__main__":
    main()
