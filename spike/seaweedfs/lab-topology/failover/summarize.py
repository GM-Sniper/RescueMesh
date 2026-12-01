#!/usr/bin/env python3
"""Step B tables from results/*.json (written by failover.py via run_failover.sh). Markdown on stdout.
All times in seconds from the moment the failure was triggered."""
import glob
import gzip
import json
import os
import re
import statistics

HERE = os.path.dirname(os.path.abspath(__file__))


def load(pattern):
    out = []
    for p in sorted(glob.glob(os.path.join(HERE, "results", pattern + ".gz"))):
        with gzip.open(p, "rt") as f:  # results are committed gzipped (raw streams are large)
            out.append((os.path.basename(p)[:-8], json.load(f)["result"]))
    return out


def f(x):
    return "-" if x is None else ("%.1f" % x)


def runs():
    rows = load("*-*-*-[0-9].json")
    print("| setting | failure | run | leader changed at | new leader serves at | assign OK from | write OK from | slowest write | write statuses | read OK from | plain-PUT load OK from |")
    print("|---|---|---|---|---|---|---|---|---|---|---|")
    groups = {}
    for name, r in rows:
        m = re.match(r"(.+?)-(pc-kill|pc-cut|master-kill|data-kill)-(leader|follower)-(\d+)$", name)
        if not m:
            continue
        label, mode, target, n = m.groups()
        lc = r["leader_changes"][0][0] if r["leader_changes"] else None
        w = r["write"]
        print("| %s | %s %s | %s | %s | %s | %s | %s | %s | %s | %s | %s |" % (
            label, mode, target, n, f(lc), f(r["new_leader_self_s"]), f(r["assign"]["recovered_s"]),
            f(w["recovered_s"]), f(w["slowest_s"]),
            " ".join("%s:%d" % kv for kv in sorted(w["statuses"].items())),
            f(r["read"]["recovered_s"]), f(r["load"]["recovered_s"])))
        groups.setdefault((label, mode, target), []).append(r)
    print()
    print("| setting | failure | runs | leader changed (min/med/max) | write hang (min/med/max) | slowest write (max) |")
    print("|---|---|---|---|---|---|")
    for (label, mode, target), rs in sorted(groups.items()):
        lcs = [r["leader_changes"][0][0] for r in rs if r["leader_changes"]]
        ws = [r["write"]["recovered_s"] for r in rs if r["write"]["recovered_s"] is not None]
        mm = lambda v: "%s / %s / %s" % (f(min(v)), f(statistics.median(v)), f(max(v))) if v else "-"
        print("| %s | %s %s | %d | %s | %s | %s |" % (label, mode, target, len(rs), mm(lcs), mm(ws),
                                                     f(max(r["write"]["slowest_s"] for r in rs))))


def soaks():
    rows = load("*-soak-*.json")
    print()
    print("| setting | soak | seconds | leader changes | bad writes / writes | bad assigns / assigns |")
    print("|---|---|---|---|---|---|")
    for name, r in rows:
        label, kind = name.split("-soak-")
        print("| %s | %s | %.0f | %d | %d / %d | %d / %d |" % (
            label, kind, r["seconds"], len(r["leader_changes"]), r["writes"]["bad"], r["writes"]["ops"],
            r["assigns"]["bad"], r["assigns"]["ops"]))
    print()
    print("| setting | frozen PC | freeze (s) | leader changed | write hang after it (s) |")
    print("|---|---|---|---|---|")
    for name, r in rows:
        label, kind = name.split("-soak-")
        for z in r.get("freezes", []):
            print("| %s | %s (%s) | %.1f (actual %.2f) | %s | %s |" % (
                label, z["pc"], "leader" if z["was_leader"] else "follower", z["freeze_s"], z["actual_s"],
                "YES" if z["leader_changed"] else "no", f(z["write"]["recovered_s"])))


if __name__ == "__main__":
    runs()
    soaks()
