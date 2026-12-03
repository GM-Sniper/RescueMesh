#!/usr/bin/env python3
"""RescueMesh results for the report: reads collected run folders and gives the numbers and the
data for every figure. Used by the panel's Results tab (demo/server.py), and usable alone:

    python3 demo/results.py --list results/                 list the runs found
    python3 demo/results.py results/baseline-r1 ...         print each run's headline numbers

A run folder holds every log of one run, in any subfolders (the panel's "Collect run" puts each
PC's files in <run>/<pc>/). Files are found by name and read by column name, as in
docs/p6-phase2-log-format.md:

    peer-calls*.csv, peer-*.csv      peer calls (in / out) and the middleware's cloud calls (cloud)
    dissemination*.csv               messages started and received
    sim-*.csv                        the simulator: one row per need
    offline*.csv                     P3: notes, actions while offline, reconnect verdicts
    leases*.csv                      P2: owner-side lease events (once P2 writes it)
    client-faults*.csv               client disconnects and kills
    directory-digest-node*.csv       each node's directory digest every 5 s (P4)
    directory-node*.csv              each node's directory calls (P1, P4)
    directory-sync-node*.csv         anti-entropy rounds (P4)
    node_metrics-node*.csv           CPU, memory, network, queue per node per second (P6)
    faults-node*.csv                 node mutes, peer down / up, READY (P5)
    elections-node*.csv              Phase 1 elections (P3)
    <run>.csv with a loadgen header  Phase 1 requests (P6's loadgen)
    clock-offsets*.csv               N8: each node's clock offset, before and after (clockcheck)
    panel-events.csv                 faults the panel caused (power cut, storage stop), for the marks

Client-side rows are kept when their run_id is the run's (the folder name); when no row has it
(a file written under another name), all rows are kept. Node-side rows (the node is started once
for many runs) are kept inside the run's time window, taken from the client-side rows.

The numbers printed in the report come from the team's official tools (P6's `phase1` and
`phase2`, P4's `scripts/directory_metrics.py`), which the panel runs next to this module: this
module gives the figures, and its own headline numbers follow the same definitions.
Standard library only.
"""
import csv
import glob
import json
import math
import os
import re
import statistics
import subprocess
import sys
import time
from collections import Counter, defaultdict

ANALYSIS_VERSION = 8
CACHE_NAME = ".panel-analysis.json"
MAX_POINTS = 600          # points per time series sent to the browser
CDF_POINTS = 200          # points per distribution curve
LOADGEN_HEADER = "run_id,timestamp,client_id,request_id"

csv.field_size_limit(10 * 1024 * 1024)


# ======================================================================== small helpers

def pct(sorted_vals, q):
    """Nearest-rank percentile of an already sorted list (as the Rust scripts do)."""
    if not sorted_vals:
        return None
    k = max(0, min(len(sorted_vals) - 1, int(math.ceil(q * len(sorted_vals))) - 1))
    return sorted_vals[k]


def dist(values, scale=1.0):
    """Summary of a list of numbers: n, mean, p50, p95, p99, max (each divided by scale)."""
    v = sorted(values)
    if not v:
        return None
    f = lambda x: round(x / scale, 3)  # noqa: E731
    return {"n": len(v), "mean": f(sum(v) / len(v)), "p50": f(pct(v, 0.5)), "p95": f(pct(v, 0.95)),
            "p99": f(pct(v, 0.99)), "max": f(v[-1])}


def cdf(values, scale=1.0, points=CDF_POINTS):
    """A distribution curve: [[value, fraction], ...] with at most `points` points."""
    v = sorted(values)
    n = len(v)
    if not n:
        return []
    out = []
    step = max(1, n // points)
    for i in range(0, n, step):
        out.append([round(v[i] / scale, 4), round((i + 1) / n, 5)])
    if out[-1][1] != 1.0:
        out.append([round(v[-1] / scale, 4), 1.0])
    return out


def mean_sd(vals):
    v = [x for x in vals if x is not None]
    if not v:
        return None, None, 0
    m = sum(v) / len(v)
    sd = statistics.stdev(v) if len(v) > 1 else 0.0
    return round(m, 4), round(sd, 4), len(v)


def to_int(x, default=None):
    try:
        return int(x)
    except (TypeError, ValueError):
        try:
            return int(float(x))
        except (TypeError, ValueError):
            return default


def to_float(x, default=None):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def group_of(name):
    """baseline-r2 -> ("baseline", 2); anything else -> (name, None)."""
    m = re.match(r"^(.*)-r(\d+)$", name)
    return (m.group(1), int(m.group(2))) if m else (name, None)


def sweep_of(group):
    """hops-3 -> ("hops", 3.0); scale-300 -> ("scale", 300.0); else None."""
    m = re.match(r"^(.*?)-(\d+(?:\.\d+)?)$", group)
    return (m.group(1), float(m.group(2))) if m else None


# ======================================================================== reading files

def files_in(run_dir):
    out = []
    for root, dirs, files in os.walk(run_dir):
        dirs[:] = [d for d in dirs if d not in ("report", "old-logs", "__pycache__")]
        for f in files:
            if f.endswith(".csv") or f.endswith(".txt") or f.endswith(".log"):
                out.append(os.path.join(root, f))
    return sorted(out)


def classify(path):
    """Which log a file is, from its name (and, for loadgen, its header)."""
    b = os.path.basename(path)
    if not b.endswith(".csv"):
        if b.endswith(".meta.txt") or b.startswith("sim-meta"):
            return "meta"
        return None
    rules = [
        ("directory-digest-node", "digest"), ("directory-sync-node", "dirsync"), ("directory-node", "directory"),
        ("node_metrics-node", "node_metrics"), ("faults-node", "node_faults"), ("elections-node", "elections"),
        ("requests-node", None), ("client-faults", "client_faults"), ("dissemination", "dissemination"),
        ("peer-calls", "peer_calls"), ("offline", "offline"), ("leases", "leases"), ("sim-", "sim"),
        ("clock-offsets", "clock"), ("panel-events", "panel_events"), ("peer-", "peer_calls"),
        ("faults-runner", "node_faults"),
    ]
    for prefix, kind in rules:
        if b.startswith(prefix):
            if kind == "node_metrics" and ".old-" in b:
                return None
            return kind
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            if f.readline().startswith(LOADGEN_HEADER):
                return "loadgen"
    except OSError:
        pass
    return None


def read_csv(path):
    """Yields dict rows, columns by header name. Skips broken lines."""
    try:
        f = open(path, newline="", encoding="utf-8", errors="replace")
    except OSError:
        return
    with f:
        r = csv.reader(f)
        try:
            header = next(r)
        except StopIteration:
            return
        header = [h.strip() for h in header]
        n = len(header)
        for row in r:
            if len(row) < n:
                if not row or len(row) < n - 2:
                    continue
                row = row + [""] * (n - len(row))
            if row and row[0] == header[0]:
                continue  # a second header (a file appended by two runs)
            yield dict(zip(header, row))


def node_of(path, prefix):
    m = re.search(re.escape(prefix) + r"(\d+)", os.path.basename(path))
    return int(m.group(1)) if m else 0


# ======================================================================== one run

class Run:
    """All rows of one run that this module uses, already filtered to the run."""

    def __init__(self, path, run_id=None):
        self.path = os.path.abspath(path)
        self.name = run_id or os.path.basename(self.path.rstrip("/\\"))
        self.files = defaultdict(list)
        for p in files_in(self.path):
            k = classify(p)
            if k:
                self.files[k].append(p)

    def signature(self):
        parts = []
        for k in sorted(self.files):
            for p in self.files[k]:
                try:
                    st = os.stat(p)
                    parts.append("%s:%d:%d" % (os.path.relpath(p, self.path), st.st_size, int(st.st_mtime)))
                except OSError:
                    pass
        return "v%d|" % ANALYSIS_VERSION + "|".join(parts)

    def client_rows(self, kind):
        """Rows of a client-side kind, kept by run_id when any row carries this run's name."""
        rows = []
        for p in self.files.get(kind, []):
            rows.extend(read_csv(p))
        if rows and "run_id" in rows[0]:
            mine = [r for r in rows if r.get("run_id") == self.name]
            if mine:
                return mine
        return rows


def analyze(path, run_id=None, use_cache=True):
    """The analysis of one run folder (cached in the folder, keyed by the files' sizes and times)."""
    run = Run(path, run_id)
    sig = run.signature()
    cache = os.path.join(run.path, CACHE_NAME)
    if use_cache and os.path.exists(cache):
        try:
            with open(cache, encoding="utf-8") as f:
                c = json.load(f)
            if c.get("signature") == sig:
                return c["analysis"]
        except (OSError, ValueError):
            pass
    a = _analyze(run)
    try:
        with open(cache, "w", encoding="utf-8") as f:
            json.dump({"signature": sig, "analysis": a}, f, separators=(",", ":"))
    except OSError:
        pass
    return a


def _bin(t_us, t0_us, width_s):
    return int((t_us - t0_us) // (width_s * 1_000_000))


def _thin(xs, n=MAX_POINTS):
    if len(xs) <= n:
        return xs
    step = len(xs) / float(n)
    return [xs[int(i * step)] for i in range(n)]


def _analyze(run):
    A = {"run": run.name, "path": run.path, "group": group_of(run.name)[0], "rep": group_of(run.name)[1],
         "files": {k: [os.path.relpath(p, run.path) for p in v] for k, v in run.files.items()},
         "analyzed_at": int(time.time()), "headline": {}, "fig": {}, "notes": []}
    H, F = A["headline"], A["fig"]

    peer = run.client_rows("peer_calls")
    sim = run.client_rows("sim")
    dis = run.client_rows("dissemination")
    off = run.client_rows("offline")
    leases = run.client_rows("leases")
    cfaults = run.client_rows("client_faults")
    loadgen = run.client_rows("loadgen")

    # ---- the run's time window, from the client-side rows
    ts = []
    for rows in (peer, sim, dis, off, cfaults):
        for r in rows:
            t = to_int(r.get("wall_ts_us"))
            if t:
                ts.append(t)
    for r in loadgen:
        t = to_int(r.get("timestamp"))
        if t:
            ts.append(t * (1000 if t < 10**14 else 1))  # loadgen: ms since 1970
    if ts:
        t0, t1 = min(ts), max(ts)
    else:
        t0 = t1 = None
    A["t0_us"], A["t1_us"] = t0, t1
    A["secs"] = round((t1 - t0) / 1e6, 1) if ts else None
    pad = 30_000_000
    in_win = (lambda t: t is not None and t0 - pad <= t <= t1 + pad) if ts else (lambda t: True)
    rel = (lambda t: round((t - t0) / 1e6, 2)) if ts else (lambda t: 0)

    # ---- the clients
    clients = set()
    for rows in (peer, sim, dis, off):
        for r in rows:
            c = r.get("client_id")
            if c:
                clients.add(c)
    H["clients"] = len(clients) or None

    # ---- cloud calls (the middleware's directory calls) and discovery latency
    cloud = defaultdict(list)
    cloud_n = Counter()
    cloud_silent = Counter()
    for r in peer:
        if r.get("direction") != "cloud":
            continue
        call = r.get("call", "")
        cloud_n[call] += 1
        if (r.get("result") or "").startswith("OK"):  # OK, OK_DUPLICATE, OK_UNCHANGED (#94): all answered
            lat = to_int(r.get("latency_us"))
            if lat is not None:
                cloud[call].append(lat)
        else:
            cloud_silent[call] += 1
    A["cloud_calls"] = {c: {"n": cloud_n[c], "not_ok": cloud_silent[c], "lat_ms": dist(cloud[c], 1000.0)} for c in sorted(cloud_n)}
    q = cloud.get("Query", [])
    dq = dist(q, 1000.0)
    if dq:
        H["discovery_p50_ms"], H["discovery_p95_ms"], H["discovery_p99_ms"] = dq["p50"], dq["p95"], dq["p99"]
        H["discovery_mean_ms"] = dq["mean"]
    F["discovery_cdf"] = cdf(q, 1000.0)
    F["cloud_calls"] = [{"call": c, "n": cloud_n[c], **(dist(cloud[c], 1000.0) or {})} for c in sorted(cloud_n, key=lambda c: -cloud_n[c])]

    # ---- direct peer calls
    out_lat = defaultdict(list)
    out_n, out_silent = Counter(), Counter()
    fwd_in = fwd_rep = 0
    peer_series = defaultdict(lambda: [0, 0])  # 5 s bin -> [answered, silent]
    for r in peer:
        d = r.get("direction")
        call = r.get("call", "")
        if d == "out":
            out_n[call] += 1
            res = r.get("result", "")
            t = to_int(r.get("wall_ts_us"))
            b = _bin(t, t0, 5) if (t and ts) else None
            # As P6's phase2 tool: only SILENT is silence; a call not sent because this client was
            # offline (DISCONNECTED) or that failed to send has no delivery latency either.
            if res == "SILENT":
                out_silent[call] += 1
                if b is not None:
                    peer_series[b][1] += 1
            elif res == "DISCONNECTED" or res.startswith(("FAILED", "ERR")):
                pass
            else:
                lat = to_int(r.get("latency_us"))
                if lat is not None:
                    out_lat[call].append(lat)
                if b is not None:
                    peer_series[b][0] += 1
        elif d == "in" and call == "Forward":
            fwd_in += 1
            if r.get("repeat") in ("1", "true"):
                fwd_rep += 1
    all_out = [x for v in out_lat.values() for x in v]
    dp = dist(all_out, 1000.0)
    if dp:
        H["peer_p50_ms"], H["peer_p95_ms"], H["peer_p99_ms"] = dp["p50"], dp["p95"], dp["p99"]
    rr = dist(out_lat.get("RequestResource", []), 1000.0)
    if rr:
        H["request_resource_p50_ms"], H["request_resource_p99_ms"] = rr["p50"], rr["p99"]
    total_out = sum(out_n.values())
    if total_out:
        H["peer_calls"] = total_out
        H["peer_silent_pct"] = round(100.0 * sum(out_silent.values()) / total_out, 3)
    A["peer_calls"] = {c: {"n": out_n[c], "silent": out_silent[c], "lat_ms": dist(out_lat[c], 1000.0)} for c in sorted(out_n)}
    F["peer_latency"] = [{"call": c, "n": out_n[c], "silent": out_silent[c], **(dist(out_lat[c], 1000.0) or {})}
                         for c in sorted(out_n, key=lambda c: -out_n[c])]
    F["peer_cdf"] = {c: cdf(out_lat[c], 1000.0) for c in sorted(out_lat, key=lambda c: -len(out_lat[c]))[:5] if out_lat[c]}
    if fwd_in:
        H["forward_repeat_pct"] = round(100.0 * fwd_rep / fwd_in, 3)
    if ts and peer_series:
        nb = max(peer_series) + 1
        F["peer_series"] = {"t": [i * 5 for i in range(nb)], "answered": [peer_series[i][0] / 5.0 for i in range(nb)],
                            "silent": [peer_series[i][1] / 5.0 for i in range(nb)]}

    # ---- dissemination: duplicates, overhead, coverage, convergence
    msgs = {}
    rec_new = rec_dup = rec_all = 0
    by_hop = defaultdict(lambda: [0, 0])  # hops_left at arrival -> [new, duplicate]
    for r in dis:
        mid = r.get("message_id")
        if not mid:
            continue
        m = msgs.get(mid)
        if m is None:
            m = msgs[mid] = {"orig": None, "copies": 0, "reached": set(), "last_new": None, "dups": 0}
        t = to_int(r.get("wall_ts_us"))
        m["copies"] += to_int(r.get("forwarded_to"), 0) or 0
        if r.get("event") == "originate":
            m["orig"] = t
        elif r.get("event") == "receive":
            rec_all += 1
            h = to_int(r.get("hops_left"), -1)
            if r.get("result") == "new":
                rec_new += 1
                by_hop[h][0] += 1
                m["reached"].add(r.get("client_id"))
                if t and (m["last_new"] is None or t > m["last_new"]):
                    m["last_new"] = t
            elif r.get("result") == "duplicate":
                rec_dup += 1
                m["dups"] += 1
                by_hop[h][1] += 1
    started = [m for m in msgs.values() if m["orig"] is not None]
    # Duplicate rate (log-format doc): repeated Forward deliveries answered from P5's message-ID
    # cache before dissemination sees them, plus the duplicates dissemination itself dropped, over
    # every Forward delivery (the transport's `in` rows; dissemination's receives if those are absent).
    deliveries = fwd_in if fwd_in else rec_all
    if deliveries:
        H["dup_rate_pct"] = round(100.0 * (fwd_rep + rec_dup) / deliveries, 3)
    if rec_all:
        H["dissem_dup_pct"] = round(100.0 * rec_dup / rec_all, 3)
    if started:
        copies = [m["copies"] for m in started]
        reached = [len(m["reached"]) for m in started]
        H["messages"] = len(started)
        H["copies_per_message"] = round(sum(copies) / len(started), 3)
        H["reached_per_message"] = round(sum(reached) / len(started), 3)
        tot_reached = sum(reached)
        if tot_reached:
            H["copies_per_client_reached"] = round(sum(copies) / tot_reached, 3)
        conv = [m["last_new"] - m["orig"] for m in started if m["last_new"] and m["last_new"] >= m["orig"]]
        dc = dist(conv, 1000.0)
        if dc:
            H["dissem_conv_p50_ms"], H["dissem_conv_p95_ms"] = dc["p50"], dc["p95"]
        F["dissem_conv_cdf"] = cdf(conv, 1000.0)
        F["reached_hist"] = sorted(Counter(reached).items())
        F["copies_hist"] = sorted(Counter(copies).items())
    F["dup_by_hop"] = [[h, v[0], v[1]] for h, v in sorted(by_hop.items())]

    # ---- the simulator's needs
    outcomes = Counter()
    acq = []
    tried = Counter()
    need_series = defaultdict(Counter)
    for r in sim:
        oc = r.get("outcome", "")
        outcomes[oc] += 1
        if oc == "granted":
            lat = to_int(r.get("latency_us"))
            if lat is not None:
                acq.append(lat)
        tried[to_int(r.get("tried"), 0)] += 1
        t = to_int(r.get("wall_ts_us"))
        if t and ts:
            need_series[_bin(t, t0, 5)][oc] += 1
    n_needs = sum(outcomes.values())
    if n_needs:
        H["needs"] = n_needs
        H["granted_pct"] = round(100.0 * outcomes["granted"] / n_needs, 3)
        da = dist(acq, 1000.0)
        if da:
            H["acquire_p50_ms"], H["acquire_p95_ms"], H["acquire_p99_ms"] = da["p50"], da["p95"], da["p99"]
    A["needs"] = dict(outcomes)
    F["acquire_cdf"] = cdf(acq, 1000.0)
    F["tried_hist"] = sorted(tried.items())
    if need_series:
        nb = max(need_series) + 1
        kinds = sorted(outcomes, key=lambda k: (k != "granted", k))
        F["need_series"] = {"t": [i * 5 for i in range(nb)], "series": {k: [need_series[i][k] / 5.0 for i in range(nb)] for k in kinds}}

    # ---- offline: reconciliation delay, verdicts, conflicts
    per_client = defaultdict(list)
    for r in off:
        per_client[r.get("client_id")].append(r)
    delays = []
    verdicts, reasons, events = Counter(), Counter(), Counter()
    for c, rows in per_client.items():
        rows.sort(key=lambda r: to_int(r.get("wall_ts_us"), 0))
        start = last = None
        for r in rows:
            ev = r.get("event", "")
            events[ev] += 1
            t = to_int(r.get("wall_ts_us"))
            if ev == "reconnected":
                if start is not None and last is not None:
                    delays.append(last - start)
                start, last = t, None
            elif ev == "decided":
                verdicts[r.get("verdict", "")] += 1
                reasons[(r.get("verdict", ""), (r.get("detail", "").split(";")[0]).strip())] += 1
                if start is not None and t is not None:
                    last = t
        if start is not None and last is not None:
            delays.append(last - start)
    dd = dist(delays, 1000.0)
    if dd:
        H["reconcile_p50_ms"], H["reconcile_p95_ms"], H["reconcile_mean_ms"] = dd["p50"], dd["p95"], dd["mean"]
    if off:
        H["reconnects"] = events.get("reconnected", 0)
        H["notes_delivered"] = events.get("note_delivered", 0)
        H["offline_actions"] = events.get("logged_offline", 0)
        H["conflicts_in_reconciliation"] = verdicts.get("IN_RECONCILIATION", 0)
    A["offline"] = {"events": dict(events), "verdicts": dict(verdicts),
                    "reasons": [[v, why, n] for (v, why), n in reasons.most_common()]}
    F["reconcile_cdf"] = cdf(delays, 1000.0)
    F["verdicts"] = [[v, why, n] for (v, why), n in reasons.most_common()]

    # ---- leases (P2), when written
    if leases:
        lev, ltypes = Counter(), Counter()
        conflict_ids = set()
        for r in leases:
            ev = r.get("event", "")
            lev[ev] += 1
            if ev in ("STALE", "IN_RECONCILIATION"):
                conflict_ids.add(r.get("lease_id"))
                ltypes[r.get("conflict_type") or ev] += 1
        H["lease_conflicts"] = len(conflict_ids)
        A["leases"] = {"events": dict(lev), "conflict_types": dict(ltypes)}
        F["lease_events"] = sorted(lev.items(), key=lambda x: -x[1])
        F["conflict_types"] = sorted(ltypes.items(), key=lambda x: -x[1])

    # ---- client faults
    cf = Counter(r.get("event", "") for r in cfaults)
    A["client_faults"] = dict(cf)
    if cfaults:
        H["client_faults"] = sum(v for k, v in cf.items() if k in ("DISCONNECT", "KILL"))

    # ---- fault marks for the time figures: node mutes / downs, panel actions, client faults
    marks = []
    for p in run.files.get("node_faults", []):
        nid = node_of(p, "faults-node")
        for r in read_csv(p):
            ev = (r.get("event") or "").upper()
            t = to_int(r.get("wall_ts_us"))
            if ev in ("MUTE_START", "MUTE_END", "READY", "KILLED", "CUT_START", "CUT_END") and in_win(t):
                marks.append({"t": rel(t), "label": "%s N%s" % (ev.lower(), r.get("node_id") or nid), "kind": ev.lower()})
    for p in run.files.get("panel_events", []):
        for r in read_csv(p):
            t = to_int(r.get("wall_ts_us"))
            if in_win(t):
                marks.append({"t": rel(t), "label": r.get("event", "") + (" " + r.get("target", "") if r.get("target") else ""),
                              "kind": "panel"})
    # A node's READY at start-up (before the run's first client row) is not a recovery: no mark.
    marks = [m for m in marks if m["t"] >= 0 or m["kind"] not in ("ready",)]
    marks.sort(key=lambda m: m["t"])
    F["marks"] = marks[:200]

    # ---- directory: digests (presence-table agreement), calls, sync rounds
    samples = defaultdict(dict)  # 5 s bin -> node -> (digest, entries, ready)
    entries_series = defaultdict(list)
    for p in run.files.get("digest", []):
        for r in read_csv(p):
            t = to_int(r.get("wall_ts_us"))
            if not in_win(t):
                continue
            nid = to_int(r.get("node_id"), node_of(p, "directory-digest-node"))
            ready = r.get("ready") in ("true", "1")
            ent = to_int(r.get("entries"), 0)
            samples[_bin(t, t0, 5) if ts else 0][nid] = (r.get("digest"), ent, ready)
            entries_series[nid].append([rel(t), ent])
    if samples:
        nodes_seen = sorted({n for s in samples.values() for n in s})
        agree, tt = [], []
        good = total = 0
        for b in sorted(samples):
            s = samples[b]
            vals = [s.get(n) for n in nodes_seen]
            ok = all(v is not None and v[2] for v in vals) and len({v[0] for v in vals}) == 1
            tt.append(b * 5)
            agree.append(1 if ok else 0)
            total += 1
            good += ok
        H["digest_agree_pct"] = round(100.0 * good / total, 2) if total else None
        F["digest"] = {"t": tt, "agree": agree, "nodes": nodes_seen,
                       "entries": {str(n): _thin(sorted(entries_series[n])) for n in nodes_seen}}
    dcalls = defaultdict(Counter)
    dlat = defaultdict(list)
    for p in run.files.get("directory", []):
        for r in read_csv(p):
            if not in_win(to_int(r.get("wall_ts_us"))):
                continue
            nid = to_int(r.get("node_id"), node_of(p, "directory-node"))
            call = r.get("call", "")
            dcalls[nid][call] += 1
            if call.lower() == "query":
                d = to_int(r.get("duration_us"))
                if d is not None:
                    dlat[nid].append(d)
    if dcalls:
        A["directory_calls"] = {str(n): dict(c) for n, c in sorted(dcalls.items())}
        F["directory_calls"] = [[str(n), dict(c)] for n, c in sorted(dcalls.items())]
        allq = [x for v in dlat.values() for x in v]
        dn = dist(allq, 1000.0)
        if dn:
            H["node_query_p50_ms"], H["node_query_p99_ms"] = dn["p50"], dn["p99"]
    syncs = Counter()
    moved = 0
    for p in run.files.get("dirsync", []):
        for r in read_csv(p):
            if not in_win(to_int(r.get("wall_ts_us"))):
                continue
            syncs[r.get("outcome", "")] += 1
            moved += (to_int(r.get("pulled"), 0) or 0) + (to_int(r.get("pushed"), 0) or 0)
    if syncs:
        H["sync_rounds"] = sum(syncs.values())
        H["sync_entries_moved"] = moved

    # ---- node resources
    nm = {}
    for p in run.files.get("node_metrics", []):
        nid = node_of(p, "node_metrics-node")
        rows = []
        for r in read_csv(p):
            t = to_int(r.get("wall_ts_us"))
            if not in_win(t):
                continue
            rows.append([rel(t), to_float(r.get("cpu_pct")), to_float(r.get("mem_mb")), to_float(r.get("net_rx_kbps")),
                         to_float(r.get("net_tx_kbps")), to_float(r.get("queue_len")), to_float(r.get("load_score"))])
        rows.sort()
        if rows:
            nm[str(nid)] = rows
    if nm:
        names = ["cpu", "mem", "rx", "tx", "queue", "load"]
        F["node_metrics"] = {}
        res = {}
        for nid, rows in nm.items():
            th = _thin(rows)
            F["node_metrics"][nid] = {"t": [r[0] for r in th], **{n: [r[i + 1] for r in th] for i, n in enumerate(names)}}
            col = lambda i: [r[i] for r in rows if r[i] is not None]  # noqa: E731
            res[nid] = {n: {"mean": round(sum(col(i + 1)) / len(col(i + 1)), 2) if col(i + 1) else None,
                            "peak": round(max(col(i + 1)), 2) if col(i + 1) else None} for i, n in enumerate(names)}
        A["node_use"] = res
        means = lambda n, k: [v[n][k] for v in res.values() if v[n][k] is not None]  # noqa: E731
        if means("cpu", "mean"):
            H["node_cpu_mean_pct"] = round(sum(means("cpu", "mean")) / len(means("cpu", "mean")), 2)
            H["node_cpu_peak_pct"] = max(means("cpu", "peak"))
        if means("mem", "peak"):
            H["node_mem_peak_mb"] = max(means("mem", "peak"))
        if means("rx", "mean"):
            H["node_net_rx_mean_kbps"] = round(sum(means("rx", "mean")) / len(means("rx", "mean")), 1)
        if means("queue", "mean"):
            H["node_queue_mean"] = round(sum(means("queue", "mean")) / len(means("queue", "mean")), 3)

    # ---- Phase 1: loadgen requests and elections
    if loadgen:
        lat, per_sec, stages = [], Counter(), defaultdict(list)
        n = met = 0
        for r in loadgen:
            if r.get("final") not in (None, "", "true", "1"):
                continue
            n += 1
            ok = r.get("status") == "ok" and r.get("outcome") in ("committed", "duplicate", "")
            if ok:
                met += 1
                l = to_int(r.get("latency_us"))
                if l is not None:
                    lat.append(l)
                t = to_int(r.get("timestamp"))
                if t:
                    per_sec[t // 1000] += 1
                st = r.get("stage")
                if st not in (None, ""):
                    stages[st].append(t)
        dl = dist(lat, 1000.0)
        H["requests"] = n
        if n:
            H["requests_ok_pct"] = round(100.0 * met / n, 3)
        if dl:
            H["request_mean_ms"], H["request_p50_ms"], H["request_p95_ms"], H["request_p99_ms"] = dl["mean"], dl["p50"], dl["p95"], dl["p99"]
        if per_sec:
            a0 = min(per_sec)
            nb = max(per_sec) - a0 + 1
            F["request_series"] = _thin([[i, per_sec.get(a0 + i, 0)] for i in range(nb)])
            H["throughput_ok_per_s"] = round(met / max(1, nb), 2)
        F["request_cdf"] = cdf(lat, 1000.0)
        if stages:
            F["stage_throughput"] = []
            for st, tl in sorted(stages.items(), key=lambda x: to_int(x[0], 0)):
                tl = [x for x in tl if x]
                span = (max(tl) - min(tl)) / 1000.0 if len(tl) > 1 else 1.0
                F["stage_throughput"].append([st, round(len(tl) / max(span, 1.0), 2)])
    wins = Counter()
    el_dur = []
    for p in run.files.get("elections", []):
        nid = node_of(p, "elections-node")
        for r in read_csv(p):
            if str(r.get("request_id", "")).startswith("fault-"):
                continue
            t = to_int(r.get("wall_ts_us"))
            if not in_win(t):
                continue
            w = to_int(r.get("winner"))
            if w == nid:
                wins[w] += 1
            d = to_int(r.get("duration_us"))
            if d is not None:
                el_dur.append(d)
    if wins:
        tw = sum(wins.values())
        H["elections"] = tw
        F["win_share"] = [[str(n), round(100.0 * c / tw, 2)] for n, c in sorted(wins.items())]
        de = dist(el_dur, 1000.0)
        if de:
            H["election_p50_ms"], H["election_p99_ms"] = de["p50"], de["p99"]

    # ---- N8 clock offsets
    clock = []
    for p in run.files.get("clock", []):
        for r in read_csv(p):
            if to_int(r.get("answered"), 0):
                clock.append({"tag": r.get("tag", ""), "from": r.get("from_host", ""), "node": r.get("node"),
                              "offset_ms": round(to_int(r.get("offset_us"), 0) / 1000.0, 3),
                              "error_ms": round(to_int(r.get("error_us"), 0) / 1000.0, 3)})
    F["clock"] = clock
    if clock:
        H["clock_offset_max_ms"] = max(abs(c["offset_ms"]) for c in clock)

    # ---- meta: commits and flags, to check "same conditions"
    metas = []
    commits = set()
    conditions = set()
    for p in run.files.get("meta", []):
        try:
            with open(p, encoding="utf-8", errors="replace") as f:
                text = f.read(20000)
        except OSError:
            continue
        metas.append({"file": os.path.relpath(p, run.path), "text": text[:4000]})
        cm = re.search(r"^command: (.*)$", text, re.M)
        if cm:
            # The settings that make two runs comparable: the command without what differs per
            # run or per PC (run ID, PC name, output folder, address, first client ID, port).
            args = cm.group(1).split()
            args = args[next((i for i, x in enumerate(args) if x.startswith("--")), len(args)):]
            keep, skip = [], False
            for x in args:
                if skip:
                    skip = False
                    continue
                if x in ("--run-id", "--pc", "--out", "--host", "--first-id", "--base-port", "--config"):
                    skip = True
                    continue
                keep.append(x)
            conditions.add(" ".join(keep))
        for m in re.finditer(r"(?:commit|version)[^\n]*?([0-9a-f]{7,40})", text, re.I):
            commits.add(m.group(1)[:10])
    A["meta"] = metas
    A["commits"] = sorted(c for c in commits if c != "unknown")
    A["conditions"] = sorted(conditions)
    if len(commits) > 1:
        A["notes"].append("this run's PCs ran different builds: %s" % ", ".join(sorted(commits)))

    ops = sum(cloud_n.values()) + total_out + n_needs + len(loadgen) + rec_all
    H["operations"] = ops
    if not any(run.files.values()):
        A["notes"].append("no known log files in this folder")
    return A


# ======================================================================== many runs

def find_runs(root):
    """Run folders under root (one level, plus one more for a 'collected/<stamp>/<run>' layout)."""
    out = []
    if not os.path.isdir(root):
        return out
    for d in sorted(os.listdir(root)):
        p = os.path.join(root, d)
        if not os.path.isdir(p) or d.startswith(".") or d in ("old-demo", "report", "reports"):
            continue
        kinds = Counter()
        size = 0
        newest = 0
        for f in files_in(p):
            k = classify(f)
            if k:
                kinds[k] += 1
                try:
                    st = os.stat(f)
                    size += st.st_size
                    newest = max(newest, st.st_mtime)
                except OSError:
                    pass
        if not kinds:
            continue
        g, rep = group_of(d)
        out.append({"name": d, "path": p, "group": g, "rep": rep, "kinds": dict(kinds), "size": size,
                    "mtime": int(newest), "analyzed": os.path.exists(os.path.join(p, CACHE_NAME))})
    return out


HEADLINE_LABELS = [
    # key, label, unit, spec metric
    ("operations", "Operations logged", "", "volume"),
    ("clients", "Clients", "", "scale"),
    ("discovery_p50_ms", "Discovery query p50", "ms", "discovery latency"),
    ("discovery_p95_ms", "Discovery query p95", "ms", "discovery latency"),
    ("discovery_p99_ms", "Discovery query p99", "ms", "discovery latency"),
    ("node_query_p50_ms", "Query handling on the node p50", "ms", "discovery latency"),
    ("digest_agree_pct", "Samples with all 3 directories equal", "%", "presence convergence"),
    ("sync_rounds", "Anti-entropy rounds", "", "presence convergence"),
    ("sync_entries_moved", "Entries moved by anti-entropy", "", "presence convergence"),
    ("peer_p50_ms", "Peer call p50", "ms", "P2P delivery latency"),
    ("peer_p95_ms", "Peer call p95", "ms", "P2P delivery latency"),
    ("peer_p99_ms", "Peer call p99", "ms", "P2P delivery latency"),
    ("request_resource_p50_ms", "RequestResource p50", "ms", "P2P delivery latency"),
    ("peer_silent_pct", "Silent peer calls", "%", "P2P delivery latency"),
    ("dup_rate_pct", "Duplicate rate (all Forward deliveries)", "%", "duplicate rate"),
    ("forward_repeat_pct", "  caught by the message-ID cache", "%", "duplicate rate"),
    ("dissem_dup_pct", "  caught by dissemination's seen-set", "%", "duplicate rate"),
    ("copies_per_message", "Forward copies per message", "", "forwarding overhead"),
    ("copies_per_client_reached", "Copies per client reached", "", "forwarding overhead"),
    ("reached_per_message", "Clients reached per message", "", "coverage"),
    ("dissem_conv_p50_ms", "Dissemination convergence p50", "ms", "dissemination"),
    ("needs", "Needs", "", "workload"),
    ("granted_pct", "Needs granted", "%", "end to end"),
    ("acquire_p50_ms", "Time to a resource p50", "ms", "end to end"),
    ("acquire_p95_ms", "Time to a resource p95", "ms", "end to end"),
    ("reconnects", "Reconnects", "", "offline"),
    ("reconcile_p50_ms", "Reconciliation delay p50", "ms", "offline reconciliation delay"),
    ("reconcile_p95_ms", "Reconciliation delay p95", "ms", "offline reconciliation delay"),
    ("conflicts_in_reconciliation", "IN_RECONCILIATION verdicts", "", "conflicts"),
    ("lease_conflicts", "Leases with a conflict (P2 log)", "", "conflicts"),
    ("notes_delivered", "Notes delivered", "", "offline"),
    ("client_faults", "Client disconnects and kills", "", "faults"),
    ("node_cpu_mean_pct", "Node CPU mean", "%", "CPU"),
    ("node_cpu_peak_pct", "Node CPU peak", "%", "CPU"),
    ("node_mem_peak_mb", "Node memory peak", "MB", "memory"),
    ("node_net_rx_mean_kbps", "Node network receive mean", "kbit/s", "network"),
    ("node_queue_mean", "Node queue mean", "", "queue"),
    ("requests", "Phase 1 requests", "", "Phase 1"),
    ("requests_ok_pct", "Phase 1 requests answered", "%", "Phase 1"),
    ("request_p50_ms", "Phase 1 request p50", "ms", "request latency"),
    ("request_p99_ms", "Phase 1 request p99", "ms", "request latency"),
    ("throughput_ok_per_s", "Phase 1 throughput", "ok/s", "throughput"),
    ("elections", "Elections", "", "elections"),
    ("election_p50_ms", "Election duration p50", "ms", "elections"),
    ("clock_offset_max_ms", "Largest node clock offset", "ms", "N8"),
]


def summarize(analyses):
    """Mean +- SD of every headline number over the runs (one group = the same conditions)."""
    rows = []
    for key, label, unit, spec in HEADLINE_LABELS:
        vals = [a["headline"].get(key) for a in analyses]
        m, sd, n = mean_sd(vals)
        if n:
            rows.append({"key": key, "label": label, "unit": unit, "spec": spec, "mean": m, "sd": sd, "n": n,
                         "values": vals})
    commits = sorted({c for a in analyses for c in a.get("commits", [])})
    notes = []
    if len(commits) > 1:
        notes.append("the runs were produced by different builds (%s): not the same conditions" % ", ".join(commits))
    conds = {c for a in analyses for c in a.get("conditions", [])}
    if len(conds) > 1:
        notes.append("the simulator ran with different settings in these runs (%s): not the same conditions" % " | ".join(sorted(conds)))
    secs = [a.get("secs") for a in analyses if a.get("secs")]
    if secs and (max(secs) - min(secs)) > 0.2 * max(secs):
        notes.append("run lengths differ by more than 20%% (%s s): check they ran under the same conditions"
                     % ", ".join("%.0f" % s for s in secs))
    return {"runs": [a["run"] for a in analyses], "rows": rows, "commits": commits, "notes": notes}


def sweeps(runs_by_group, analyses_by_run):
    """Groups named <base>-<number> (hops-2, hops-3, scale-100, ...): each headline number against the
    number, mean +- SD over the group's runs. The figure that justifies a parameter choice."""
    by_base = defaultdict(list)
    for g, names in runs_by_group.items():
        s = sweep_of(g)
        if s:
            by_base[s[0]].append((s[1], g, names))
    out = {}
    for base, items in by_base.items():
        if len(items) < 2:
            continue
        items.sort()
        series = {}
        for key, label, unit, spec in HEADLINE_LABELS:
            pts = []
            for x, g, names in items:
                m, sd, n = mean_sd([analyses_by_run[r]["headline"].get(key) for r in names if r in analyses_by_run])
                if n:
                    pts.append([x, m, sd, n])
            if len(pts) >= 2:
                series[key] = {"label": label, "unit": unit, "points": pts}
        out[base] = {"groups": [g for _, g, _ in items], "series": series}
    return out


# ======================================================================== the official tools

def find_tool(repo, name):
    for p in (os.path.join(repo, "target", "release", name), os.path.join(repo, "target", "release", name + ".exe")):
        if os.path.isfile(p):
            return p
    return None


def run_tools(repo, run_paths, python=None, timeout=600):
    """Runs P6's phase2 and phase1 and P4's directory_metrics.py on the runs; returns their text.
    A tool that is not built (or not merged yet) is reported as such, never guessed."""
    out = []
    python = python or sys.executable or "python3"
    # Each tool runs once per scenario (baseline-r1..r3 together), on the runs that hold its logs:
    # its mean +- SD must only ever mix runs under the same conditions.
    kinds = {p: {classify(f) for f in files_in(p)} for p in run_paths}
    jobs = [("phase2", "P6: Phase 2 metrics, per run and mean +- SD", {"peer_calls", "dissemination", "sim"}),
            ("phase1", "P6: Phase 1 metrics, per run and mean +- SD", {"loadgen"})]
    for name, title, needs in jobs:
        exe = find_tool(repo, name)
        groups = {}
        for p in run_paths:
            if kinds[p] & needs:
                groups.setdefault(group_of(os.path.basename(os.path.normpath(p)))[0], []).append(p)
        if not groups:
            continue  # none of the chosen runs has this tool's logs
        if not exe:
            out.append({"tool": name, "title": title, "ok": False,
                        "text": "not built: run `cargo build --release -p loadgen --bin %s`" % name})
            continue
        for group, paths in sorted(groups.items()):
            out.append(_run_tool(name, "%s (%s)" % (title, group), [exe] + paths, repo, timeout))
    script = os.path.join(repo, "scripts", "directory_metrics.py")
    if os.path.isfile(script):
        for p in run_paths:
            # P4's script reads the folders it is given (not their subfolders): give it every
            # folder of this run that holds a node's directory logs.
            dirs = sorted({os.path.dirname(f) for f in files_in(p) if classify(f) in ("digest", "directory", "dirsync")})
            if not dirs:
                out.append({"tool": "directory_metrics", "title": "P4: directory metrics (%s)" % os.path.basename(p), "ok": False,
                            "text": "no node directory logs in this run folder (collect the run with the nodes' logs)"})
                continue
            out.append(_run_tool("directory_metrics", "P4: discovery latency and presence convergence (%s)" % os.path.basename(p),
                                 [python, script] + dirs, repo, timeout))
    return out


def _run_tool(name, title, cmd, cwd, timeout):
    t = time.time()
    try:
        r = subprocess.run(cmd, cwd=cwd, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=timeout)
        text = r.stdout.decode("utf-8", "replace")
        ok = r.returncode == 0
    except subprocess.TimeoutExpired:
        text, ok = "timed out after %d s" % timeout, False
    except OSError as e:
        text, ok = "could not start: %s" % e, False
    return {"tool": name, "title": title, "ok": ok, "secs": round(time.time() - t, 1),
            "cmd": " ".join(os.path.basename(c) if i == 0 else c for i, c in enumerate(cmd)), "text": text[-200000:]}


# ======================================================================== the report bundle

def fmt(v):
    if v is None:
        return "n/a"
    if isinstance(v, float):
        return ("%.3f" % v).rstrip("0").rstrip(".") if abs(v) < 1000 else "%.0f" % v
    return str(v)


def write_report(out_dir, title, summary, analyses, tools, figures, sweep=None, by_group=None):
    """Writes a folder the report can use as is: README.md (tables with mean +- SD and run IDs),
    metrics.csv, every figure (SVG and PNG, from the browser), and the tools' outputs."""
    os.makedirs(os.path.join(out_dir, "figures"), exist_ok=True)
    os.makedirs(os.path.join(out_dir, "tools"), exist_ok=True)
    import base64
    saved = []
    for f in figures or []:
        name = re.sub(r"[^A-Za-z0-9_.-]+", "_", f.get("name") or "figure")[:80]
        if f.get("svg"):
            with open(os.path.join(out_dir, "figures", name + ".svg"), "w", encoding="utf-8") as fh:
                fh.write(f["svg"])
        if f.get("png"):
            data = f["png"].split(",", 1)[-1]
            with open(os.path.join(out_dir, "figures", name + ".png"), "wb") as fh:
                fh.write(base64.b64decode(data))
        saved.append((name, f.get("caption") or name))
    for t in tools or []:
        tname = re.sub(r"[^A-Za-z0-9_.-]+", "_", t["tool"] + "-" + t["title"])[:90]
        with open(os.path.join(out_dir, "tools", tname + ".txt"), "w", encoding="utf-8") as fh:
            fh.write("$ %s\n\n%s" % (t.get("cmd", t["tool"]), t["text"]))
    with open(os.path.join(out_dir, "metrics.csv"), "w", newline="", encoding="utf-8") as fh:
        w = csv.writer(fh)
        w.writerow(["metric", "spec_item", "unit", "mean", "sd", "runs"] + summary["runs"])
        for r in summary["rows"]:
            w.writerow([r["label"], r["spec"], r["unit"], r["mean"], r["sd"], r["n"]] + [fmt(v) for v in r["values"]])
    L = ["# %s" % title, "",
         "Generated by the RescueMesh panel on %s from the run folders below. Each number is the mean "
         "and standard deviation over the runs (one value per run is in `metrics.csv`). The tools' own "
         "outputs are in `tools/`." % time.strftime("%Y-%m-%d %H:%M"), "",
         "| Run | Length (s) | Operations | Build |", "|---|---|---|---|"]
    for a in analyses:
        L.append("| %s | %s | %s | %s |" % (a["run"], fmt(a.get("secs")), fmt(a["headline"].get("operations")),
                                             ", ".join(a.get("commits") or []) or "n/a"))
    if by_group and len(by_group) > 1:
        # One column per scenario (each = mean +- SD over that scenario's own repeats): the
        # comparison under the same conditions. Runs of different scenarios are never averaged.
        gs = sorted(by_group)
        L += ["", "| Metric | Spec item | " + " | ".join("%s (n=%d)" % (g, len(by_group[g]["runs"])) for g in gs) + " |",
              "|---|---|" + "---|" * len(gs)]
        keys = [k for k, _, _, _ in HEADLINE_LABELS]
        lab = {k: (l, u, sp) for k, l, u, sp in HEADLINE_LABELS}
        for k in keys:
            cells = []
            for g in gs:
                r = next((x for x in by_group[g]["rows"] if x["key"] == k), None)
                cells.append("%s ± %s" % (fmt(r["mean"]), fmt(r["sd"])) if r else "n/a")
            if any(c != "n/a" for c in cells):
                l, u, sp = lab[k]
                L.append("| %s%s | %s | %s |" % (l, " (%s)" % u if u else "", sp, " | ".join(cells)))
    else:
        L += ["", "| Metric | Spec item | Mean | SD | Runs |", "|---|---|---|---|---|"]
        for r in summary["rows"]:
            unit = (" " + r["unit"]) if r["unit"] else ""
            L.append("| %s | %s | %s%s | %s | %d |" % (r["label"], r["spec"], fmt(r["mean"]), unit, fmt(r["sd"]), r["n"]))
    if summary["notes"]:
        L += ["", "**Conditions:** " + "; ".join(summary["notes"])]
    if sweep:
        for base, sw in sweep.items():
            L += ["", "## Sweep: %s (%s)" % (base, ", ".join(sw["groups"])), "",
                  "| Metric | " + " | ".join(sw["groups"]) + " |", "|---|" + "---|" * len(sw["groups"])]
            for key, s in sw["series"].items():
                cells = {p[0]: "%s ± %s" % (fmt(p[1]), fmt(p[2])) for p in s["points"]}
                xs = [sweep_of(g)[1] for g in sw["groups"]]
                L.append("| %s | %s |" % (s["label"], " | ".join(cells.get(x, "n/a") for x in xs)))
    if saved:
        L += ["", "## Figures", ""]
        for name, cap in saved:
            L += ["![%s](figures/%s.png)" % (cap, name), "", "*%s*" % cap, ""]
    with open(os.path.join(out_dir, "README.md"), "w", encoding="utf-8") as fh:
        fh.write("\n".join(L) + "\n")
    return out_dir


# ======================================================================== command line

def main(argv):
    if not argv:
        print(__doc__)
        return 0
    if argv[0] == "--list":
        for r in find_runs(argv[1] if len(argv) > 1 else "results"):
            print("%-28s group=%-20s %8.1f MB  %s" % (r["name"], r["group"], r["size"] / 1e6,
                                                     ", ".join("%s:%d" % kv for kv in sorted(r["kinds"].items()))))
        return 0
    analyses = [analyze(p) for p in argv]
    for a in analyses:
        print("== %s (%s s)" % (a["run"], fmt(a.get("secs"))))
        for key, label, unit, _ in HEADLINE_LABELS:
            if key in a["headline"]:
                print("  %-40s %s %s" % (label, fmt(a["headline"][key]), unit))
        for n in a["notes"]:
            print("  NOTE: " + n)
    if len(analyses) > 1:
        s = summarize(analyses)
        print("== mean +- SD over %d runs" % len(analyses))
        for r in s["rows"]:
            print("  %-40s %s +- %s %s (n=%d)" % (r["label"], fmt(r["mean"]), fmt(r["sd"]), r["unit"], r["n"]))
        for n in s["notes"]:
            print("  NOTE: " + n)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1:]))
