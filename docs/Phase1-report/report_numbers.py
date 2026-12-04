"""Computes every report number for one run from its raw CSVs.

Definitions follow crates/loadgen/src/bin/{stats,elections,failover}.rs:
nearest-rank percentiles, latency of ok requests only, elections merged by
(request_id, round), failover = caught requests (ok, live executor, attempts > 1,
overlapping the mute), reroute, recovery = first READY after the mute - mute end.
Node-side rows are kept only inside the clients' window [first send, last reply].

usage: python -I analyze.py NAME OUTDIR --clients a.csv b.csv ... --nodes DIR1 DIR2 DIR3
"""
import argparse, csv, glob, json, math, os, statistics
from collections import defaultdict, Counter

def pct(sorted_vals, p):
    if not sorted_vals:
        return None
    rank = math.ceil(p / 100 * len(sorted_vals))
    return sorted_vals[min(max(rank, 1), len(sorted_vals)) - 1]

def summary(vals):
    v = sorted(vals)
    if not v:
        return None
    return dict(n=len(v), mean=statistics.fmean(v), sd=statistics.pstdev(v), p50=pct(v, 50),
                p95=pct(v, 95), p99=pct(v, 99), max=v[-1], min=v[0])

def ms(x):
    return None if x is None else round(x / 1000, 2)

def jain(wins):
    s = sum(wins)
    q = sum(w * w for w in wins)
    return s * s / (len(wins) * q) if q else None

ap = argparse.ArgumentParser()
ap.add_argument("name")
ap.add_argument("outdir")
ap.add_argument("--clients", nargs="+", required=True)
ap.add_argument("--nodes", nargs="*", default=[])
ap.add_argument("--stage-clients", default="")  # per machine, e.g. 2,4,8,16,32
a = ap.parse_args()
os.makedirs(a.outdir, exist_ok=True)
out = {"name": a.name}

# ---------------- client side ----------------
reqs = {}            # request_id -> (machine, send_us, lat_us, ok, attempts, executor)
rows = []
for m, path in enumerate(a.clients):
    with open(path, newline="") as f:
        for r in csv.DictReader(f):
            send_us = int(r["timestamp"]) * 1000
            lat = int(r["latency_us"])
            ex = int(r["executor_node"]) if r["executor_node"] else None
            rec = dict(m=m, send=send_us, lat=lat, status=r["status"], ok=r["status"] == "ok",
                       assigned=r.get("assigned") == "true", stage=int(r.get("stage") or 0),
                       attempts=int(r.get("attempts") or 1), ex=ex, outcome=r.get("outcome", ""))
            rows.append(rec)
            reqs[r["request_id"]] = rec

t0 = min(r["send"] for r in rows)
t1 = max(r["send"] + r["lat"] for r in rows)

def client_block(rs):
    ok = [r for r in rs if r["ok"]]
    lat = summary([r["lat"] for r in ok])
    if not rs:
        return None
    s0 = min(r["send"] for r in rs); s1 = max(r["send"] + r["lat"] for r in rs)
    dur = (s1 - s0) / 1e6
    return dict(
        requests=len(rs), ok=len(ok),
        timeout=sum(r["status"] == "timeout" for r in rs), error=sum(r["status"] == "error" for r in rs),
        unassigned=sum(1 for r in ok if not r["assigned"]),
        retried=sum(1 for r in ok if r["attempts"] > 1),
        attempts=dict(Counter(r["attempts"] for r in rs)),
        outcomes=dict(Counter(r["outcome"] for r in rs)),
        reliability_pct=100 * len(ok) / len(rs),
        duration_s=dur, throughput_ok_s=len(ok) / dur if dur else None,
        by_executor=dict(Counter(r["ex"] for r in ok)),
        lat_ms={k: (ms(v) if k not in ("n",) else v) for k, v in (lat or {}).items()},
        mean_ci95_ms=(ms(1.96 * lat["sd"] / math.sqrt(lat["n"])) if lat else None),
        t0=s0, t1=s1)

out["client"] = client_block(rows)
out["client_per_machine"] = [client_block([r for r in rows if r["m"] == m]) for m in range(len(a.clients))]

stages = sorted({r["stage"] for r in rows})
stage_win = {}
per_machine = [int(x) for x in a.stage_clients.split(",")] if a.stage_clients else []
if len(stages) > 1:
    out["stages"] = {}
    for i, s in enumerate(stages):
        rs = [r for r in rows if r["stage"] == s]
        b = client_block(rs)
        b["clients_total"] = per_machine[i] * len(a.clients) if per_machine else None
        out["stages"][s] = b
        stage_win[s] = (b["t0"], b["t1"])

# 10-minute windows (long fixed-rate runs): stability across the run
if len(stages) <= 1 and (t1 - t0) > 1800e6:
    w = 600e6
    buckets = defaultdict(list)
    for r in rows:
        buckets[int((r["send"] - t0) // w)].append(r)
    out["windows_10min"] = {k: dict(requests=len(v), ok=sum(x["ok"] for x in v),
                                    retried=sum(x["attempts"] > 1 for x in v),
                                    p50=ms(pct(sorted(x["lat"] for x in v if x["ok"]), 50)),
                                    p99=ms(pct(sorted(x["lat"] for x in v if x["ok"]), 99)),
                                    ok_s=sum(x["ok"] for x in v) / (w / 1e6)) for k, v in sorted(buckets.items())}

def stage_of(ts):
    for s, (lo, hi) in stage_win.items():
        if lo <= ts <= hi:
            return s
    return None

inwin = lambda ts: t0 <= ts <= t1

# ---------------- node side ----------------
if a.nodes:
    # elections
    views = []
    for d in a.nodes:
        for p in glob.glob(os.path.join(d, "elections-node*.csv")):
            with open(p, newline="") as f:
                for r in csv.DictReader(f):
                    ts = int(r["wall_ts_us"])
                    if not inwin(ts):
                        continue
                    views.append(dict(node=int(r["node_id"]), rid=r["request_id"], rnd=int(r["round"]),
                                      winner=int(r["winner"]) if r["winner"] else None,
                                      dur=int(r["duration_us"]), full=r["waited_full_t"] == "true",
                                      late=int(r["late_bids"]), split=int(r["split_decision"]),
                                      calls=int(r["bid_calls_sent"]), ts=ts,
                                      nbids=len(r["bids"].split(";")) if r["bids"] else 0))
    merged = {}
    for v in views:
        e = merged.setdefault((v["rid"], v["rnd"]), dict(votes=Counter(), first=v["ts"], calls=0, nviews=0))
        if v["winner"] is not None:
            e["votes"][v["winner"]] += 1
        e["first"] = min(e["first"], v["ts"]); e["calls"] += v["calls"]; e["nviews"] += 1
    for e in merged.values():
        e["winner"] = max(e["votes"].items(), key=lambda kv: (kv[1], -kv[0]))[0] if e["votes"] else None
        e["disagreed"] = len(e["votes"]) > 1

    def election_block(vs, es):
        if not vs:
            return None
        dec = [e for e in es if e["winner"] is not None]
        wins = Counter(e["winner"] for e in dec)
        nodes = sorted(wins)
        d = summary([v["dur"] for v in vs])
        span = (max(v["ts"] for v in vs) - min(v["ts"] for v in vs)) / 1e6 or 1
        return dict(
            elections=len(es), per_s=len(es) / span, reelections=sum(1 for k in es if k.get("rnd", 0) > 0),
            disagreed=sum(e["disagreed"] for e in es), splits=sum(v["split"] for v in vs),
            late_bids=sum(v["late"] for v in vs), no_winner=sum(e["winner"] is None for e in es),
            views=len(vs), dur_ms={k: (ms(x) if k != "n" else x) for k, x in d.items()},
            full_t_pct=100 * sum(v["full"] for v in vs) / len(vs),
            bids_per_view=statistics.fmean(v["nbids"] for v in vs),
            calls_mean=statistics.fmean(e["calls"] for e in es), calls_min=min(e["calls"] for e in es),
            calls_max=max(e["calls"] for e in es),
            calls_dist=dict(Counter(e["calls"] for e in es).most_common(6)),
            wins={n: wins[n] for n in nodes}, share_pct={n: 100 * wins[n] / len(dec) for n in nodes},
            jain=jain([wins[n] for n in (1, 2, 3)]))

    for k, e in merged.items():
        e["rnd"] = k[1]
    out["elections"] = election_block(views, list(merged.values()))
    if stage_win:
        out["elections_by_stage"] = {}
        for s in stage_win:
            vs = [v for v in views if stage_of(v["ts"]) == s]
            es = [e for e in merged.values() if stage_of(e["first"]) == s]
            out["elections_by_stage"][s] = election_block(vs, es)

    # request log: snapshot / commit cost
    snap, com, end = defaultdict(dict), defaultdict(dict), defaultdict(dict)
    commit_detail = Counter(); end_detail = Counter(); snap_detail = Counter()
    for d in a.nodes:
        for p in glob.glob(os.path.join(d, "requests-node*.csv")):
            with open(p, newline="") as f:
                for r in csv.DictReader(f):
                    ts = int(r["wall_ts_us"])
                    if not inwin(ts):
                        continue
                    n = int(r["node_id"]); ev = r["event"]
                    if ev == "SNAPSHOT":
                        snap_detail[r["detail"]] += 1
                        if r["detail"] == "ok":
                            snap[n].setdefault(r["request_id"], []).append(int(r["duration_us"]))
                    elif ev == "COMMIT":
                        commit_detail[r["detail"]] += 1
                        com[n].setdefault(r["request_id"], []).append((int(r["duration_us"]), ts, r["detail"]))
                    elif ev == "END":
                        end_detail[r["detail"]] += 1
                        end[n][r["request_id"]] = (int(r["duration_us"]), ts, r["detail"])
                    elif ev == "START":
                        end[n].setdefault("__start__", {})[r["request_id"]] = ts

    def state_block(filter_stage=None):
        sd, cd, shares, ed, replans = [], [], [], [], []
        cnt = Counter()
        for n in end:
            for rid, commits in com[n].items():
                if filter_stage is not None and stage_of(commits[-1][1]) != filter_stage:
                    continue
                for dur, ts, det in commits:   # every attempt, re-plans included
                    cnt[det] += 1
                    cd.append(dur)
                snaps = snap[n].get(rid, [])
                sd += snaps
                if commits[-1][2] == "committed" and rid in end[n]:
                    e = end[n][rid][0]
                    ed.append(e); replans.append(len(commits))
                    if e > 0:   # all store time of this request on its winner / node-side request time
                        shares.append((sum(snaps) + sum(c[0] for c in commits)) / e)
        tot = sum(cnt.values())
        return dict(snapshot_ms={k: (ms(x) if k != "n" else x) for k, x in (summary(sd) or {}).items()},
                    commit_ms={k: (ms(x) if k != "n" else x) for k, x in (summary(cd) or {}).items()},
                    node_end_ms={k: (ms(x) if k != "n" else x) for k, x in (summary(ed) or {}).items()},
                    store_share_median_pct=100 * pct(sorted(shares), 50) if shares else None,
                    store_share_mean_pct=100 * statistics.fmean(shares) if shares else None,
                    commit_outcomes=dict(cnt),
                    commits_per_committed_request=statistics.fmean(replans) if replans else None,
                    resource_taken_pct=100 * cnt["resource_taken"] / tot if tot else None)

    out["state"] = state_block()
    out["state_details"] = dict(commit=dict(commit_detail), end=dict(end_detail), snapshot=dict(snap_detail))
    if stage_win:
        out["state_by_stage"] = {s: state_block(s) for s in stage_win}

    # clock offset bounds per (client machine, node): theta = node clock - client clock
    starts = {n: end[n].get("__start__", {}) for n in end}
    lo_b, hi_b = defaultdict(lambda: -1e18), defaultdict(lambda: 1e18)
    for rid, r in reqs.items():
        for n, st in starts.items():
            t = st.get(rid)
            if t is not None:
                hi_b[(r["m"], n)] = min(hi_b[(r["m"], n)], t - r["send"])
        if r["ok"] and r["ex"] in end and rid in end[r["ex"]] and r["attempts"] == 1:
            e = end[r["ex"]][rid]
            lo_b[(r["m"], r["ex"])] = max(lo_b[(r["m"], r["ex"])], e[1] - (r["send"] + 1000 + r["lat"]))
    out["clock_offset_ms"] = {f"client{m}-node{n}": (round(lo_b[(m, n)] / 1000, 1), round(hi_b[(m, n)] / 1000, 1))
                              for (m, n) in sorted(hi_b)}

    # node metrics: queue / cpu / load score
    met = []
    for d in a.nodes:
        for p in glob.glob(os.path.join(d, "node_metrics-node*.csv")):
            with open(p, newline="") as f:
                for r in csv.DictReader(f):
                    ts = int(r["wall_ts_us"])
                    if inwin(ts):
                        met.append(dict(node=int(r["node_id"]), ts=ts, q=int(r["queue_len"]),
                                        cpu=float(r["cpu_pct"]), svc=float(r["service_ms"]), load=float(r["load_score"])))

    def met_block(ms_):
        if not ms_:
            return None
        o = {}
        for n in sorted({x["node"] for x in ms_}):
            xs = [x for x in ms_ if x["node"] == n]
            o[n] = dict(q_mean=statistics.fmean(x["q"] for x in xs), q_max=max(x["q"] for x in xs),
                        cpu_mean=statistics.fmean(x["cpu"] for x in xs), cpu_max=max(x["cpu"] for x in xs),
                        svc_mean=statistics.fmean(x["svc"] for x in xs),
                        load_mean=statistics.fmean(x["load"] for x in xs))
        return o
    out["metrics"] = met_block(met)
    if stage_win:
        out["metrics_by_stage"] = {s: met_block([x for x in met if stage_of(x["ts"]) == s]) for s in stage_win}

    # sysmon: memory and network
    sm = []
    for d in a.nodes:
        for p in glob.glob(os.path.join(d, "sysmon-node*.csv")):
            with open(p, newline="") as f:
                rd = list(csv.DictReader(f))
            pts = [(int(r["wall_ts_ms"]) * 1000, r) for r in rd]
            node = int(rd[0]["node_id"]) if rd else None
            def rate(lo, hi):
                win = [(t, r) for t, r in pts if lo <= t <= hi]
                if len(win) < 2:
                    return None
                (ta, ra), (tb, rb) = win[0], win[-1]
                dt = (tb - ta) / 1e6
                b = (int(rb["lan_rx_bytes"]) - int(ra["lan_rx_bytes"]) + int(rb["lan_tx_bytes"]) - int(ra["lan_tx_bytes"]))
                return dict(lan_kB_s=b / dt / 1000,
                            node_rss_MB_max=max(int(r["node_rss_kb"]) for _, r in win) / 1024,
                            weed_rss_MB_max=max(int(r["weed_rss_kb"]) for _, r in win) / 1024)
            entry = dict(node=node, run=rate(t0, t1))
            if stage_win:
                entry["stages"] = {s: rate(*w) for s, w in stage_win.items()}
            # idle after the run (nodes still up, no clients): heartbeat + SeaweedFS background traffic
            after = [t for t, _ in pts if t > t1 + 120e6]
            if len(after) > 60:
                entry["idle_after"] = rate(t1 + 120e6, after[-1])
                entry["idle_after_s"] = (after[-1] - t1 - 120e6) / 1e6
            sm.append(entry)
    out["sysmon"] = sm

    # faults
    flog = []
    for d in a.nodes:
        for p in glob.glob(os.path.join(d, "faults-node*.csv")):
            with open(p, newline="") as f:
                flog += list(csv.DictReader(f))
    failures, open_ = [], {}
    peer_down, ready = [], []
    for r in sorted(flog, key=lambda r: int(r["wall_ts_us"])):
        ts = int(r["wall_ts_us"]); ev = r["event"]; n = int(r["node_id"])
        if ev == "PEER_DOWN":
            peer_down.append((int(r["peer_id"]), ts, n))
        elif ev == "READY":
            ready.append((n, ts))
        elif ev == "MUTE_START":
            f_ = dict(node=n, start=ts, end=ts + int(r["duration_ms"] or 0) * 1000, ended=False, dur_ms=int(r["duration_ms"] or 0))
            open_[(n, r["fault_id"])] = f_; failures.append(f_)
        elif ev == "MUTE_END" and (n, r["fault_id"]) in open_:
            f_ = open_.pop((n, r["fault_id"])); f_["end"] = ts; f_["ended"] = True
    failures.sort(key=lambda f: f["start"])

    def recover(f):
        if not f["ended"]:
            return None
        rs = [t for (n, t) in ready if n == f["node"] and t >= f["start"]]
        return min(rs) - f["end"] if rs else None

    def detect(f):
        ds = [t for (p, t, _) in peer_down if p == f["node"] and f["start"] <= t <= f["end"]]
        return min(ds) - f["start"] if ds else None

    false_susp = [(p, t, n) for (p, t, n) in peer_down
                  if not any(f["node"] == p and f["start"] <= t <= f["end"] + 200e3 for f in failures)]
    out["faults_all_log"] = dict(
        mutes=len(failures), span_h=((failures[-1]["start"] - failures[0]["start"]) / 3.6e9) if failures else 0,
        detection_ms=summary([detect(f) / 1000 for f in failures if detect(f) is not None]),
        recovery_ms=summary([recover(f) / 1000 for f in failures if recover(f) is not None]),
        undetected=[f["dur_ms"] for f in failures if detect(f) is None],
        peer_down=len(peer_down), false_suspicions=len(false_susp),
        false_in_run=sum(1 for (_, t, _) in false_susp if inwin(t)))
    idle = [f for f in failures if f["start"] > t1 + 120e6]
    out["faults_idle_after_run"] = dict(
        mutes=len(idle),
        detection_ms=summary([detect(f) / 1000 for f in idle if detect(f) is not None]),
        recovery_ms=summary([recover(f) / 1000 for f in idle if recover(f) is not None]))

    run_f = [f for f in failures if t0 <= f["start"] <= t1]
    import bisect
    by_send = sorted(rows, key=lambda r: r["send"]); sends = [r["send"] for r in by_send]
    el_sorted = sorted(merged.values(), key=lambda e: e["first"]); el_ts = [e["first"] for e in el_sorted]
    def near(lo, hi):   # rows sent in [lo - 7 s, hi]: a request lasts at most ~6.1 s
        return by_send[bisect.bisect_left(sends, lo - 7_000_000):bisect.bisect_right(sends, hi)]
    ok_rows = [r for r in rows if r["ok"]]
    res = []
    for i, f in enumerate(run_f):
        cand = [r for r in near(f["start"], f["end"]) if r["ok"]]
        caught = sorted(r["lat"] for r in cand if r["ex"] != f["node"] and r["attempts"] > 1
                        and r["send"] <= f["end"] and r["send"] + r["lat"] >= f["start"])
        answers = [r["send"] + r["lat"] for r in cand if r["ex"] != f["node"]
                   and (r["send"] >= f["start"] or (r["send"] + r["lat"] >= f["start"] and r["attempts"] > 1))
                   and r["send"] + r["lat"] <= f["end"]]
        det = detect(f)
        # requests sent after the mute began but before it was detected: the "silent node" cost
        pre = sorted(r["lat"] for r in cand if r["attempts"] == 1 and det is not None
                     and f["start"] <= r["send"] <= f["start"] + det)
        post = sorted(r["lat"] for r in cand if r["attempts"] == 1 and det is not None
                      and f["start"] + det < r["send"] <= f["end"])
        rdy = recover(f)
        hi_ = f["end"] + (rdy or 0)
        won_before_ready = sum(1 for e in el_sorted[bisect.bisect_left(el_ts, f["start"]):bisect.bisect_left(el_ts, hi_)]
                               if e["winner"] == f["node"])
        lost_in = sum(1 for r in near(f["start"], f["end"]) if not r["ok"] and r["send"] <= f["end"] and r["send"] + r["lat"] >= f["start"])
        res.append(dict(node=f["node"], dur_s=(f["end"] - f["start"]) / 1e6, detection_ms=None if det is None else det / 1000,
                        caught=len(caught), failover_median_s=(pct(caught, 50) / 1e6) if caught else None,
                        failover_max_s=(caught[-1] / 1e6) if caught else None,
                        reroute_ms=(min(answers) - f["start"]) / 1000 if answers else None,
                        recovery_ms=None if rdy is None else rdy / 1000, won_before_ready=won_before_ready,
                        pre_detect_n=len(pre), pre_detect_p50_ms=ms(pct(pre, 50)), pre_detect_max_ms=ms(pre[-1]) if pre else None,
                        post_detect_p50_ms=ms(pct(post, 50)), lost=lost_in))
    if res:
        allc = []
        for f in run_f:
            allc += [r["lat"] for r in near(f["start"], f["end"]) if r["ok"] and r["ex"] != f["node"] and r["attempts"] > 1
                     and r["send"] <= f["end"] and r["send"] + r["lat"] >= f["start"]]
        # elections during mutes: calls with one node down
        mute_calls = []
        for f in run_f:
            lo_ = f["start"] + (detect(f) or 0)
            mute_calls += [e["calls"] for e in el_sorted[bisect.bisect_left(el_ts, lo_):bisect.bisect_right(el_ts, f["end"])]]
        # latency before / during / after (failover.rs windows)
        B, D, A = [], [], []
        for i, f in enumerate(run_f):
            ln = f["end"] - f["start"]
            prev_end = run_f[i - 1]["end"] if i else 0
            nxt = run_f[i + 1]["start"] if i + 1 < len(run_f) else 1e30
            lo = max(f["start"] - ln, prev_end); hi = min(f["end"] + ln, nxt)
            for r in near(lo, hi):
                if not r["ok"]:
                    continue
                s, e = r["send"], r["send"] + r["lat"]
                if s <= f["end"] and e >= f["start"]:
                    D.append(r["lat"])
                elif s >= lo and e < f["start"]:
                    B.append(r["lat"])
                elif s > f["end"] and e <= hi:
                    A.append(r["lat"])
        f_in = set()
        for f in run_f:
            for r in near(f["start"], f["end"]):
                if r["send"] <= f["end"] and r["send"] + r["lat"] >= f["start"]:
                    f_in.add(id(r))
        nofail = [r for r in rows if id(r) not in f_in]
        withfail = [r for r in rows if id(r) in f_in]
        out["failures_in_run"] = dict(
            mutes=len(res), by_node=dict(Counter(x["node"] for x in res)),
            mute_s=summary([x["dur_s"] for x in res]),
            detection_ms=summary([x["detection_ms"] for x in res if x["detection_ms"] is not None]),
            undetected=sum(1 for x in res if x["detection_ms"] is None),
            with_caught=sum(1 for x in res if x["caught"]), caught_total=len(allc),
            failover_per_mute_median_s=summary([x["failover_median_s"] for x in res if x["failover_median_s"]]),
            failover_all_caught_s={k: (v / 1e6 if k != "n" else v) for k, v in (summary(allc) or {}).items()},
            reroute_ms=summary([x["reroute_ms"] for x in res if x["reroute_ms"] is not None]),
            recovery_ms=summary([x["recovery_ms"] for x in res if x["recovery_ms"] is not None]),
            won_before_ready_total=sum(x["won_before_ready"] for x in res),
            pre_detect_p50_ms=summary([x["pre_detect_p50_ms"] for x in res if x["pre_detect_p50_ms"] is not None]),
            pre_detect_max_ms=max([x["pre_detect_max_ms"] for x in res if x["pre_detect_max_ms"] is not None], default=None),
            post_detect_p50_ms=summary([x["post_detect_p50_ms"] for x in res if x["post_detect_p50_ms"] is not None]),
            calls_one_down=dict(mean=statistics.fmean(mute_calls) if mute_calls else None, n=len(mute_calls),
                                dist=dict(Counter(mute_calls).most_common(5))),
            lat_before_ms={k: (ms(v) if k != "n" else v) for k, v in (summary(B) or {}).items()},
            lat_during_ms={k: (ms(v) if k != "n" else v) for k, v in (summary(D) or {}).items()},
            lat_after_ms={k: (ms(v) if k != "n" else v) for k, v in (summary(A) or {}).items()},
            scenario_no_failure=dict(n=len(nofail), ok=sum(r["ok"] for r in nofail), retried=sum(r["attempts"] > 1 for r in nofail)),
            scenario_one_down=dict(n=len(withfail), ok=sum(r["ok"] for r in withfail), retried=sum(r["attempts"] > 1 for r in withfail)),
            lost=sum(x["lost"] for x in res))
        with open(os.path.join(a.outdir, f"{a.name}-failures.csv"), "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=list(res[0].keys())); w.writeheader(); w.writerows(res)

def clean(o):
    if isinstance(o, dict):
        return {str(k): clean(v) for k, v in o.items()}
    if isinstance(o, list):
        return [clean(v) for v in o]
    if isinstance(o, float):
        return round(o, 4)
    return o

with open(os.path.join(a.outdir, f"{a.name}.json"), "w") as f:
    json.dump(clean(out), f, indent=1)
print("wrote", a.name)
