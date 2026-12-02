#!/usr/bin/env python3
"""N2: after a write through gateway 1 returns, does an immediate read through gateways 2 and 3 see it?

Per iteration: a fresh key is created through the first cloud PC's gateway (If-None-Match: *, as the
nodes write). As soon as that PUT returns OK, ONE GET goes to each of the other two gateways at the
same time (no retries). Each read is:
  ok            200 with the written bytes
  stale_404     404: the object is not visible there yet
  stale_bytes   200 with other bytes
  error         anything else (timeout, 5xx, ...): not counted as stale
A stale read is then retried every 50 ms for up to 5 s, and the lag from the PUT returning until it
reads correctly is recorded (or "never" within 5 s).

Raw: iterations.jsonl, one row per iteration. Summary: stale counts per reading gateway (404 and
wrong bytes apart), lag, per repeat and as mean / SD / min-max over the repeats.

  python3 scripts/lab/n2_stale.py                 # 2,000 iterations x 3 repeats
"""

import argparse
import concurrent.futures as cf
import os
import sys
import threading
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lablib as L  # noqa: E402

_tl = threading.local()


def reader_gateway(url, timeout):
    """One keep-alive connection per reader thread and gateway."""
    d = getattr(_tl, "gws", None)
    if d is None:
        d = _tl.gws = {}
    if url not in d:
        d[url] = L.Gateway(url, timeout)
    return d[url]


def classify_read(st, data, body, err):
    if st == 200 and data == body:
        return "ok"
    if st == 404:
        return "stale_404"
    if st == 200:
        return "stale_bytes"
    return "error"


def read_once_then_follow(url, key, body, t_put_end, a):
    gw = reader_gateway(url, a.timeout)
    t0 = time.perf_counter()
    st, _, data, err = gw.call("GET", key)
    first = {"class": classify_read(st, data, body, err), "status": st,
             "ms": round((time.perf_counter() - t0) * 1000, 2),
             "after_put_ms": round((t0 - t_put_end) * 1000, 2)}
    if err:
        first["error"] = err
    if first["class"] in ("stale_404", "stale_bytes"):
        retries = 0
        deadline = t_put_end + a.follow_s
        first["lag_ms"] = None  # None = still stale after follow_s
        while time.perf_counter() < deadline:
            time.sleep(a.follow_every_s)
            retries += 1
            st2, _, data2, err2 = gw.call("GET", key)
            if st2 == 200 and data2 == body:
                first["lag_ms"] = round((time.perf_counter() - t_put_end) * 1000, 1)
                break
        first["retries"] = retries
    return first


def one_repeat(lab, a, run, rep, run_tag, pool):
    writer = lab.cloud[0]
    readers = lab.cloud[1:]
    bucket = lab.bucket("n2")
    wgw = L.Gateway(writer.gateway, a.timeout)
    st_ = {"iterations": 0, "write_failed": 0,
           "per_gateway": {p.name: {"ok": 0, "stale_404": 0, "stale_bytes": 0, "error": 0, "never_fresh": 0,
                                    "lags_ms": []} for p in readers}}
    t_rep = time.time()
    for i in range(a.iterations):
        key = "/%s/n2/%s/r%d/%06d" % (bucket, run_tag, rep, i)
        body = ("n2-%s-%d-%d-%s" % (run_tag, rep, i, uuid.uuid4().hex)).encode()
        t0 = time.perf_counter()
        st, _, data, err = wgw.call("PUT", key, body=body,
                                    headers={"If-None-Match": "*", "Content-Type": "application/octet-stream"})
        t_put_end = time.perf_counter()
        row = {"repeat": rep, "i": i, "key": key, "put_status": st, "put_ms": round((t_put_end - t0) * 1000, 2)}
        st_["iterations"] += 1
        if not 200 <= st < 300:
            st_["write_failed"] += 1
            row["put_error"] = err or data[:120].decode(errors="replace")
            run.row("iterations.jsonl", row)
            continue
        futs = {p.name: pool.submit(read_once_then_follow, p.gateway, key, body, t_put_end, a) for p in readers}
        row["reads"] = {}
        for name, f in futs.items():
            r = f.result()
            row["reads"][name] = r
            g = st_["per_gateway"][name]
            g[r["class"]] += 1
            if r["class"] in ("stale_404", "stale_bytes"):
                if r["lag_ms"] is None:
                    g["never_fresh"] += 1
                else:
                    g["lags_ms"].append(r["lag_ms"])
        run.row("iterations.jsonl", row)
        if a.progress and (i + 1) % a.progress == 0:
            print("  rep %d: %d/%d, stale %s (%.0f s)" % (
                rep, i + 1, a.iterations,
                {n: g["stale_404"] + g["stale_bytes"] for n, g in st_["per_gateway"].items()}, time.time() - t_rep),
                flush=True)
    wgw.close()
    for name, g in st_["per_gateway"].items():
        lags = g.pop("lags_ms")
        g["stale"] = g["stale_404"] + g["stale_bytes"]
        reads = g["ok"] + g["stale"]
        g["stale_rate"] = round(g["stale"] / reads, 6) if reads else None
        g["lag_ms"] = {"n": len(lags), "p50": L.pct(lags, 50), "p99": L.pct(lags, 99), "max": max(lags) if lags else None}
    st_["wall_s"] = round(time.time() - t_rep, 1)
    return st_


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    L.common_args(ap)
    ap.add_argument("--iterations", type=int, default=2000, help="writes per repeat (default 2000)")
    ap.add_argument("--follow-s", type=float, default=5.0, help="after a stale read, retry for up to this long (default 5)")
    ap.add_argument("--follow-every-s", type=float, default=0.05, help="retry interval after a stale read (default 0.05)")
    ap.add_argument("--timeout", type=float, default=5.0, help="per-request timeout, seconds (default 5)")
    ap.add_argument("--progress", type=int, default=500)
    ap.add_argument("--no-reset", action="store_true", help="do not reset the test bucket between repeats")
    a = ap.parse_args()
    lab = L.Lab(a.config)
    run = L.Run("n2", a, lab)
    run.event("plan", writer=lab.cloud[0].name, readers=[p.name for p in lab.cloud[1:]],
              iterations=a.iterations, repeats=a.repeats)
    L.confirm_start(a, "N2: write through %s, read at once through %s; %d iterations, %d repeat(s)." % (
        lab.cloud[0].name, ", ".join(p.name for p in lab.cloud[1:]), a.iterations, a.repeats))
    run_tag = uuid.uuid4().hex[:8]
    reps = []
    with cf.ThreadPoolExecutor(max_workers=2) as pool:
        for rep in range(1, a.repeats + 1):
            if L.wait_gateways([p.gateway for p in lab.cloud], up=True, max_s=60) is None:
                raise SystemExit("not all 3 gateways answer")
            if a.no_reset:
                L.ensure_bucket(lab.cloud[0].gateway, lab.bucket("n2"))
            else:
                L.reset_bucket(lab, lab.bucket("n2"), run)
            run.event("repeat_start", repeat=rep)
            r = one_repeat(lab, a, run, rep, run_tag, pool)
            reps.append(r)
            run.event("repeat_done", repeat=rep, write_failed=r["write_failed"],
                      stale={n: g["stale"] for n, g in r["per_gateway"].items()})

    agg = {}
    md = ["# N2 stale reads: %s" % run.run_id, "",
          "Write through %s, one immediate GET through each other gateway; %d iterations, %d repeat(s). "
          "Stale = 404 or wrong bytes; a stale read is followed every %d ms for up to %.0f s." % (
              lab.cloud[0].name, a.iterations, len(reps), int(a.follow_every_s * 1000), a.follow_s), "",
          "| repeat | reader | ok | stale 404 | stale bytes | error | never fresh in %.0f s | lag p50 / p99 / max ms |" % a.follow_s,
          "|---|---|---|---|---|---|---|---|"]
    for i, r in enumerate(reps, 1):
        for n, g in r["per_gateway"].items():
            md.append("| %d | %s | %d | %d | %d | %d | %d | %s / %s / %s |" % (
                i, n, g["ok"], g["stale_404"], g["stale_bytes"], g["error"], g["never_fresh"],
                g["lag_ms"]["p50"], g["lag_ms"]["p99"], g["lag_ms"]["max"]))
    md.append("")
    for n in reps[0]["per_gateway"]:
        d = {k: L.describe([r["per_gateway"][n][k] for r in reps])
             for k in ("stale", "stale_404", "stale_bytes", "error", "never_fresh", "stale_rate")}
        agg[n] = d
        md.append("- %s stale reads: %s" % (n, L.fmt_desc(d["stale"])))
        md.append("- %s stale rate: %s" % (n, L.fmt_desc(d["stale_rate"])))
    agg["write_failed"] = L.describe([r["write_failed"] for r in reps])
    md.append("- failed writes (skipped): %s" % L.fmt_desc(agg["write_failed"]))
    run.finish({"test": "n2", "run_id": run.run_id, "writer": lab.cloud[0].name, "iterations": a.iterations,
                "repeats": len(reps), "results": agg, "per_repeat": reps}, "\n".join(md) + "\n")


if __name__ == "__main__":
    main()
