#!/usr/bin/env python3
"""P4 storage investigation: do S3 conditional PUTs have exactly one winner across 3 gateways?

Standard library only (runs on the lab PCs and in the docker `tools` container). Not part of the
Rust build.

Per trial, one writer thread per gateway (3 in the lab) is released from a barrier at the same
moment and PUTs the same key:

  create  fresh key, `If-None-Match: *`               -> exactly one 2xx expected, the rest 412
  cas     key pre-written once (ETag E), `If-Match: E` -> exactly one 2xx expected, the rest 412

Counted: `double` = trials with more than one 2xx (the bug we look for), `none` = trials with no 2xx.
After a single-winner trial the key is read back; `mismatch` = the stored body is not the winner's.

Every anomalous trial (none or double) is recorded in full: per writer the HTTP status, its class
(real_412 / timeout / 5xx / client_error), the error body, the latency, the ETag it sent, and the
object's ETag right after the trial as seen through EVERY gateway.

Time breakdown: for every trial the harness records where the time went (cas pre-write, connection
set-up, waiting at the start barrier, the PUT itself, waiting for the slowest writer, read-back),
so a slow trial can be pinned on the store or on the harness. The first --sample trials are also
written out one by one.

Usage:
  python3 race_test.py --gateways http://pc1:8333,http://pc2:8333,http://pc3:8333 \
      --trials 1000 --mode both --parallel 10 --out results/race.json
In the lab, use the 3 PCs' IPs: --gateways http://IP1:8333,http://IP2:8333,http://IP3:8333
"""

import argparse
import http.client
import itertools
import json
import os
import socket
import statistics
import sys
import threading
import time
import urllib.parse
import uuid


class Gateway:
    """One keep-alive HTTP connection to one S3 gateway. Connection set-up is timed separately."""

    def __init__(self, url, timeout):
        u = urllib.parse.urlparse(url)
        self.host, self.port, self.timeout, self.url = u.hostname, u.port or 80, timeout, url
        self.conn = None
        self.reconnects = 0

    def ensure_connected(self):
        """Opens the connection if needed. Returns the seconds it took (0 if already open)."""
        if self.conn is not None:
            return 0.0
        t = time.perf_counter()
        self.conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        self.conn.connect()
        self.conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.reconnects += 1
        return time.perf_counter() - t

    def request(self, method, path, body=None, headers=None):
        """Returns (status, headers, body, error). status = -1 on a transport error (error says which)."""
        try:
            self.conn.request(method, path, body=body, headers=headers or {})
            resp = self.conn.getresponse()
            data = resp.read()
            if (resp.getheader("Connection") or "").lower() == "close":
                self.close()
            return resp.status, {k.lower(): v for k, v in resp.getheaders()}, data, None
        except socket.timeout as e:
            self.close()
            return -1, {}, b"", "timeout: %r" % e
        except (OSError, http.client.HTTPException) as e:
            self.close()
            return -1, {}, b"", "transport: %r" % e

    def call(self, method, path, body=None, headers=None):
        """Connect if needed, then request (for set-up and read-backs, not timed in detail)."""
        try:
            self.ensure_connected()
        except OSError as e:
            self.close()
            return -1, {}, b"", "connect: %r" % e
        return self.request(method, path, body, headers)

    def close(self):
        if self.conn is not None:
            self.conn.close()
        self.conn = None


def classify(status, error):
    if 200 <= status < 300:
        return "ok"
    if status == 412:
        return "real_412"
    if status == -1 and error and error.startswith("timeout"):
        return "timeout"
    if status >= 500:
        return "5xx"
    return "client_error"  # transport error, connect error, or a 4xx other than 412


def pct(values, p):
    if not values:
        return None
    s = sorted(values)
    return s[max(0, min(len(s) - 1, int(round(p / 100.0 * (len(s) - 1)))))]


def summary_ms(values):
    if not values:
        return {"n": 0}
    return {"n": len(values), "p50_ms": round(pct(values, 50) * 1000, 3),
            "p99_ms": round(pct(values, 99) * 1000, 3), "max_ms": round(max(values) * 1000, 3),
            "mean_ms": round(statistics.mean(values) * 1000, 3)}


def run_group(mode, urls, bucket, trial_ids, timeout, run_id, tally, sample, deadline=None):
    n = len(urls)
    writers = [Gateway(u, timeout) for u in urls]
    probes = [Gateway(u, timeout) for u in urls]   # read-backs and ETag checks, one per gateway
    start = threading.Barrier(n + 1)
    done = threading.Barrier(n + 1)
    shared = {"key": None, "etag": None, "stop": False, "released": 0.0}
    results = [None] * n

    def worker(i):
        gw = writers[i]
        while True:
            # Connect BEFORE the barrier, so set-up never delays the race and is timed on its own.
            try:
                connect_s, connect_err = gw.ensure_connected(), None
            except OSError as e:
                gw.close()
                connect_s, connect_err = 0.0, "connect: %r" % e
            t_arrive = time.perf_counter()
            start.wait()
            if shared["stop"]:
                return
            body = ("writer-%d-%s" % (i, shared["key"])).encode()
            headers = {"Content-Type": "application/octet-stream"}
            sent_etag = None
            if mode == "create":
                headers["If-None-Match"] = "*"
            else:
                headers["If-Match"] = sent_etag = shared["etag"]
            t0 = time.perf_counter()
            if connect_err:
                status, hdr, data, err = -1, {}, b"", connect_err
            else:
                status, hdr, data, err = gw.request("PUT", shared["key"], body=body, headers=headers)
            t1 = time.perf_counter()
            results[i] = {"gateway": gw.url, "status": status, "class": classify(status, err),
                          "error": err or (data[:300].decode(errors="replace") if not 200 <= status < 300 else ""),
                          "put_s": t1 - t0, "connect_s": connect_s,
                          "barrier_wait_s": t0 - t_arrive, "start_lag_s": t0 - shared["released"],
                          "t_send": t0, "t_end": t1, "sent_etag": sent_etag,
                          "returned_etag": hdr.get("etag"), "body": body}
            done.wait()

    threads = [threading.Thread(target=worker, args=(i,), daemon=True) for i in range(n)]
    for t in threads:
        t.start()

    out = {"trials": [], "anomalies": [], "mismatch_examples": [], "breakdown": {
        "setup_put": [], "connect": [], "barrier_wait": [], "put": [], "slowest_put": [],
        "wait_for_slowest": [], "readback": [], "trial_total": [], "harness_overhead": []},
        "statuses": {}, "classes": {}, "lat_ok": [], "lat_412": [], "lat_other": [], "spreads": [],
        "double": 0, "none": 0, "mismatch": 0, "setup_failed": 0, "readback_unavailable": 0, "trial_log": []}

    def first_answer(method, key, **kw):
        """Ask the gateways in turn; the first that answers at all (a PC may be down) decides."""
        for p in probes:
            st, hdr, data, err = p.call(method, key, **kw)
            if st != -1 and not (st >= 500 and p is not probes[-1]):
                return st, hdr, data, err, p.url
        return st, hdr, data, err, None

    b = out["breakdown"]
    for trial in trial_ids:
        if deadline is not None and time.time() >= deadline:
            break
        t_trial = time.perf_counter()
        wall_start = time.time()
        key = "/%s/race-%s/%s/%06d" % (bucket, mode, run_id, trial)
        shared["key"], shared["etag"] = key, None
        setup_s = 0.0
        if mode == "cas":
            t = time.perf_counter()
            # Unique body per key, so every trial's ETag is different: a stale ETag can never match by chance.
            st, hdr, _, _, _ = first_answer("PUT", key, body=("initial-" + key).encode(),
                                            headers={"Content-Type": "application/octet-stream"})
            setup_s = time.perf_counter() - t
            if not (200 <= st < 300) or "etag" not in hdr:
                out["setup_failed"] += 1
                out["trial_log"].append([round(wall_start, 3), round(time.time(), 3), -1, []])
                continue
            shared["etag"] = hdr["etag"]
        shared["released"] = time.perf_counter()
        start.wait()
        done.wait()
        t_race_end = time.perf_counter()
        wall_end = time.time()
        res = [dict(r) for r in results]
        winners = [r for r in res if r["class"] == "ok"]
        for r in res:
            out["statuses"][r["status"]] = out["statuses"].get(r["status"], 0) + 1
            out["classes"][r["class"]] = out["classes"].get(r["class"], 0) + 1
            (out["lat_ok"] if r["class"] == "ok" else out["lat_412"] if r["class"] == "real_412"
             else out["lat_other"]).append(r["put_s"])
        sends = [r["t_send"] for r in res]
        out["spreads"].append(max(sends) - min(sends))

        anomaly = len(winners) != 1
        out["double"] += len(winners) > 1
        out["none"] += not winners
        t = time.perf_counter()
        readback_note = None
        if len(winners) == 1:
            st, _, stored, _, _ = first_answer("GET", key)
            if st == -1:
                out["readback_unavailable"] += 1  # no gateway answered (a PC is down): not a mismatch
            elif st != 200 or stored != winners[0]["body"]:
                out["mismatch"] += 1
                readback_note = {"key": key, "get_status": st, "stored": stored[:60].decode(errors="replace"),
                                 "winner": winners[0]["body"].decode()}
                if len(out["mismatch_examples"]) < 50:
                    out["mismatch_examples"].append(readback_note)
        readback_s = time.perf_counter() - t
        if anomaly:
            # The object's ETag right now, through every gateway (does any gateway see a stale copy?).
            seen = {}
            for p in probes:
                st, hdr, _, err = p.call("HEAD", key)
                seen[p.url] = {"status": st, "etag": hdr.get("etag"), "error": err}
            out["anomalies"].append({
                "trial": trial, "key": key, "kind": "double" if winners else "none",
                "wall_start": round(wall_start, 3), "wall_end": round(wall_end, 3),
                "writers": [dict({k: v for k, v in r.items() if k not in ("body", "t_send", "t_end")},
                                 put_ms=round(r["put_s"] * 1000, 3)) for r in res],
                "etag_now_by_gateway": seen})

        slowest = max(r["put_s"] for r in res)
        total = time.perf_counter() - t_trial
        b["setup_put"].append(setup_s)
        b["connect"] += [r["connect_s"] for r in res]
        b["barrier_wait"] += [r["start_lag_s"] for r in res]
        b["put"] += [r["put_s"] for r in res]
        b["slowest_put"].append(slowest)
        b["wait_for_slowest"].append(t_race_end - shared["released"] - slowest)
        b["readback"].append(readback_s)
        b["trial_total"].append(total)
        b["harness_overhead"].append(total - setup_s - slowest - readback_s)
        if len(out["trials"]) < sample:
            out["trials"].append({"trial": trial, "total_ms": round(total * 1000, 3),
                                  "setup_put_ms": round(setup_s * 1000, 3),
                                  "readback_ms": round(readback_s * 1000, 3),
                                  "writers": [{"gateway": r["gateway"], "status": r["status"],
                                               "connect_ms": round(r["connect_s"] * 1000, 3),
                                               "start_lag_ms": round(r["start_lag_s"] * 1000, 3),
                                               "put_ms": round(r["put_s"] * 1000, 3)} for r in res]})
        out["trial_log"].append([round(wall_start, 3), round(wall_end, 3), len(winners),
                                 [[r["status"], r["class"]] for r in res]])
        tally.step(mode, len(winners) > 1, not winners)

    shared["stop"] = True
    start.wait()
    out["reconnects"] = sum(w.reconnects for w in writers)
    return out


class Tally:
    """Progress line shared by the parallel trial groups."""

    def __init__(self, trials, every):
        self.lock, self.n, self.double, self.none = threading.Lock(), 0, 0, 0
        self.trials, self.every, self.t0 = trials, every, time.time()

    def step(self, mode, double, none):
        with self.lock:
            self.n, self.double, self.none = self.n + 1, self.double + double, self.none + none
            if self.every and self.n % self.every == 0:
                print("  %s: %d/%d trials, double=%d none=%d (%.0f s)"
                      % (mode, self.n, self.trials, self.double, self.none, time.time() - self.t0), flush=True)


def run_mode(mode, urls, bucket, trials, timeout, run_id, progress, parallel, sample, duration=None):
    tally = Tally(trials, progress)
    deadline = time.time() + duration if duration else None
    if duration:  # run until the deadline: open-ended trial numbers per group
        groups = [itertools.count(g, parallel) for g in range(parallel)]
    else:
        groups = [list(range(g, trials, parallel)) for g in range(parallel)]
    raw = [None] * parallel

    def group(g):
        raw[g] = run_group(mode, urls, bucket, groups[g], timeout, run_id, tally,
                           sample // parallel + (1 if g < sample % parallel else 0), deadline)

    threads = [threading.Thread(target=group, args=(g,)) for g in range(parallel)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    m = raw[0]
    for r in raw[1:]:
        for k, v in r.items():
            if isinstance(v, list):
                m[k] += v
            elif isinstance(v, dict) and k != "breakdown":
                for kk, vv in v.items():
                    m[k][kk] = m[k].get(kk, 0) + vv
            elif k == "breakdown":
                for kk, vv in v.items():
                    m[k][kk] += vv
            else:
                m[k] += v
    writes = m["lat_ok"] + m["lat_412"] + m["lat_other"]
    bd = m["breakdown"]
    slow = [s for s in bd["trial_total"] if s > 0.5]
    return {
        "mode": mode,
        "header": "If-None-Match: *" if mode == "create" else "If-Match: <etag>",
        "trials": tally.n,
        "readback_unavailable_trials": m["readback_unavailable"],
        "writers_per_trial": len(urls),
        "parallel_trial_groups": parallel,
        "double_success_trials": m["double"],
        "no_success_trials": m["none"],
        "readback_mismatch_trials": m["mismatch"],
        "setup_failed_trials": m["setup_failed"],
        "status_counts": {str(k): v for k, v in sorted(m["statuses"].items())},
        "class_counts": m["classes"],
        "writes_over_500ms": sum(1 for x in writes if x > 0.5),
        "reconnects": m["reconnects"],
        "latency_put_success": summary_ms(m["lat_ok"]),
        "latency_put_412": summary_ms(m["lat_412"]),
        "latency_put_other": summary_ms(m["lat_other"]),
        "latency_put_all": summary_ms(writes),
        "send_spread_between_writers": summary_ms(m["spreads"]),
        "time_breakdown": {k: summary_ms(v) for k, v in bd.items()},
        "slow_trials_over_500ms": len(slow),
        "slow_trials_explained_by_put": sum(
            1 for tot, sp in zip(bd["trial_total"], bd["slowest_put"]) if tot > 0.5 and sp > 0.5),
        "wall_seconds": round(time.time() - tally.t0, 1),
        "anomalies": m["anomalies"],
        "mismatch_examples": m["mismatch_examples"],
        "sample_trials": sorted(m["trials"], key=lambda t: t["trial"]),
        # Every trial: [wall start, wall end, number of 2xx (-1 = CAS pre-write failed), [[status, class] per writer]]
        "trial_log": sorted(m["trial_log"]),
    }


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--gateways", required=True, help="comma-separated S3 gateway URLs, one writer each")
    ap.add_argument("--bucket", default="p4race")
    ap.add_argument("--trials", type=int, default=1000)
    ap.add_argument("--duration", type=float, default=0,
                    help="run for this many seconds instead of a fixed number of trials (failure passes)")
    ap.add_argument("--mode", choices=["create", "cas", "both"], default="both")
    ap.add_argument("--timeout", type=float, default=10.0, help="per-request timeout, seconds")
    ap.add_argument("--parallel", type=int, default=1,
                    help="independent trial groups at once; each races one writer per gateway on its own key")
    ap.add_argument("--sample", type=int, default=200, help="trials whose time breakdown is written out one by one")
    ap.add_argument("--progress", type=int, default=250, help="print a line every N trials (0 = off)")
    ap.add_argument("--out", help="write the JSON results here")
    args = ap.parse_args()

    urls = [u.strip().rstrip("/") for u in args.gateways.split(",") if u.strip()]
    run_id = uuid.uuid4().hex[:8]
    st, _, body, err = Gateway(urls[0], args.timeout).call("PUT", "/" + args.bucket)
    if st not in (200, 409):
        sys.exit("create bucket %s: HTTP %s %s %s" % (args.bucket, st, body[:200], err))
    time.sleep(2)  # let the bucket reach the other filers

    out = {"gateways": urls, "bucket": args.bucket, "run_id": run_id, "argv": sys.argv[1:],
           "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "results": []}
    for mode in (["create", "cas"] if args.mode == "both" else [args.mode]):
        print("%s: %d trials x %d writers, %d parallel groups" % (mode, args.trials, len(urls), args.parallel), flush=True)
        r = run_mode(mode, urls, args.bucket, args.trials, args.timeout, run_id, args.progress,
                     args.parallel, args.sample, args.duration or None)
        out["results"].append(r)
        brief = {k: v for k, v in r.items() if k not in ("anomalies", "mismatch_examples", "sample_trials", "trial_log")}
        print(json.dumps(brief, indent=1), flush=True)
        for a in r["anomalies"]:
            print("ANOMALY", json.dumps(a), flush=True)
    if args.out:
        os.makedirs(os.path.dirname(args.out) or ".", exist_ok=True)
        with open(args.out, "w") as f:
            json.dump(out, f, indent=1)
        print("wrote", args.out)


if __name__ == "__main__":
    main()
