#!/usr/bin/env python3
"""P4 storage investigation, Fix 2 repro: what can still be read when one PC's SeaweedFS is gone?

Standard library only. Three steps; take the PC down (power-cut style) between `write` and `read`:

  1. write     PUT --count small JSON objects (like our requests/ and claims/ objects), round-robin
               over all 3 gateways, with If-None-Match: * like the nodes. Then wait --settle seconds and
               record, for every object, which filers have its metadata, its chunk file id(s) and the
               volume servers that hold each chunk (master lookup). -> manifest JSON
  2. read      GET every object through every LIVE gateway (--rounds times, --interval apart).
               -> read JSON: per object and gateway the status and latency
  3. diagnose  For every object some live gateway could not read (in the last round): is its
               metadata on each live filer? Is its data still on a live volume server (direct GET of
               the chunk by file id, body checked against what was written)? -> diagnosis JSON

Classes per unreadable object:
  meta_missing_data_ok    no live filer has the metadata, but a live volume server still has the bytes
  meta_missing_data_gone  no live filer has the metadata, and no live volume server has the bytes
  meta_ok_data_ok         a live filer has the metadata and a live volume server has the bytes
                          (so the failure is in the gateway / routing, not in the stored data)
  meta_ok_data_gone       a live filer has the metadata, but no live volume server has the bytes
  (meta_partial is added when the live filers disagree)

Example (docker, after killing pc1):
  python3 fix2_repro.py write    --gateways http://pc1:8333,http://pc2:8333,http://pc3:8333 \
      --filers http://pc1:8888,http://pc2:8888,http://pc3:8888 --masters http://pc1:9333,http://pc2:9333,http://pc3:9333 \
      --count 2000 --out results/fix2-kill-manifest.json
  docker kill rescuemesh-p4-pc1-1
  python3 fix2_repro.py read     --gateways http://pc2:8333,http://pc3:8333 --manifest results/fix2-kill-manifest.json \
      --rounds 3 --interval 20 --out results/fix2-kill-read.json
  python3 fix2_repro.py diagnose --filers http://pc2:8888,http://pc3:8888 --masters http://pc2:9333,http://pc3:9333 \
      --live-hosts pc2,pc3 --manifest results/fix2-kill-manifest.json --read results/fix2-kill-read.json \
      --out results/fix2-kill-diagnosis.json
"""

import argparse
import concurrent.futures as cf
import hashlib
import http.client
import json
import os
import socket
import sys
import threading
import time
import urllib.parse
import uuid

_local = threading.local()


def http_call(url, method="GET", body=None, headers=None, timeout=5.0):
    """One HTTP call with a per-thread keep-alive connection per host. Returns (status, body, headers, error)."""
    u = urllib.parse.urlparse(url)
    hostport = (u.hostname, u.port or 80)
    conns = getattr(_local, "conns", None)
    if conns is None:
        conns = _local.conns = {}
    path = u.path + ("?" + u.query if u.query else "")
    for attempt in (1, 2):
        conn = conns.get(hostport)
        try:
            if conn is None:
                conn = http.client.HTTPConnection(*hostport, timeout=timeout)
                conns[hostport] = conn
            conn.request(method, path, body=body, headers=headers or {})
            r = conn.getresponse()
            data = r.read()
            return r.status, data, {k.lower(): v for k, v in r.getheaders()}, None
        except (OSError, http.client.HTTPException) as e:
            if conn is not None:
                conn.close()
            conns.pop(hostport, None)
            if attempt == 2 or isinstance(e, socket.timeout):
                return -1, b"", {}, ("timeout" if isinstance(e, socket.timeout) else "transport") + ": %r" % e
    return -1, b"", {}, "unreachable"


def pmap(fn, items, workers):
    with cf.ThreadPoolExecutor(max_workers=workers) as ex:
        return list(ex.map(fn, items))


def split(s):
    return [x.strip().rstrip("/") for x in s.split(",") if x.strip()]


def filer_meta(filer, bucket, key, timeout):
    st, data, _, err = http_call("%s/buckets/%s/%s?metadata=true" % (filer, bucket, key), timeout=timeout)
    if st == 200:
        try:
            m = json.loads(data)
            return {"status": 200, "file_ids": [c["file_id"] for c in (m.get("chunks") or [])],
                    "inline": bool(m.get("Content")), "size": m.get("FileSize")}
        except ValueError as e:
            return {"status": st, "error": "bad json: %r" % e}
    return {"status": st, "error": err}


def volume_locations(masters, vid, timeout):
    for m in masters:
        st, data, _, err = http_call("%s/dir/lookup?volumeId=%s" % (m, vid), timeout=timeout)
        if st == 200:
            try:
                return sorted(l["url"] for l in json.loads(data).get("locations", [])), m
            except ValueError:
                pass
    return None, None


def cmd_write(a):
    gws, filers, masters = split(a.gateways), split(a.filers), split(a.masters)
    run_id = uuid.uuid4().hex[:8]
    st, data, _, err = http_call("%s/%s" % (gws[0], a.bucket), "PUT", timeout=a.timeout)
    if st not in (200, 409):
        sys.exit("create bucket: %s %s %s" % (st, data[:200], err))
    time.sleep(2)
    t0 = time.time()
    dead = set()           # gateways that failed with a transport error: skip them from then on
    dead_lock = threading.Lock()

    def put(i):
        if a.rate:
            time.sleep(max(0.0, t0 + i / a.rate - time.time()))
        key = "fix2/%s/obj-%05d" % (run_id, i)
        body = json.dumps({"request_id": str(uuid.uuid4()), "i": i, "plan": {"incident_id": i, "assignments": [
            {"incident_id": i, "resource_id": i % 100, "score": 0.5}]}}).encode()
        gw = gws[i % len(gws)]
        wall = time.time()
        t = time.perf_counter()
        if a.skip_dead and gw in dead:
            st, hdr, err = -2, {}, "skipped: this gateway failed earlier"
        else:
            st, _, hdr, err = http_call("%s/%s/%s" % (gw, a.bucket, key), "PUT", body,
                                        {"If-None-Match": "*", "Content-Type": "application/json"}, a.timeout)
            # Only a gateway that cannot even be connected to is dead (its PC is off). A timeout is not
            # enough: a live gateway can stall for a few seconds while the cluster notices the failure.
            if st == -1 and a.skip_dead and not (err or "").startswith("timeout"):
                u = urllib.parse.urlparse(gw)
                try:
                    socket.create_connection((u.hostname, u.port or 80), timeout=1.0).close()
                except OSError:
                    with dead_lock:
                        dead.add(gw)
        return {"key": key, "gateway": gw, "status": st, "error": err, "put_ms": round((time.perf_counter() - t) * 1000, 2),
                "wall_start": round(wall, 3),
                "etag": hdr.get("etag"), "md5": hashlib.md5(body).hexdigest(), "size": len(body)}

    objs = pmap(put, range(a.count), a.workers)
    print("wrote %d objects in %.1f s, statuses %s" % (len(objs), time.time() - t0,
          {s: sum(1 for o in objs if o["status"] == s) for s in sorted({o["status"] for o in objs})}), flush=True)
    print("settling %.0f s before recording metadata" % a.settle, flush=True)
    time.sleep(a.settle)

    def meta(o):
        o["meta"] = {f: filer_meta(f, a.bucket, o["key"], a.timeout) for f in filers}
        return o

    objs = pmap(meta, objs, a.workers)
    vids = sorted({fid.split(",")[0] for o in objs for m in o["meta"].values() for fid in m.get("file_ids", [])}, key=int)
    vol_locs = {}
    for v in vids:
        vol_locs[v], _ = volume_locations(masters, v, a.timeout)
    per_filer = {f: sum(1 for o in objs if o["meta"][f]["status"] == 200) for f in filers}
    print("metadata present per filer: %s" % per_filer, flush=True)
    print("volumes used: %s" % {v: vol_locs[v] for v in vids}, flush=True)
    out = {"run_id": run_id, "bucket": a.bucket, "gateways": gws, "filers": filers, "masters": masters,
           "count": a.count, "written_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "settle_s": a.settle,
           "metadata_present_per_filer": per_filer, "volume_locations": vol_locs, "objects": objs}
    save(a.out, out)


def cmd_read(a):
    man = json.load(open(a.manifest))
    gws = split(a.gateways)
    rounds = []
    for rnd in range(a.rounds):
        if rnd:
            time.sleep(a.interval)
        t_round = time.time()

        def get(o):
            res = {}
            for gw in gws:
                t = time.perf_counter()
                st, data, _, err = http_call("%s/%s/%s" % (gw, man["bucket"], o["key"]), timeout=a.timeout)
                ok = st == 200 and hashlib.md5(data).hexdigest() == o["md5"]
                res[gw] = {"status": st, "ok": ok, "ms": round((time.perf_counter() - t) * 1000, 2),
                           "error": err or ("" if ok else data[:200].decode(errors="replace"))}
            return {"key": o["key"], "by_gateway": res}

        acked = [o for o in man["objects"] if o["status"] == 200]  # only writes that returned success
        res = pmap(get, acked, a.workers)
        summary = {
            "round": rnd, "started": time.strftime("%H:%M:%S", time.localtime(t_round)),
            "objects_read": len(acked), "writes_not_acked_skipped": len(man["objects"]) - len(acked),
            "seconds": round(time.time() - t_round, 1),
            "unreadable_per_gateway": {gw: sum(1 for r in res if not r["by_gateway"][gw]["ok"]) for gw in gws},
            "unreadable_through_every_live_gateway": sum(1 for r in res if not any(v["ok"] for v in r["by_gateway"].values())),
            "unreadable_through_some_live_gateway": sum(1 for r in res if not all(v["ok"] for v in r["by_gateway"].values())),
            "status_counts": {},
        }
        for r in res:
            for v in r["by_gateway"].values():
                k = str(v["status"])
                summary["status_counts"][k] = summary["status_counts"].get(k, 0) + 1
        print(json.dumps(summary), flush=True)
        rounds.append({"summary": summary, "failures": [r for r in res if not all(v["ok"] for v in r["by_gateway"].values())]})
    save(a.out, {"manifest": a.manifest, "gateways": gws, "rounds": rounds})


def cmd_diagnose(a):
    man = json.load(open(a.manifest))
    rd = json.load(open(a.read))
    filers, masters = split(a.filers), split(a.masters)
    live = set(split(a.live_hosts))
    by_key = {o["key"]: o for o in man["objects"]}
    failures = rd["rounds"][-1]["failures"]
    vol_cache = {}

    def diag(f):
        o = by_key[f["key"]]
        meta_now = {fl: filer_meta(fl, man["bucket"], o["key"], a.timeout) for fl in filers}
        have = [fl for fl, m in meta_now.items() if m["status"] == 200]
        # File ids: from a live filer if it still has them, else from the manifest (recorded before the outage).
        fids = next((m["file_ids"] for m in meta_now.values() if m["status"] == 200), None)
        if fids is None:
            fids = next((m["file_ids"] for m in o["meta"].values() if m.get("file_ids")), [])
        chunks = []
        for fid in fids:
            vid = fid.split(",")[0]
            if vid not in vol_cache:
                vol_cache[vid] = volume_locations(masters, vid, a.timeout)[0]
            before = man["volume_locations"].get(vid) or []
            now = vol_cache[vid]
            checks = {}
            for loc in sorted(set(before) | set(now or [])):
                host = loc.split(":")[0]
                if host not in live:
                    checks[loc] = {"live": False}
                    continue
                st, data, _, err = http_call("http://%s/%s" % (loc, fid), timeout=a.timeout)
                checks[loc] = {"live": True, "status": st, "error": err,
                               "bytes_match": st == 200 and hashlib.md5(data).hexdigest() == o["md5"]}
            chunks.append({"file_id": fid, "volume": vid, "locations_before": before, "locations_now": now,
                           "direct_reads": checks})
        data_ok = bool(chunks) and all(any(c.get("bytes_match") for c in ch["direct_reads"].values()) for ch in chunks)
        meta_ok = bool(have)
        cls = ("meta_ok" if meta_ok else "meta_missing") + ("_data_ok" if data_ok else "_data_gone")
        if have and len(have) < len(filers):
            cls += "+meta_partial"
        return {"key": o["key"], "class": cls, "written_via": o["gateway"],
                "meta_before": {fl: m["status"] for fl, m in o["meta"].items()},
                "meta_now": {fl: m["status"] for fl, m in meta_now.items()},
                "gateway_results": f["by_gateway"], "chunks": chunks}

    out = pmap(diag, failures, a.workers)
    classes = {}
    for d in out:
        classes[d["class"]] = classes.get(d["class"], 0) + 1
    written_via = {}
    for d in out:
        written_via[d["written_via"]] = written_via.get(d["written_via"], 0) + 1
    summary = {"unreadable_objects": len(out), "classes": classes, "unreadable_by_writing_gateway": written_via}
    print(json.dumps(summary, indent=1), flush=True)
    save(a.out, {"summary": summary, "objects": out})


def cmd_probe(a):
    """Read stall meter: write --count probe objects, then read each through every gateway every
    --interval seconds until --duration ends. One line per round: time, reads OK per gateway, slowest read."""
    gws = split(a.gateways)
    st, data, _, err = http_call("%s/%s" % (gws[0], a.bucket), "PUT", timeout=a.timeout)
    if st not in (200, 409):
        sys.exit("create bucket: %s %s %s" % (st, data[:200], err))
    run_id = uuid.uuid4().hex[:8]
    objs = []
    for i in range(a.count):
        key = "probe/%s/p-%03d" % (run_id, i)
        body = ("probe %s %d" % (run_id, i)).encode()
        st, _, _, err = http_call("%s/%s/%s" % (gws[i % len(gws)], a.bucket, key), "PUT", body, timeout=a.timeout)
        if st != 200:
            sys.exit("probe write %s: %s %s" % (key, st, err))
        objs.append((key, hashlib.md5(body).hexdigest()))
    time.sleep(2)
    print("probe: %d objects written, reading every %.2f s for %.0f s" % (len(objs), a.interval, a.duration), flush=True)
    # One independent loop per gateway, each with its own threads: a dead gateway's timeouts never
    # slow down the rounds of the live ones. Each round reads every probe object and also does one
    # create-if-absent PUT of a fresh key (the write path our commit uses).
    rounds = []
    lock = threading.Lock()
    end = time.time() + a.duration

    def loop(gw):
        seq = 0
        with cf.ThreadPoolExecutor(max_workers=max(1, a.workers // len(gws))) as ex:
            while time.time() < end:
                t_round = time.time()

                def get(obj):
                    key, md5 = obj
                    t = time.perf_counter()
                    st, data, _, err = http_call("%s/%s/%s" % (gw, a.bucket, key), timeout=a.timeout)
                    return st == 200 and hashlib.md5(data).hexdigest() == md5, time.perf_counter() - t

                write = ex.submit(lambda: (time.perf_counter(), http_call(
                    "%s/%s/probe-w/%s/%s-%06d" % (gw, a.bucket, run_id, gw.split("//")[1].split(":")[0], seq),
                    "PUT", b"w", {"If-None-Match": "*"}, a.timeout)))
                res = list(ex.map(get, objs))
                tw, (wst, _, _, werr) = write.result()
                seq += 1
                with lock:
                    rounds.append({"t": round(t_round, 3), "gw": gw, "ok": sum(1 for k, _ in res if k),
                                   "slowest_ms": round(max(d for _, d in res) * 1000, 1),
                                   "write_ok": wst == 200, "write_status": wst,
                                   "write_ms": round((time.perf_counter() - tw) * 1000, 1)})
                time.sleep(max(0.0, t_round + a.interval - time.time()))

    threads = [threading.Thread(target=loop, args=(g,)) for g in gws]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    rounds.sort(key=lambda r: r["t"])
    save(a.out, {"gateways": gws, "objects": len(objs), "interval_s": a.interval, "timeout_s": a.timeout,
                 "rounds": rounds})


def cmd_stall(a):
    """How long reads stalled: from the outage until the first probe round from which every probe
    object is readable through every LIVE gateway in every later round."""
    pr = json.load(open(a.probe))
    ev = json.load(open(a.events))
    live = split(a.live)
    n = pr["objects"]
    t_down = ev["down"][0]

    def stall(rounds, good):
        """(stall seconds, failed rounds, first failure s): from the outage until the round after the last bad one."""
        after = [r for r in rounds if r["t"] >= t_down]
        bad = [r for r in after if not good(r)]
        if not bad:
            return 0.0, 0, None
        nxt = next((r["t"] for r in after if r["t"] > bad[-1]["t"]), None)
        return (round(nxt - t_down, 2) if nxt else None), len(bad), round(bad[0]["t"] - t_down, 2)

    per = {}
    for g in live:
        rs = [r for r in pr["rounds"] if r["gw"] == g]
        after = [r for r in rs if r["t"] >= t_down]
        rs_stall, rs_bad, rs_first = stall(rs, lambda r: r["ok"] == n)
        ws_stall, ws_bad, ws_first = stall(rs, lambda r: r["write_ok"])
        per[g] = {"rounds_before": sum(1 for r in rs if r["t"] < t_down),
                  "rounds_before_all_ok": sum(1 for r in rs if r["t"] < t_down and r["ok"] == n and r["write_ok"]),
                  "rounds_after": len(after),
                  "read_stall_s": rs_stall, "read_failed_rounds": rs_bad, "read_first_failure_s": rs_first,
                  "write_stall_s": ws_stall, "write_failed_rounds": ws_bad, "write_first_failure_s": ws_first,
                  "slowest_read_after_ms": max((r["slowest_ms"] for r in after), default=None),
                  "slowest_write_after_ms": max((r["write_ms"] for r in after), default=None),
                  "write_statuses_after": {str(s): sum(1 for r in after if r["write_status"] == s)
                                           for s in sorted({r["write_status"] for r in after})}}
    vals = lambda k: [v[k] for v in per.values()]
    out = {
        "outage_at": t_down, "outage_stamp_uncertainty_s": round(ev["down"][1] - ev["down"][0], 3),
        "probe_objects": n, "probe_interval_s": pr["interval_s"], "timeout_s": pr["timeout_s"],
        "read_stall_s": None if None in vals("read_stall_s") else max(vals("read_stall_s")),
        "write_stall_s": None if None in vals("write_stall_s") else max(vals("write_stall_s")),
        "per_live_gateway": per,
    }
    print(json.dumps(out, indent=1), flush=True)
    save(a.out, out)


def save(path, obj):
    if path:
        os.makedirs(os.path.dirname(path) or ".", exist_ok=True)
        with open(path, "w") as f:
            json.dump(obj, f, indent=1)
        print("wrote", path, flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = ap.add_subparsers(dest="cmd", required=True)
    w = sub.add_parser("write")
    w.add_argument("--gateways", required=True)
    w.add_argument("--filers", required=True)
    w.add_argument("--masters", required=True)
    w.add_argument("--bucket", default="p4fix2")
    w.add_argument("--count", type=int, default=2000)
    w.add_argument("--settle", type=float, default=10.0, help="seconds to wait after writing, before recording metadata")
    w.add_argument("--rate", type=float, default=0, help="writes per second over all workers (0 = as fast as possible)")
    w.add_argument("--skip-dead", action="store_true",
                   help="after a gateway's first transport error, skip its remaining writes (status -2)")
    r = sub.add_parser("read")
    r.add_argument("--gateways", required=True, help="the LIVE gateways only")
    r.add_argument("--manifest", required=True)
    r.add_argument("--rounds", type=int, default=3)
    r.add_argument("--interval", type=float, default=20.0)
    pr = sub.add_parser("probe")
    pr.add_argument("--gateways", required=True)
    pr.add_argument("--bucket", default="p4probe")
    pr.add_argument("--count", type=int, default=50)
    pr.add_argument("--interval", type=float, default=0.25)
    pr.add_argument("--duration", type=float, default=120)
    sl = sub.add_parser("stall")
    sl.add_argument("--probe", required=True)
    sl.add_argument("--events", required=True)
    sl.add_argument("--live", required=True, help="the LIVE gateways")
    d = sub.add_parser("diagnose")
    d.add_argument("--filers", required=True, help="the LIVE filers only")
    d.add_argument("--masters", required=True, help="the LIVE masters only")
    d.add_argument("--live-hosts", required=True, help="host names/IPs of the live PCs, e.g. pc2,pc3")
    d.add_argument("--manifest", required=True)
    d.add_argument("--read", required=True)
    for p in (w, r, d, pr, sl):
        p.add_argument("--out")
        p.add_argument("--workers", type=int, default=16)
        p.add_argument("--timeout", type=float, default=5.0)
    a = ap.parse_args()
    {"write": cmd_write, "read": cmd_read, "diagnose": cmd_diagnose, "probe": cmd_probe, "stall": cmd_stall}[a.cmd](a)


if __name__ == "__main__":
    main()
