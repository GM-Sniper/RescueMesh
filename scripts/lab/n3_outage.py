#!/usr/bin/env python3
"""N3 / Fix 2: one PC loses power under load. How long is storage unavailable, and is any write lost?

Per repeat:
  1. Load: steady create-if-absent writes (If-None-Match: *, fresh keys) through all 3 gateways,
     --rate in total (default 30/s = 10 per gateway), each gateway on its own schedule and threads so a
     dead gateway never slows the others. Probe: every --probe-every-s, each gateway reads
     --probe-objects objects written before the load (body checked).
  2. After --warmup-s: the master Raft leader is read from /cluster/status, the victim is chosen
     ([n3] victim: leader, non-leader or a PC name) and you are asked to POWER IT OFF (pull the plug).
  3. After --down-s you are asked to power it on again; once it has booted, SeaweedFS is started on
     it (SSH, or a manual prompt).
  4. The load keeps running until the victim's gateway and the two others have answered every
     request for --tail-s, then stops.
  5. Read-back through the OTHER TWO gateways of every write: acknowledged writes must all read back
     with the right bytes (else: lost). Writes that timed out are "unknown outcome" and are reported
     as present or absent, not as loss. Writes that failed otherwise (connection refused, 5xx) are
     reported the same way, apart.

Outage moment (t_down): the end of the victim gateway's last successful request before the outage
(its requests run every ~0.1 s). Your Enter press is recorded as well.
Windows, both measured from t_down:
  live_window_s    until the first request on each of the two other gateways after which none of
                   their reads or writes failed (max of the two)
  rejoin_window_s  until the first request on the victim's gateway after which none failed
                   (also given from the moment SeaweedFS was started on it: from_weed_start_s)

Raw: writes.jsonl (every write), probes.jsonl (every probe round), readback.jsonl, events.jsonl.

  python3 scripts/lab/n3_outage.py                    # victim from [n3] victim, 3 repeats
  python3 scripts/lab/n3_outage.py --victim non-leader --tag nonleader
"""

import argparse
import concurrent.futures as cf
import hashlib
import json
import os
import sys
import threading
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lablib as L  # noqa: E402


class Load:
    def __init__(self, lab, a, run, bucket, tag, probes):
        self.lab, self.a, self.run, self.bucket, self.tag, self.probes = lab, a, run, bucket, tag, probes
        self.stop = threading.Event()
        self.lock = threading.Lock()
        self.events = {p.name: [] for p in lab.cloud}  # (t_start, t_end, ok, kind)
        self.writes = []
        self.threads = []
        self.pools = []

    def ev(self, gw, t0, t1, ok, kind):
        with self.lock:
            self.events[gw].append((t0, t1, ok, kind))

    def write(self, pc, seq):
        key = "n3/%s/%s/%07d" % (self.tag, pc.name, seq)
        body = json.dumps({"request_id": str(uuid.uuid4()), "gw": pc.name, "seq": seq}).encode()
        t0 = time.time()
        st, data, _, err = L.http_call("%s/%s/%s" % (pc.gateway, self.bucket, key), "PUT", body,
                                       {"If-None-Match": "*", "Content-Type": "application/json"}, self.a.timeout)
        t1 = time.time()
        cls = L.classify(st, err)
        self.ev(pc.name, t0, t1, cls == "ok", "write")
        w = {"key": key, "gateway": pc.name, "seq": seq, "t_start": round(t0, 3), "t_end": round(t1, 3),
             "status": st, "class": cls, "md5": hashlib.md5(body).hexdigest()}
        if cls != "ok":
            w["error"] = err or data[:120].decode(errors="replace")
        with self.lock:
            self.writes.append(w)
        self.run.row("writes.jsonl", w)

    def scheduler(self, pc, pool):
        per_s = self.a.rate / 3.0
        t0, n = time.time(), 0
        while not self.stop.is_set():
            target = t0 + n / per_s
            d = target - time.time()
            if d > 0:
                time.sleep(d)
            pool.submit(self.write, pc, n)
            n += 1

    def prober(self, pc, pool):
        def get(obj):
            key, digest = obj
            st, data, _, err = L.http_call("%s/%s/%s" % (pc.gateway, self.bucket, key), timeout=self.a.timeout)
            return st == 200 and hashlib.md5(data).hexdigest() == digest

        while not self.stop.is_set():
            t0 = time.time()
            res = list(pool.map(get, self.probes))
            t1 = time.time()
            ok = all(res)
            self.ev(pc.name, t0, t1, ok, "read")
            self.run.row("probes.jsonl", {"gw": pc.name, "t_start": round(t0, 3), "t_end": round(t1, 3),
                                          "ok": sum(res), "of": len(res)})
            d = t0 + self.a.probe_every_s - time.time()
            if d > 0:
                time.sleep(d)

    def start(self):
        per_s = self.a.rate / 3.0
        for pc in self.lab.cloud:
            wp = cf.ThreadPoolExecutor(max_workers=int(per_s * self.a.timeout) + 8)
            pp = cf.ThreadPoolExecutor(max_workers=max(1, len(self.probes)))
            self.pools += [wp, pp]
            for target, pool in ((self.scheduler, wp), (self.prober, pp)):
                t = threading.Thread(target=target, args=(pc, pool), daemon=True)
                t.start()
                self.threads.append(t)

    def finish(self):
        self.stop.set()
        for t in self.threads:
            t.join()
        for p in self.pools:
            p.shutdown(wait=True)

    def last_bad(self, gw, after):
        with self.lock:
            bad = [e[0] for e in self.events[gw] if e[0] >= after and not e[2]]
        return max(bad) if bad else None


def window(events, t_down, kinds=("read", "write")):
    """Seconds from t_down until the first request after which no request (of these kinds) failed;
    0 if none failed; None if it never recovered."""
    after = sorted(e for e in events if e[0] >= t_down and e[3] in kinds)
    bad = [e for e in after if not e[2]]
    if not bad:
        return 0.0
    nxt = next((e[0] for e in after if e[0] > bad[-1][0]), None)
    return round(nxt - t_down, 3) if nxt is not None else None


def outage_moment(events, t_prompt, t_enter, timeout):
    """The end of the victim gateway's last successful request before its first failure after the
    power-off prompt. Computed after the load stops: after a power cut a request only fails at its
    timeout. Falls back to your Enter if the victim's gateway never failed."""
    bad = [e[0] for e in events if not e[2] and e[0] >= t_prompt]
    if not bad:
        return t_enter, "enter (the victim's gateway never failed: was the right PC powered off?)"
    first_bad = min(bad)
    ok = [e[1] for e in events if e[2] and e[0] < first_bad and e[1] <= first_bad + timeout]
    if not ok:
        return t_enter, "enter (no success before the first failure)"
    return max(ok), "last_victim_success"


def write_probes(lab, a, bucket, tag):
    objs = []
    for i in range(a.probe_objects):
        pc = lab.cloud[i % 3]
        key = "n3probe/%s/p-%03d" % (tag, i)
        body = ("probe %s %d" % (tag, i)).encode()
        st, _, _, err = L.http_call("%s/%s/%s" % (pc.gateway, bucket, key), "PUT", body, timeout=10)
        if st != 200:
            raise SystemExit("probe write %s via %s: %s %s" % (key, pc.name, st, err))
        objs.append((key, hashlib.md5(body).hexdigest()))
    time.sleep(2)
    return objs


def pick_victim(lab, spec):
    leader, raw = L.raft_leader(lab)
    if spec == "leader":
        if leader is None:
            raise SystemExit("cannot tell the Raft leader: %s" % raw)
        return leader, leader, raw
    if spec == "non-leader":
        if leader is None:
            raise SystemExit("cannot tell the Raft leader: %s" % raw)
        return next(p for p in lab.cloud if p is not leader), leader, raw
    pc = lab.pc(spec)
    if pc.role != "cloud":
        raise SystemExit("victim %s is not a cloud PC" % spec)
    return pc, leader, raw


def readback(lab, a, run, bucket, writes, victim):
    others = [p for p in lab.cloud if p is not victim]
    todo = list(writes)
    result = {}

    def get(w):
        res = {}
        for p in others:
            st, data, _, err = L.http_call("%s/%s/%s" % (p.gateway, bucket, w["key"]), timeout=a.timeout)
            res[p.name] = {"status": st, "ok": st == 200 and hashlib.md5(data).hexdigest() == w["md5"]}
        return w, res

    for rnd in range(a.readback_rounds):
        if rnd:
            time.sleep(a.readback_every_s)
        with cf.ThreadPoolExecutor(max_workers=16) as ex:
            for w, res in ex.map(get, todo):
                result[w["key"]] = (w, res, rnd)
        todo = [w for w, res, _ in result.values() if not all(r["ok"] for r in res.values())]
        run.event("readback_round", round=rnd, objects=len(result), not_ok_somewhere=len(todo))
        if not todo:
            break
    counts = {"acked": 0, "acked_lost": 0, "acked_unreadable_some": 0,
              "unknown_outcome": 0, "unknown_present": 0, "unknown_absent": 0,
              "failed_other": 0, "failed_other_present": 0, "failed_other_absent": 0}
    for w, res, rnd in result.values():
        anyok = any(r["ok"] for r in res.values())
        allok = all(r["ok"] for r in res.values())
        if w["class"] == "ok":
            counts["acked"] += 1
            counts["acked_lost"] += not anyok
            counts["acked_unreadable_some"] += anyok and not allok
            verdict = "ok" if allok else "lost" if not anyok else "unreadable_some"
        elif w["class"] == "timeout":
            counts["unknown_outcome"] += 1
            counts["unknown_present" if anyok else "unknown_absent"] += 1
            verdict = "unknown_present" if anyok else "unknown_absent"
        else:
            counts["failed_other"] += 1
            counts["failed_other_present" if anyok else "failed_other_absent"] += 1
            verdict = "failed_present" if anyok else "failed_absent"
        if verdict != "ok":
            run.row("readback.jsonl", {"key": w["key"], "written_via": w["gateway"], "write_class": w["class"],
                                       "verdict": verdict, "last_round": rnd, "by_gateway": res})
    return counts


def one_repeat(lab, a, run, rep):
    bucket = lab.bucket("n3")
    tag = "%s-r%d" % (uuid.uuid4().hex[:8], rep)
    if L.wait_gateways([p.gateway for p in lab.cloud], up=True, max_s=120) is None:
        raise SystemExit("not all 3 gateways answer: start SeaweedFS on every cloud PC first")
    if a.no_reset:
        L.ensure_bucket(lab.cloud[0].gateway, bucket)
    else:
        L.reset_bucket(lab, bucket, run)
    probes = write_probes(lab, a, bucket, tag)
    load = Load(lab, a, run, bucket, tag, probes)
    load.start()
    run.event("load_started", repeat=rep, rate=a.rate, probe_objects=len(probes))
    time.sleep(a.warmup_s)

    victim, leader, raw = pick_victim(lab, a.victim)
    role = "leader" if victim is leader else "non-leader"
    run.event("leader_at_kill", repeat=rep, leader=leader.name if leader else None, victim=victim.name,
              victim_role=role, cluster_status=raw)
    t_prompt, t_enter = L.prompt("POWER OFF %s (%s) NOW: pull the plug (no clean shutdown). "
                                 "Press Enter the moment it is off." % (victim.name, victim.host))
    run.event("power_off_confirmed", repeat=rep, pc=victim.name, prompt_shown=round(t_prompt, 3),
              enter=round(t_enter, 3))
    time.sleep(max(0.0, t_enter + a.down_s - time.time()))
    _, t_on = L.prompt("POWER ON %s again. When it has booted and you can log in, press Enter "
                       "(SeaweedFS is started on it next)." % victim.name)
    run.event("power_on_confirmed", repeat=rep, pc=victim.name, enter=round(t_on, 3))
    started = L.start_weed([victim], lab, run, "N3 rejoin")[victim.name]
    t_weed = started["t0"]
    up = L.wait_gateways([victim.gateway], up=True, max_s=a.max_wait_s)
    run.event("victim_gateway_up", repeat=rep, waited_s=up)

    t_end_wait = time.time() + a.max_wait_s
    while time.time() < t_end_wait:
        last = [load.last_bad(p.name, t_prompt) for p in lab.cloud]
        newest = max([x for x in last if x is not None], default=t_prompt)
        if time.time() - newest >= a.tail_s:
            break
        time.sleep(1)
    load.finish()
    run.event("load_stopped", repeat=rep, writes=len(load.writes))

    ev = load.events
    t_down, source = outage_moment(ev[victim.name], t_prompt, t_enter, a.timeout)
    run.event("outage_moment", repeat=rep, t_down=round(t_down, 3), enter_minus_t_down_s=round(t_enter - t_down, 3),
              source=source)
    others = [p for p in lab.cloud if p is not victim]
    live = {p.name: {"all": window(ev[p.name], t_down), "read": window(ev[p.name], t_down, ("read",)),
                     "write": window(ev[p.name], t_down, ("write",))} for p in others}
    vic_all = window(ev[victim.name], t_down)
    vic_from_weed = None
    if vic_all is not None:
        vic_from_weed = round(t_down + vic_all - t_weed, 3)
    vals = [v["all"] for v in live.values()]
    res = {
        "repeat": rep, "victim": victim.name, "victim_role": role, "leader_at_kill": leader.name if leader else None,
        "t_down": round(t_down, 3), "t_down_source": source, "enter_minus_t_down_s": round(t_enter - t_down, 3),
        "down_for_s_until_power_on_prompt_answered": round(t_on - t_down, 3),
        "live_window_s": None if None in vals else max(vals),
        "live_window_per_gateway": live,
        "rejoin_window_s": vic_all, "rejoin_from_weed_start_s": vic_from_weed,
        "writes": len(load.writes),
        "write_classes": {c: sum(1 for w in load.writes if w["class"] == c) for c in sorted({w["class"] for w in load.writes})},
    }
    time.sleep(a.settle_s)
    res.update(readback(lab, a, run, bucket, load.writes, victim))
    run.event("repeat_result", **{k: v for k, v in res.items() if k != "live_window_per_gateway"})
    return res


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    L.common_args(ap)
    ap.add_argument("--victim", help="override [n3] victim: leader, non-leader or a PC name")
    ap.add_argument("--rate", type=float, default=30.0, help="writes per second over all 3 gateways (default 30)")
    ap.add_argument("--warmup-s", type=float, default=20.0, help="load before the power-off prompt (default 20)")
    ap.add_argument("--down-s", type=float, default=30.0,
                    help="seconds after the power-off Enter before the power-on prompt (default 30)")
    ap.add_argument("--tail-s", type=float, default=30.0,
                    help="stop the load once every gateway has had no failure for this long (default 30)")
    ap.add_argument("--max-wait-s", type=float, default=600.0, help="give up waiting for recovery after this (default 600)")
    ap.add_argument("--probe-objects", type=int, default=20, help="objects each gateway reads per probe round (default 20)")
    ap.add_argument("--probe-every-s", type=float, default=0.25, help="probe round interval (default 0.25)")
    ap.add_argument("--timeout", type=float, default=2.5,
                    help="per-request timeout, seconds (default 2.5 = the nodes' request_timeout_ms)")
    ap.add_argument("--settle-s", type=float, default=10.0, help="wait after the load before the read-back (default 10)")
    ap.add_argument("--readback-rounds", type=int, default=3, help="read-back passes; later ones only re-read failures")
    ap.add_argument("--readback-every-s", type=float, default=10.0)
    ap.add_argument("--no-reset", action="store_true", help="do not reset the test bucket between repeats")
    a = ap.parse_args()
    lab = L.Lab(a.config)
    a.victim = a.victim or lab.section("n3").get("victim", "leader")
    run = L.Run("n3", a, lab)
    run.event("plan", victim=a.victim, rate=a.rate, repeats=a.repeats, down_s=a.down_s, timeout=a.timeout)
    L.confirm_start(a, "N3: %s writes/s through the 3 gateways; you power off the %s, %d repeat(s)." % (
        a.rate, a.victim, a.repeats))
    reps = []
    for rep in range(1, a.repeats + 1):
        run.event("repeat_start", repeat=rep)
        reps.append(one_repeat(lab, a, run, rep))

    keys = ["live_window_s", "rejoin_window_s", "rejoin_from_weed_start_s", "acked", "acked_lost",
            "acked_unreadable_some", "unknown_outcome", "unknown_present", "unknown_absent",
            "failed_other", "failed_other_present", "failed_other_absent", "writes"]
    agg = {k: L.describe([r.get(k) for r in reps]) for k in keys}
    md = ["# N3 power-off under load: %s" % run.run_id, "",
          "%s writes/s through all 3 gateways; victim spec `%s`; %d repeat(s). Windows from the victim's last "
          "successful request." % (a.rate, a.victim, len(reps)), "",
          "| repeat | victim | role | leader at kill | live window s | rejoin window s | from weed start s | acked | lost | unknown present / absent | failed other present / absent |",
          "|---|---|---|---|---|---|---|---|---|---|---|"]
    for r in reps:
        md.append("| %d | %s | %s | %s | %s | %s | %s | %d | %d | %d / %d | %d / %d |" % (
            r["repeat"], r["victim"], r["victim_role"], r["leader_at_kill"], r["live_window_s"], r["rejoin_window_s"],
            r["rejoin_from_weed_start_s"], r["acked"], r["acked_lost"], r["unknown_present"], r["unknown_absent"],
            r["failed_other_present"], r["failed_other_absent"]))
    md += ["", "- live window (two other gateways): %s" % L.fmt_desc(agg["live_window_s"], " s"),
           "- rejoin window (victim's gateway): %s" % L.fmt_desc(agg["rejoin_window_s"], " s"),
           "- acknowledged writes lost: %s" % L.fmt_desc(agg["acked_lost"]),
           "- unknown outcome (timed out), present: %s; absent: %s" % (
               L.fmt_desc(agg["unknown_present"]), L.fmt_desc(agg["unknown_absent"]))]
    run.finish({"test": "n3", "run_id": run.run_id, "victim_spec": a.victim, "rate": a.rate,
                "repeats": len(reps), "results": agg, "per_repeat": reps}, "\n".join(md) + "\n")


if __name__ == "__main__":
    main()
