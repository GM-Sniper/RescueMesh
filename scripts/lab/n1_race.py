#!/usr/bin/env python3
"""N1: do conditional PUTs have exactly one winner when 24 writers race on one key through the 3 gateways?

Per round, one shared key, 24 writers (8 per gateway: writer i uses cloud PC i mod 3), released at
the same moment:
  create   If-None-Match: *                        exactly one 2xx expected, the rest 412
  cas      key pre-written once (ETag E), If-Match: E   exactly one 2xx expected, the rest 412
Phases: all-up (all 3 PCs' SeaweedFS running), then one-down (SeaweedFS of [n1] stop_pc SIGKILLed,
started again afterwards). Both modes in each phase.

Parallel batches (--parallel K, default 5): K independent rounds run at once, each on its own key,
each a full 24-writer race (24 x K writer connections). SeaweedFS's conditional-write lock is per
key, so the rounds do not wait on each other. Results stay per round.

Every writer's final answer is collected: the per-PUT --timeout (default 30 s) is longer than the
last loser's 412 (losers answer in 1 s steps on 4.56; slowest seen 12.1 s with --parallel 5, past 20 s
with --parallel 1). A round ends when its
last writer answers. A writer that still times out (or whose connection broke after it sent) has an
UNKNOWN outcome: it may have got a 2xx that we never saw, i.e. a hidden second winner. Writers aimed
at the stopped PC in the one-down phase are not unknown: that SeaweedFS was confirmed down before
the phase and stays down for all of it, so their writes cannot land (counted apart).

After each round the key is read back; the stored object must be the observed winner's (each
writer's body names the writer). Verdict per round:
  pass          exactly 1 observed winner, the read-back is that winner's object, 0 unknown outcomes
  fail          2+ observed winners, or the stored object is another writer's than the winner's
  inconclusive  no fail, but unknown outcomes or a read-back that never answered
  no_winner     0 observed winners, 0 unknown outcomes (a liveness problem, not a safety one)

Layouts:
  --layout split   8 writers per round on each of the 3 client PCs (an agent per client PC, this
                   script with `agent`); this coordinator sends the batch's keys, waits until all
                   writers are connected and waiting, then sends "go" to the 3 agents over TCP. No
                   clocks are compared between PCs: agents report statuses and their own durations.
  --layout single  all writers in this process (still through all 3 gateways).

Raw: rounds.jsonl, one row per round: repeat, phase, mode, round, batch, key, number of winners,
each winner's writer index and gateway, every writer's [index, gateway, status, class, ms], the
unknown outcomes, the read-back and the verdict.
Summary: verdicts, rounds with 0, 1 and 2+ winners, unknown outcomes, read-back mismatches, the
share of wins per gateway and the time per round and per batch, per repeat and as
mean / SD / min-max over the repeats.

  python3 scripts/lab/n1_race.py --layout split            # coordinator, on one client PC
  python3 scripts/lab/n1_race.py agent --port 7701         # on each client PC (ssh mode starts it)
"""

import argparse
import json
import os
import re
import socket
import subprocess
import sys
import threading
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lablib as L  # noqa: E402


def body_of(writer, key):
    return ("writer-%d-%s" % (writer, key)).encode()


def unknown_outcome(cls, note):
    """True if the writer may have been sent and got no final answer: a timeout, or a transport
    error after the connection was up. A refused connection ('connect: ...') never sent anything."""
    if cls == "timeout":
        return True
    return cls in ("client_error", "5xx") and (note or "").startswith("transport")


# ---------------------------------------------------------------- writers (agent side)

class Writers:
    """A fixed set of writers for one round, each with its own keep-alive connection to its gateway."""

    def __init__(self, writers, timeout):
        self.writers = [{"index": i, "gw": name, "conn": L.Gateway(url, timeout)} for i, name, url in writers]
        self.threads = []
        self.results = []

    def prepare(self, key, mode, etag):
        """Starts one thread per writer; returns once every writer is connected and waiting."""
        n = len(self.writers)
        ready = threading.Barrier(n + 1)
        self.go = threading.Event()
        self.results = [None] * n

        def work(slot, w):
            gw = w["conn"]
            try:
                gw.ensure_connected()
                connect_err = None
            except OSError as e:
                gw.close()
                connect_err = "connect: %r" % e
            body = body_of(w["index"], key)
            headers = {"Content-Type": "application/octet-stream"}
            if mode == "create":
                headers["If-None-Match"] = "*"
            else:
                headers["If-Match"] = etag
            ready.wait()
            self.go.wait()
            t0 = time.perf_counter()
            if connect_err:
                st, hdr, data, err = -1, {}, b"", connect_err
            else:
                st, hdr, data, err = gw.request("PUT", key, body=body, headers=headers)
            ms = round((time.perf_counter() - t0) * 1000, 2)
            cls = L.classify(st, err)
            note = err or ("" if cls == "ok" else data[:120].decode(errors="replace"))
            self.results[slot] = [w["index"], w["gw"], st, cls, ms, note]

        self.threads = [threading.Thread(target=work, args=(s, w), daemon=True) for s, w in enumerate(self.writers)]
        for t in self.threads:
            t.start()
        ready.wait()

    def release(self):
        self.go.set()

    def collect(self):
        for t in self.threads:
            t.join()
        return self.results

    def close(self):
        for w in self.writers:
            w["conn"].close()


class Batch:
    """K writer sets (one per parallel round), created on first use and reused."""

    def __init__(self, writers, timeout):
        self.plan, self.timeout, self.sets = writers, timeout, []

    def prepare(self, races):
        while len(self.sets) < len(races):
            self.sets.append(Writers(self.plan, self.timeout))
        prep = [threading.Thread(target=s.prepare, args=(r["key"], r["mode"], r.get("etag")))
                for s, r in zip(self.sets, races)]
        for t in prep:
            t.start()
        for t in prep:
            t.join()
        self.n = len(races)

    def fire(self):
        for s in self.sets[:self.n]:  # all K rounds released back to back
            s.release()
        return [s.collect() for s in self.sets[:self.n]]

    def close(self):
        for s in self.sets:
            s.close()


def send(sock, obj):
    sock.sendall((json.dumps(obj) + "\n").encode())


def agent_main(a):
    """Serves one coordinator connection, then exits."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((a.bind, a.port))
    srv.listen(1)
    print("n1 agent listening on port %d" % a.port, flush=True)
    conn, peer = srv.accept()
    conn.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    print("coordinator connected from %s" % (peer,), flush=True)
    f = conn.makefile("r")
    batch = None
    rounds = 0
    for line in f:
        msg = json.loads(line)
        cmd = msg["cmd"]
        if cmd == "hello":
            batch = Batch(msg["writers"], msg["timeout"])
            send(conn, {"ok": True, "host": socket.gethostname(), "writers": len(msg["writers"])})
        elif cmd == "prep":
            batch.prepare(msg["races"])
            send(conn, {"ready": True})
        elif cmd == "go":
            res = batch.fire()
            send(conn, {"results": res})
            rounds += len(res)
        elif cmd == "bye":
            break
    if batch:
        batch.close()
    conn.close()
    print("n1 agent done after %d rounds" % rounds, flush=True)


# ---------------------------------------------------------------- coordinator

class LocalAgent:
    def __init__(self, writers, timeout):
        self.b = Batch(writers, timeout)
        self.name = "local"

    def prep(self, races):
        self.b.prepare(races)

    def go_send(self):
        self.results = self.b.fire()

    def go_collect(self):
        return self.results

    def bye(self):
        self.b.close()


class RemoteAgent:
    def __init__(self, pc, port, writers, timeout, connect_s=90):
        self.name = pc.name
        t0 = time.time()
        while True:
            try:
                self.sock = socket.create_connection((pc.host, port), timeout=5)
                break
            except OSError as e:
                if time.time() - t0 > connect_s:
                    raise SystemExit("cannot reach the n1 agent on %s (%s:%d): %r" % (pc.name, pc.host, port, e))
                time.sleep(1)
        self.sock.settimeout(None)
        self.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        self.f = self.sock.makefile("r")
        send(self.sock, {"cmd": "hello", "writers": writers, "timeout": timeout})
        self.hello = json.loads(self.f.readline())
        self.go_bytes = (json.dumps({"cmd": "go"}) + "\n").encode()

    def prep(self, races):
        send(self.sock, {"cmd": "prep", "races": races})

    def prep_wait(self):
        line = self.f.readline()
        if not line:
            raise SystemExit("agent %s closed the connection" % self.name)
        return json.loads(line)

    def go_send(self):
        self.sock.sendall(self.go_bytes)

    def go_collect(self):
        line = self.f.readline()
        if not line:
            raise SystemExit("agent %s closed the connection" % self.name)
        return json.loads(line)["results"]

    def bye(self):
        try:
            send(self.sock, {"cmd": "bye"})
            self.sock.close()
        except OSError:
            pass


def writer_plan(lab, n_writers):
    """Writer i -> cloud PC i mod 3 (8 per gateway for 24)."""
    return [[i, lab.cloud[i % 3].name, lab.cloud[i % 3].gateway] for i in range(n_writers)]


def start_agents(lab, a, run, plan):
    clients = lab.clients
    if len(clients) != 3:
        raise SystemExit("--layout split needs 3 client PCs in the config, found %d" % len(clients))
    if a.writers % 3:
        raise SystemExit("--layout split needs --writers to be a multiple of 3")
    port = int(lab.section("n1").get("agent_port", 7701))
    py = lab.tools.get("python", "python3")
    cmd = "%s scripts/lab/n1_race.py agent --port %d" % (py, port)
    per = a.writers // 3
    procs, manual = [], []
    for c in clients:
        if c.mode == "ssh":
            log = open(run.path("agent-%s.log" % c.name), "a")
            procs.append(subprocess.Popen([L._bash(), L.PCCTL, "bg", cmd], env=L._env(c), stdout=log,
                                          stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL))
            run.event("agent_started", pc=c.name, command=cmd, via="ssh")
        else:
            manual.append(c)
    if manual:
        L.prompt("MANUAL STEP: start the N1 writer agent on %s. On each, in its repo, run:\n>>>     %s\n"
                 ">>> and press Enter here when each prints 'listening'." % (", ".join(c.name for c in manual), cmd))
        for c in manual:
            run.event("agent_started", pc=c.name, command=cmd, via="manual")
    agents = []
    for k, c in enumerate(clients):
        agents.append(RemoteAgent(c, port, plan[k * per:(k + 1) * per], a.timeout))
        run.event("agent_connected", pc=c.name, hello=agents[-1].hello)
    return agents, procs


def race_batch(agents, races, split):
    """Runs len(races) rounds at once; returns each round's writer results, sorted."""
    for ag in agents:
        ag.prep(races)
    if split:
        for ag in agents:
            ag.prep_wait()
        for ag in agents:  # the "go": one small write per agent, back to back
            ag.go_send()
    else:
        agents[0].go_send()
    per_race = [[] for _ in races]
    for ag in agents:
        for k, res in enumerate(ag.go_collect()):
            per_race[k] += res
    return [sorted(r) for r in per_race]


def first_answer(probes, method, key, **kw):
    """Ask the gateways in turn; the first that answers at all (a PC may be down) decides."""
    last = (-1, {}, b"", "no gateway", None)
    for name, gw in probes:
        st, hdr, data, err = gw.call(method, key, **kw)
        if st != -1 and st < 500:
            return st, hdr, data, err, name
        last = (st, hdr, data, err, name)
    return last


def read_back(probes, key, prefer, max_s):
    """Who does the stored object belong to? Reads through the winner's gateway first (a filer that
    has not caught up yet answers 404, or the initial object in cas). Retries those two answers for
    up to max_s; another writer's object is never a stale read, so it is returned at once.
    Returns {"stored": writer index | "initial" | "missing" | "other" | None, ...}."""
    order = sorted(probes, key=lambda p: p[0] != prefer)
    t0 = time.time()
    while True:
        st, hdr, data, err, via = first_answer(order, "GET", key)
        if st == 200 and data.startswith(b"writer-"):
            m = re.match(rb"writer-(\d+)-", data)
            ok = m and data == body_of(int(m.group(1)), key)
            return {"stored": int(m.group(1)) if ok else "other", "via": via, "status": st,
                    "waited_s": round(time.time() - t0, 2)}
        stored = "initial" if (st == 200 and data.startswith(b"initial-")) else \
                 "missing" if st == 404 else ("other" if st == 200 else None)
        if time.time() - t0 >= max_s:
            return {"stored": stored, "via": via, "status": st, "error": err, "waited_s": round(time.time() - t0, 2)}
        time.sleep(0.25)


def verdict(winners, unknown, rb):
    if len(winners) >= 2:
        return "fail"
    stored = rb["stored"]
    if len(winners) == 1 and stored != winners[0][0] and stored not in (None, "missing", "initial"):
        return "fail"  # someone else's object is stored: a second winner overwrote it
    if unknown or stored is None:
        return "inconclusive"
    if len(winners) == 1:
        return "pass" if stored == winners[0][0] else "inconclusive"  # read-back never caught up
    if isinstance(stored, int) or stored == "other":
        return "fail"  # 0 observed winners and no unknown outcome, yet a writer's object is stored
    return "no_winner"


def run_phase(lab, a, run, agents, split, rep, phase, live_names, run_tag):
    bucket = lab.bucket("n1")
    probes = [(p.name, L.Gateway(p.gateway, a.timeout)) for p in lab.cloud if p.name in live_names]
    out = {}
    for mode in a.modes:
        stats = {"rounds": 0, "setup_failed": 0, "zero": 0, "one": 0, "two_plus": 0,
                 "verdicts": {"pass": 0, "fail": 0, "inconclusive": 0, "no_winner": 0},
                 "unknown_outcome_writers": 0, "rounds_with_unknown": 0, "readback_mismatch": 0,
                 "down_gateway_writers": 0,
                 "wins_per_gateway": {p.name: 0 for p in lab.cloud}, "classes": {}, "round_ms": [], "batch_ms": []}
        t_mode = time.time()
        r = 0
        batch_no = 0
        while r < a.rounds:
            races = []
            for slot in range(min(a.parallel, a.rounds - r)):
                rr = r + slot
                key = "/%s/n1/%s/r%d/%s/%s/%06d" % (bucket, run_tag, rep, phase, mode, rr)
                etag = None
                if mode == "cas":
                    st, hdr, _, err, via = first_answer(probes, "PUT", key, body=("initial-" + key).encode(),
                                                        headers={"Content-Type": "application/octet-stream"})
                    if not (200 <= st < 300) or "etag" not in hdr:
                        stats["setup_failed"] += 1
                        run.row("rounds.jsonl", {"repeat": rep, "phase": phase, "mode": mode, "round": rr,
                                                 "batch": batch_no, "setup_failed": True, "status": st, "error": err})
                        continue
                    etag = hdr["etag"]
                races.append({"round": rr, "key": key, "mode": mode, "etag": etag})
            r += min(a.parallel, a.rounds - r)
            if not races:
                batch_no += 1
                continue
            t_batch = time.perf_counter()
            results = race_batch(agents, [{"key": x["key"], "mode": mode, "etag": x["etag"]} for x in races], split)
            batch_ms = round((time.perf_counter() - t_batch) * 1000, 1)
            stats["batch_ms"].append(batch_ms)
            for race, res in zip(races, results):
                key = race["key"]
                round_ms = max((x[4] for x in res), default=0.0)  # until this round's last writer answered
                winners = [x for x in res if x[3] == "ok"]
                # A writer aimed at the stopped PC cannot have landed: its SeaweedFS was confirmed down
                # before this phase and stays down for all of it. A broken keep-alive to it is a known
                # failure, counted apart, not an unknown outcome.
                unknown = [x for x in res if unknown_outcome(x[3], x[5]) and x[1] in live_names]
                down_gw = [x for x in res if x[1] not in live_names and x[3] != "ok"]
                rb = read_back(probes, key, winners[0][1] if winners else None, a.readback_s)
                v = verdict(winners, unknown, rb)
                stats["down_gateway_writers"] += len(down_gw)
                stats["rounds"] += 1
                stats["round_ms"].append(round_ms)
                n = len(winners)
                stats["zero" if n == 0 else "one" if n == 1 else "two_plus"] += 1
                stats["verdicts"][v] += 1
                stats["unknown_outcome_writers"] += len(unknown)
                stats["rounds_with_unknown"] += 1 if unknown else 0
                if n == 1 and rb["stored"] != winners[0][0] and rb["stored"] not in (None, "missing", "initial"):
                    stats["readback_mismatch"] += 1
                for w in winners:
                    stats["wins_per_gateway"][w[1]] += 1
                for x in res:
                    stats["classes"][x[3]] = stats["classes"].get(x[3], 0) + 1
                row = {"repeat": rep, "phase": phase, "mode": mode, "round": race["round"], "batch": batch_no,
                       "parallel": len(races), "key": key, "winners": n,
                       "winner_writers": [{"writer": w[0], "gateway": w[1]} for w in winners],
                       "unknown_outcome": [{"writer": x[0], "gateway": x[1], "class": x[3], "note": x[5]} for x in unknown],
                       "readback": rb, "verdict": v, "round_ms": round_ms, "batch_ms": batch_ms,
                       "writers": [x[:5] for x in res]}
                if v != "pass":
                    row["errors"] = {str(x[0]): x[5] for x in res if x[3] not in ("ok", "real_412")}
                    seen = {}
                    for name, gw in probes:
                        st, hdr, _, err = gw.call("HEAD", key)
                        seen[name] = {"status": st, "etag": hdr.get("etag"), "error": err}
                    row["etag_now_by_gateway"] = seen
                run.row("rounds.jsonl", row)
            batch_no += 1
            done = stats["rounds"] + stats["setup_failed"]
            if a.progress and (done // a.progress) != ((done - len(races)) // a.progress):
                vd = stats["verdicts"]
                print("  rep %d %s %s: %d/%d rounds, pass %d, fail %d, inconclusive %d, no winner %d, "
                      "unknown outcomes %d (%.0f s)" % (rep, phase, mode, done, a.rounds, vd["pass"], vd["fail"],
                                                        vd["inconclusive"], vd["no_winner"],
                                                        stats["unknown_outcome_writers"], time.time() - t_mode), flush=True)
        total_wins = sum(stats["wins_per_gateway"].values())
        stats["win_share_per_gateway"] = {k: (round(v / total_wins, 4) if total_wins else None)
                                          for k, v in stats["wins_per_gateway"].items()}
        rm = stats.pop("round_ms")
        bm = stats.pop("batch_ms")
        stats["round_ms_mean"] = round(sum(rm) / len(rm), 1) if rm else None
        stats["round_ms_p99"] = L.pct(rm, 99)
        stats["batch_ms_mean"] = round(sum(bm) / len(bm), 1) if bm else None
        stats["batches"] = len(bm)
        stats["wall_s"] = round(time.time() - t_mode, 1)
        stats["wall_s_per_round"] = round(stats["wall_s"] / stats["rounds"], 2) if stats["rounds"] else None
        out[mode] = stats
        run.event("mode_done", repeat=rep, phase=phase, mode=mode, parallel=a.parallel, verdicts=stats["verdicts"],
                  zero=stats["zero"], one=stats["one"], two_plus=stats["two_plus"],
                  unknown_outcome_writers=stats["unknown_outcome_writers"], setup_failed=stats["setup_failed"],
                  round_ms_mean=stats["round_ms_mean"], batch_ms_mean=stats["batch_ms_mean"],
                  wall_s=stats["wall_s"], wall_s_per_round=stats["wall_s_per_round"])
    for _, gw in probes:
        gw.close()
    return out


def coordinator(a):
    lab = L.Lab(a.config)
    run = L.Run("n1", a, lab)
    stop_pc = lab.pc(a.stop_pc or lab.section("n1").get("stop_pc", "PC3"))
    if stop_pc.role != "cloud":
        raise SystemExit("stop_pc %s is not a cloud PC" % stop_pc.name)
    phases = ["all-up", "one-down"] if a.phase == "both" else [a.phase]
    plan = writer_plan(lab, a.writers)
    run.event("plan", layout=a.layout, writers=a.writers, rounds=a.rounds, parallel=a.parallel, timeout_s=a.timeout,
              modes=a.modes, phases=phases, repeats=a.repeats, stop_pc=stop_pc.name,
              writer_gateways={str(i): g for i, g, _ in plan})
    L.confirm_start(a, "N1: %d writers (%s layout), %d rounds per mode %s in batches of %d, per-PUT timeout %g s, "
                       "phases %s, %d repeat(s); one-down stops %s's SeaweedFS (SIGKILL)."
                    % (a.writers, a.layout, a.rounds, a.modes, a.parallel, a.timeout, phases, a.repeats, stop_pc.name))
    split = a.layout == "split"
    procs = []
    if split:
        agents, procs = start_agents(lab, a, run, plan)
    else:
        agents = [LocalAgent(plan, a.timeout)]
    run_tag = uuid.uuid4().hex[:8]
    per_repeat = []
    try:
        for rep in range(1, a.repeats + 1):
            run.event("repeat_start", repeat=rep)
            if L.wait_gateways([p.gateway for p in lab.cloud], up=True, max_s=60) is None:
                raise SystemExit("not all 3 gateways answer: start SeaweedFS on every cloud PC first")
            if not a.no_reset:
                L.reset_bucket(lab, lab.bucket("n1"), run)
            else:
                L.ensure_bucket(lab.cloud[0].gateway, lab.bucket("n1"))
            res = {}
            for phase in phases:
                live = [p.name for p in lab.cloud]
                if phase == "one-down":
                    L.kill_weed([stop_pc], run, "N1 one-down phase")
                    down = L.wait_gateways([stop_pc.gateway], up=False, max_s=60)
                    run.event("stop_pc_gateway_down", pc=stop_pc.name, waited_s=down)
                    if down is None:
                        raise SystemExit("%s's gateway still answers 60 s after the kill: the kill did not work" % stop_pc.name)
                    live = [p.name for p in lab.cloud if p is not stop_pc]
                    others = [p.gateway for p in lab.cloud if p is not stop_pc]
                    waited = L.wait_gateways(others, up=True, max_s=120)
                    run.event("live_gateways_up", waited_s=waited)
                    if waited is None:
                        raise SystemExit("the two other gateways do not answer")
                    time.sleep(a.settle_s)
                res[phase] = run_phase(lab, a, run, agents, split, rep, phase, live, run_tag)
                if phase == "one-down":
                    L.start_weed([stop_pc], lab, run, "after N1 one-down phase")
                    up = L.wait_gateways([stop_pc.gateway], up=True, max_s=180)
                    run.event("stop_pc_gateway_up", pc=stop_pc.name, waited_s=up)
                    if up is None:
                        raise SystemExit("%s's gateway does not answer 180 s after the start" % stop_pc.name)
                    time.sleep(a.settle_s)
            per_repeat.append(res)
            run.event("repeat_done", repeat=rep)
    finally:
        for ag in agents:
            ag.bye()
        for p in procs:
            try:
                p.wait(timeout=15)
            except subprocess.TimeoutExpired:
                p.kill()
    summarize(run, a, lab, phases, per_repeat, stop_pc)


def summarize(run, a, lab, phases, per_repeat, stop_pc):
    agg = {}
    md = ["# N1 race: %s" % run.run_id, "",
          "Layout **%s**, %d writers (writer i -> gateway of cloud PC i mod 3), %d rounds per mode in batches of %d, "
          "per-PUT timeout %g s, %d repeat(s). One-down phase: %s's SeaweedFS SIGKILLed."
          % (a.layout, a.writers, a.rounds, a.parallel, a.timeout, len(per_repeat), stop_pc.name), "",
          "Verdicts: pass = 1 winner, its object read back, every writer answered; fail = 2+ winners or another "
          "writer's object stored; inconclusive = unknown outcomes (timeouts) or no read-back; no_winner = 0 winners.", ""]
    overall = {"pass": 0, "fail": 0, "inconclusive": 0, "no_winner": 0}
    for phase in phases:
        for mode in a.modes:
            reps = [r[phase][mode] for r in per_repeat]
            total_rounds = sum(x["rounds"] for x in reps)
            total_double = sum(x["two_plus"] for x in reps)
            total_fail = sum(x["verdicts"]["fail"] for x in reps)
            total_pass = sum(x["verdicts"]["pass"] for x in reps)
            for x in reps:
                for k, v in x["verdicts"].items():
                    overall[k] += v
            a_ = {
                "rounds_total": total_rounds,
                "verdicts_total": {k: sum(x["verdicts"][k] for x in reps) for k in overall},
                "unknown_outcome_writers_total": sum(x["unknown_outcome_writers"] for x in reps),
                "readback_mismatch_total": sum(x["readback_mismatch"] for x in reps),
                "zero_winners": L.describe([x["zero"] for x in reps]),
                "one_winner": L.describe([x["one"] for x in reps]),
                "two_plus_winners": L.describe([x["two_plus"] for x in reps]),
                "setup_failed": L.describe([x["setup_failed"] for x in reps]),
                "win_share_per_gateway": {g: L.describe([x["win_share_per_gateway"][g] for x in reps])
                                          for g in reps[0]["win_share_per_gateway"]},
                "round_ms_mean": L.describe([x["round_ms_mean"] for x in reps]),
                "batch_ms_mean": L.describe([x["batch_ms_mean"] for x in reps]),
                "wall_s_per_round": L.describe([x["wall_s_per_round"] for x in reps]),
                # Rule of three: with 0 events in N trials the 95% upper bound on the rate is 3/N.
                # Counted over the conclusive (pass) rounds only.
                "fail_rate_upper95_if_zero": (round(3.0 / total_pass, 6) if total_pass and not total_fail and not total_double else None),
                "per_repeat": reps,
            }
            agg["%s/%s" % (phase, mode)] = a_
            md += ["## %s, %s" % (phase, mode), "",
                   "| repeat | rounds | pass | fail | inconclusive | no winner | 2+ winners | unknown outcomes | read-back mismatch | setup failed | win share per gateway | mean round ms | mean batch ms | wall s per round |",
                   "|---|---|---|---|---|---|---|---|---|---|---|---|---|---|"]
            for i, x in enumerate(reps, 1):
                vd = x["verdicts"]
                md.append("| %d | %d | %d | %d | %d | %d | %d | %d | %d | %d | %s | %s | %s | %s |" % (
                    i, x["rounds"], vd["pass"], vd["fail"], vd["inconclusive"], vd["no_winner"], x["two_plus"],
                    x["unknown_outcome_writers"], x["readback_mismatch"], x["setup_failed"],
                    ", ".join("%s %s" % (g, v) for g, v in x["win_share_per_gateway"].items()),
                    x["round_ms_mean"], x["batch_ms_mean"], x["wall_s_per_round"]))
            md += ["", "- verdicts: %s" % a_["verdicts_total"],
                   "- unknown outcomes (writers): %d; read-back mismatches: %d; writers aimed at the stopped PC "
                   "(failed, not unknown): %d" % (a_["unknown_outcome_writers_total"], a_["readback_mismatch_total"],
                                                  sum(x["down_gateway_writers"] for x in reps)),
                   "- 2+ winners: %s" % L.fmt_desc(a_["two_plus_winners"]),
                   "- 0 winners: %s" % L.fmt_desc(a_["zero_winners"])]
            for g, d in a_["win_share_per_gateway"].items():
                md.append("- win share %s: %s" % (g, L.fmt_desc(d)))
            if a_["fail_rate_upper95_if_zero"] is not None:
                md.append("- 0 failed rounds in %d conclusive rounds: rate < %.4f%% at 95%% (rule of three)" % (
                    total_pass, 100 * a_["fail_rate_upper95_if_zero"]))
            md.append("")
    md.insert(4, "**Overall: %s**" % ", ".join("%s %d" % kv for kv in overall.items()))
    md.insert(5, "")
    summary = {"test": "n1", "run_id": run.run_id, "layout": a.layout, "writers": a.writers, "rounds": a.rounds,
               "parallel": a.parallel, "timeout_s": a.timeout, "modes": a.modes, "phases": phases,
               "repeats": len(per_repeat), "stop_pc": stop_pc.name, "verdicts": overall, "results": agg}
    run.finish(summary, "\n".join(md) + "\n")


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "agent":
        ap = argparse.ArgumentParser(description="N1 writer agent (one per client PC)")
        ap.add_argument("cmd")
        ap.add_argument("--port", type=int, default=7701)
        ap.add_argument("--bind", default="0.0.0.0", help="address to listen on (default all)")
        agent_main(ap.parse_args())
        return
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    L.common_args(ap)
    ap.add_argument("--layout", choices=["split", "single"], required=True)
    ap.add_argument("--rounds", type=int, default=300, help="rounds per mode per phase (default 300)")
    ap.add_argument("--parallel", type=int, default=5,
                    help="rounds run at once, each on its own key, each a full race (default 5)")
    ap.add_argument("--writers", type=int, default=24, help="writers per round (default 24)")
    ap.add_argument("--modes", default="create,cas", help="create, cas or both (default create,cas)")
    ap.add_argument("--phase", choices=["all-up", "one-down", "both"], default="both")
    ap.add_argument("--stop-pc", help="override [n1] stop_pc")
    ap.add_argument("--settle-s", type=float, default=10.0,
                    help="wait after a SeaweedFS kill or start before racing again (default 10)")
    ap.add_argument("--timeout", type=float, default=30.0,
                    help="per-PUT timeout, seconds (default 30: longer than the last loser's 412, so every "
                         "writer's final answer is seen; a writer that still times out is an unknown outcome)")
    ap.add_argument("--readback-s", type=float, default=5.0,
                    help="how long the read-back retries a 404 / the initial object before giving up (default 5)")
    ap.add_argument("--progress", type=int, default=100, help="print a line every N rounds (0 = off)")
    ap.add_argument("--no-reset", action="store_true", help="do not reset the test bucket between repeats")
    a = ap.parse_args()
    a.modes = [m.strip() for m in a.modes.split(",") if m.strip()]
    if any(m not in ("create", "cas") for m in a.modes):
        raise SystemExit("--modes: create and/or cas")
    if a.parallel < 1:
        raise SystemExit("--parallel must be at least 1")
    coordinator(a)


if __name__ == "__main__":
    main()
