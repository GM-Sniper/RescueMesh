#!/usr/bin/env python3
"""N1: do conditional PUTs have exactly one winner when 24 writers race on one key through the 3 gateways?

Per round, one shared key, 24 writers (8 per gateway: writer i uses cloud PC i mod 3), released at
the same moment:
  create   If-None-Match: *                        exactly one 2xx expected, the rest 412
  cas      key pre-written once (ETag E), If-Match: E   exactly one 2xx expected, the rest 412
Phases: all-up (all 3 PCs' SeaweedFS running), then one-down (SeaweedFS of [n1] stop_pc SIGKILLed,
started again afterwards). Both modes in each phase.

Layouts:
  --layout split   8 writers on each of the 3 client PCs (an agent per client PC, this script with
                   `agent`); this coordinator sends each round's key, waits until all 24 writers are
                   connected and waiting, then sends "go" to the 3 agents over TCP. No clocks are
                   compared between PCs: agents report statuses and their own durations only.
  --layout single  all 24 writers in this process (still through all 3 gateways).

Raw: rounds.jsonl, one row per round: repeat, phase, mode, round, number of winners, each winner's
writer index and gateway, and every writer's [index, gateway, status, class, ms].
Summary: rounds with 0, 1 and 2+ winners and the share of wins per gateway, per repeat and as
mean / SD / min-max over the repeats.

  python3 scripts/lab/n1_race.py --layout split            # coordinator, on one client PC
  python3 scripts/lab/n1_race.py agent --port 7701         # on each client PC (ssh mode starts it)
"""

import argparse
import json
import os
import socket
import subprocess
import sys
import threading
import time
import uuid

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lablib as L  # noqa: E402


# ---------------------------------------------------------------- writers (agent side)

class Writers:
    """A fixed set of writers, each with its own keep-alive connection to its gateway."""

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
            body = ("writer-%d-%s" % (w["index"], key)).encode()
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

    def fire(self):
        self.go.set()
        for t in self.threads:
            t.join()
        return self.results

    def close(self):
        for w in self.writers:
            w["conn"].close()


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
    writers = None
    rounds = 0
    for line in f:
        msg = json.loads(line)
        cmd = msg["cmd"]
        if cmd == "hello":
            writers = Writers(msg["writers"], msg["timeout"])
            send(conn, {"ok": True, "host": socket.gethostname(), "writers": len(msg["writers"])})
        elif cmd == "prep":
            writers.prepare(msg["key"], msg["mode"], msg.get("etag"))
            send(conn, {"ready": True})
        elif cmd == "go":
            send(conn, {"results": writers.fire()})
            rounds += 1
        elif cmd == "bye":
            break
    if writers:
        writers.close()
    conn.close()
    print("n1 agent done after %d rounds" % rounds, flush=True)


# ---------------------------------------------------------------- coordinator

class LocalAgent:
    def __init__(self, writers, timeout):
        self.w = Writers(writers, timeout)
        self.name = "local"

    def prep(self, key, mode, etag):
        self.w.prepare(key, mode, etag)

    def go_send(self):
        self.results = self.w.fire()

    def go_collect(self):
        return self.results

    def bye(self):
        self.w.close()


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

    def prep(self, key, mode, etag):
        send(self.sock, {"cmd": "prep", "key": key, "mode": mode, "etag": etag})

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


def race_round(agents, key, mode, etag, split):
    for ag in agents:
        ag.prep(key, mode, etag)
    if split:
        for ag in agents:
            ag.prep_wait()
        for ag in agents:  # the "go": one small write per agent, back to back
            ag.go_send()
    else:
        agents[0].go_send()
    res = []
    for ag in agents:
        res += ag.go_collect()
    return sorted(res)


def first_answer(probes, method, key, **kw):
    """Ask the gateways in turn; the first that answers at all (a PC may be down) decides."""
    last = (-1, {}, b"", "no gateway", None)
    for name, gw in probes:
        st, hdr, data, err = gw.call(method, key, **kw)
        if st != -1 and st < 500:
            return st, hdr, data, err, name
        last = (st, hdr, data, err, name)
    return last


def run_phase(lab, a, run, agents, split, rep, phase, live_names, run_tag):
    bucket = lab.bucket("n1")
    probes = [(p.name, L.Gateway(p.gateway, a.timeout)) for p in lab.cloud if p.name in live_names]
    out = {}
    for mode in a.modes:
        stats = {"rounds": 0, "setup_failed": 0, "zero": 0, "one": 0, "two_plus": 0,
                 "wins_per_gateway": {p.name: 0 for p in lab.cloud}, "classes": {}, "round_ms": []}
        t_mode = time.time()
        for r in range(a.rounds):
            key = "/%s/n1/%s/r%d/%s/%s/%06d" % (bucket, run_tag, rep, phase, mode, r)
            etag = None
            t_round = time.perf_counter()
            if mode == "cas":
                st, hdr, _, err, via = first_answer(probes, "PUT", key, body=("initial-" + key).encode(),
                                                    headers={"Content-Type": "application/octet-stream"})
                if not (200 <= st < 300) or "etag" not in hdr:
                    stats["setup_failed"] += 1
                    run.row("rounds.jsonl", {"repeat": rep, "phase": phase, "mode": mode, "round": r,
                                             "setup_failed": True, "status": st, "error": err})
                    continue
                etag = hdr["etag"]
            res = race_round(agents, key, mode, etag, split)
            round_ms = round((time.perf_counter() - t_round) * 1000, 1)
            winners = [x for x in res if x[3] == "ok"]
            stats["rounds"] += 1
            stats["round_ms"].append(round_ms)
            n = len(winners)
            stats["zero" if n == 0 else "one" if n == 1 else "two_plus"] += 1
            for w in winners:
                stats["wins_per_gateway"][w[1]] += 1
            for x in res:
                stats["classes"][x[3]] = stats["classes"].get(x[3], 0) + 1
            row = {"repeat": rep, "phase": phase, "mode": mode, "round": r, "key": key, "winners": n,
                   "winner_writers": [{"writer": w[0], "gateway": w[1]} for w in winners],
                   "round_ms": round_ms, "writers": [x[:5] for x in res]}
            if n != 1:
                row["errors"] = {str(x[0]): x[5] for x in res if x[3] not in ("ok", "real_412")}
                seen = {}
                for name, gw in probes:
                    st, hdr, _, err = gw.call("HEAD", key)
                    seen[name] = {"status": st, "etag": hdr.get("etag"), "error": err}
                row["etag_now_by_gateway"] = seen
            run.row("rounds.jsonl", row)
            if a.progress and (r + 1) % a.progress == 0:
                print("  rep %d %s %s: %d/%d rounds, 0 winners %d, 2+ winners %d (%.0f s)" % (
                    rep, phase, mode, r + 1, a.rounds, stats["zero"], stats["two_plus"], time.time() - t_mode), flush=True)
        total_wins = sum(stats["wins_per_gateway"].values())
        stats["win_share_per_gateway"] = {k: (round(v / total_wins, 4) if total_wins else None)
                                          for k, v in stats["wins_per_gateway"].items()}
        rm = stats.pop("round_ms")
        stats["round_ms_mean"] = round(sum(rm) / len(rm), 1) if rm else None
        stats["round_ms_p99"] = L.pct(rm, 99)
        stats["wall_s"] = round(time.time() - t_mode, 1)
        out[mode] = stats
        run.event("mode_done", repeat=rep, phase=phase, mode=mode, zero=stats["zero"], one=stats["one"],
                  two_plus=stats["two_plus"], setup_failed=stats["setup_failed"], wall_s=stats["wall_s"])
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
    run.event("plan", layout=a.layout, writers=a.writers, rounds=a.rounds, modes=a.modes, phases=phases,
              repeats=a.repeats, stop_pc=stop_pc.name, writer_gateways={str(i): g for i, g, _ in plan})
    L.confirm_start(a, "N1: %d writers (%s layout), %d rounds per mode %s, phases %s, %d repeat(s); "
                       "one-down stops %s's SeaweedFS (SIGKILL)." % (a.writers, a.layout, a.rounds, a.modes,
                                                                     phases, a.repeats, stop_pc.name))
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
          "Layout **%s**, %d writers (writer i -> gateway of cloud PC i mod 3), %d rounds per mode, %d repeat(s). "
          "One-down phase: %s's SeaweedFS SIGKILLed." % (a.layout, a.writers, a.rounds, len(per_repeat), stop_pc.name), ""]
    for phase in phases:
        for mode in a.modes:
            reps = [r[phase][mode] for r in per_repeat]
            total_rounds = sum(x["rounds"] for x in reps)
            total_double = sum(x["two_plus"] for x in reps)
            a_ = {
                "rounds_total": total_rounds,
                "zero_winners": L.describe([x["zero"] for x in reps]),
                "one_winner": L.describe([x["one"] for x in reps]),
                "two_plus_winners": L.describe([x["two_plus"] for x in reps]),
                "setup_failed": L.describe([x["setup_failed"] for x in reps]),
                "win_share_per_gateway": {g: L.describe([x["win_share_per_gateway"][g] for x in reps])
                                          for g in reps[0]["win_share_per_gateway"]},
                "round_ms_mean": L.describe([x["round_ms_mean"] for x in reps]),
                # Rule of three: with 0 events in N trials the 95% upper bound on the rate is 3/N.
                "two_plus_rate_upper95_if_zero": (round(3.0 / total_rounds, 6) if total_rounds and not total_double else None),
                "per_repeat": reps,
            }
            agg["%s/%s" % (phase, mode)] = a_
            md += ["## %s, %s" % (phase, mode), "",
                   "| repeat | rounds | 0 winners | 1 winner | 2+ winners | setup failed | win share per gateway | mean round ms |",
                   "|---|---|---|---|---|---|---|---|"]
            for i, x in enumerate(reps, 1):
                md.append("| %d | %d | %d | %d | %d | %d | %s | %s |" % (
                    i, x["rounds"], x["zero"], x["one"], x["two_plus"], x["setup_failed"],
                    ", ".join("%s %s" % (g, v) for g, v in x["win_share_per_gateway"].items()), x["round_ms_mean"]))
            md += ["", "- 2+ winners: %s" % L.fmt_desc(a_["two_plus_winners"]),
                   "- 0 winners: %s" % L.fmt_desc(a_["zero_winners"])]
            for g, d in a_["win_share_per_gateway"].items():
                md.append("- win share %s: %s" % (g, L.fmt_desc(d)))
            if a_["two_plus_rate_upper95_if_zero"] is not None:
                md.append("- 0 double winners in %d rounds: rate < %.4f%% at 95%% (rule of three)" % (
                    total_rounds, 100 * a_["two_plus_rate_upper95_if_zero"]))
            md.append("")
    summary = {"test": "n1", "run_id": run.run_id, "layout": a.layout, "writers": a.writers, "rounds": a.rounds,
               "modes": a.modes, "phases": phases, "repeats": len(per_repeat), "stop_pc": stop_pc.name, "results": agg}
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
    ap.add_argument("--rounds", type=int, default=1000, help="rounds per mode per phase (default 1000)")
    ap.add_argument("--writers", type=int, default=24, help="writers per round (default 24)")
    ap.add_argument("--modes", default="create,cas", help="create, cas or both (default create,cas)")
    ap.add_argument("--phase", choices=["all-up", "one-down", "both"], default="both")
    ap.add_argument("--stop-pc", help="override [n1] stop_pc")
    ap.add_argument("--settle-s", type=float, default=10.0,
                    help="wait after a SeaweedFS kill or start before racing again (default 10)")
    ap.add_argument("--timeout", type=float, default=10.0, help="per-PUT timeout, seconds (default 10)")
    ap.add_argument("--progress", type=int, default=100, help="print a line every N rounds (0 = off)")
    ap.add_argument("--no-reset", action="store_true", help="do not reset the test bucket between repeats")
    a = ap.parse_args()
    a.modes = [m.strip() for m in a.modes.split(",") if m.strip()]
    if any(m not in ("create", "cas") for m in a.modes):
        raise SystemExit("--modes: create and/or cas")
    coordinator(a)


if __name__ == "__main__":
    main()
