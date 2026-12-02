#!/usr/bin/env python3
"""Max clients (optional): how many clients does the directory handle?

Needs the memory-first directory in the nodes and scripts/lab/dirtool built (on every client PC for
--layout split).

Fake clients are dirtool's (P1's Presence client, role "lab-test"): Register to all 3 nodes, then a
heartbeat to all 3 every 10 s, as the real client does. Client IDs start at --first-client-id (800000).

Per step (client counts from --steps, default 1000,2000,5000,10000):
  1. Register every client (spread over the load PCs, see --layout).
  2. For --hold-s (60 s) the clients heartbeat, and Queries run open-loop at --query-rate (50/s in
     total), round-robin over the 3 nodes and over the load PCs. A Query answers only the count
     (dirtool "brief"), so the load PCs do little work per Query.
  3. Recorded: Register success rate; Query p50/p95/p99 (a failed Query counts as slower than any
     answer); heartbeat errors (answers that were not OK: UNKNOWN, IGNORED, silent or failed, over
     all heartbeats sent during the step); each node's entry count at the end; SeaweedFS requests/s
     if [[pc]] metrics URLs are set; each load PC's CPU % over the hold (Linux /proc/stat).
  4. Every client deregisters; --gap-s pause.
A step passes if every Register succeeded, Query p99 <= --p99-limit-ms (1000) and heartbeat errors
<= --hb-error-limit (1%). The run stops at the first failing step; the last passing step is the max.

Layouts (as in N1):
  --layout split   the clients are spread evenly over the 3 client PCs: an agent per client PC
                   (this script with `agent`) runs its own dirtool and relays it over TCP
  --layout single  one dirtool on this PC holds every client

Raw: steps.jsonl (one row per step), queries.jsonl (every Query), events.jsonl.

  python3 scripts/lab/max_clients.py --layout split
  python3 scripts/lab/max_clients.py agent --port 7702      # on each client PC (ssh mode starts it)

Each fake client keeps its own connections to the 3 nodes (3 sockets), like a real client: raise the
open-file limit (ulimit -n) on the load PCs and on the nodes before large steps (docs/lab-runbook.md).
"""

import argparse
import concurrent.futures as cf
import json
import os
import socket
import subprocess
import sys
import tempfile
import threading
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import lablib as L  # noqa: E402


# ---------------------------------------------------------------- CPU (Linux /proc/stat)

class Cpu:
    """Busy % of this machine between two calls of sample(); None where /proc/stat is missing."""

    def __init__(self):
        self.last = self._read()

    @staticmethod
    def _read():
        try:
            with open("/proc/stat") as f:
                v = [int(x) for x in f.readline().split()[1:]]
            idle = v[3] + (v[4] if len(v) > 4 else 0)
            return sum(v), idle
        except (OSError, ValueError):
            return None

    def sample(self):
        now = self._read()
        if now is None or self.last is None:
            return None
        dt, di = now[0] - self.last[0], now[1] - self.last[1]
        self.last = now
        return round(100.0 * (dt - di) / dt, 1) if dt > 0 else None


# ---------------------------------------------------------------- agent (client PC)

def agent_main(a):
    """Relays one coordinator's dirtool requests to a local dirtool; answers "cpu" itself."""
    srv = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    srv.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    srv.bind((a.bind, a.port))
    srv.listen(1)
    print("max-clients agent listening on port %d" % a.port, flush=True)
    conn, peer = srv.accept()
    print("coordinator connected from %s" % (peer,), flush=True)
    f = conn.makefile("r")
    hello = json.loads(f.readline())
    exe = hello["dirtool"]
    if not os.path.isabs(exe):
        exe = os.path.join(L.REPO, exe)
    if not os.path.exists(exe) and os.path.exists(exe + ".exe"):
        exe += ".exe"
    err = open(os.path.join(tempfile.gettempdir(), "max-clients-dirtool-%d.stderr" % a.port), "a")
    proc = subprocess.Popen([exe, "--nodes", hello["nodes"], "--call-timeout-ms", str(hello["call_timeout_ms"])],
                            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=err, text=True, bufsize=1)
    lock = threading.Lock()
    cpu = Cpu()

    def send(line):
        with lock:
            conn.sendall(line.encode() if line.endswith("\n") else (line + "\n").encode())

    send(json.dumps({"ok": True, "host": socket.gethostname(), "dirtool": exe}))

    def pump():
        for line in proc.stdout:
            send(line)

    threading.Thread(target=pump, daemon=True).start()
    for line in f:
        msg = json.loads(line)
        if msg.get("op") == "cpu":
            send(json.dumps({"id": msg["id"], "ok": True, "cpu_pct": cpu.sample()}))
            continue
        proc.stdin.write(line if line.endswith("\n") else line + "\n")
        proc.stdin.flush()
        if msg.get("op") == "quit":
            break
    try:
        proc.wait(timeout=20)
    except subprocess.TimeoutExpired:
        proc.kill()
    conn.close()
    print("max-clients agent done", flush=True)


# ---------------------------------------------------------------- coordinator side

class RemoteDirTool:
    """The same call() as lablib.DirTool, through an agent on a client PC."""

    def __init__(self, pc, port, hello, connect_s=90):
        self.name = pc.name
        t0 = time.time()
        while True:
            try:
                self.sock = socket.create_connection((pc.host, port), timeout=5)
                break
            except OSError as e:
                if time.time() - t0 > connect_s:
                    raise SystemExit("cannot reach the max-clients agent on %s (%s:%d): %r" % (pc.name, pc.host, port, e))
                time.sleep(1)
        self.sock.settimeout(None)
        self.f = self.sock.makefile("r")
        self.wlock, self.lock = threading.Lock(), threading.Lock()
        self.next_id, self.waiting = 0, {}
        self.sock.sendall((json.dumps(dict(hello, cmd="hello")) + "\n").encode())
        self.hello = json.loads(self.f.readline())
        threading.Thread(target=self._read, daemon=True).start()

    def _read(self):
        for line in self.f:
            try:
                msg = json.loads(line)
            except ValueError:
                continue
            with self.lock:
                slot = self.waiting.get(msg.get("id"))
            if slot:
                slot["answer"] = msg
                slot["event"].set()
        with self.lock:
            for slot in self.waiting.values():
                slot["answer"] = {"ok": False, "error": "agent %s closed the connection" % self.name}
                slot["event"].set()

    def call(self, op, timeout=900, **kw):
        with self.lock:
            self.next_id += 1
            rid = self.next_id
            slot = self.waiting[rid] = {"event": threading.Event(), "answer": None}
        with self.wlock:
            self.sock.sendall((json.dumps(dict(kw, id=rid, op=op)) + "\n").encode())
        ans = slot["answer"] if slot["event"].wait(timeout) else {"ok": False, "error": "no answer in %s s" % timeout}
        with self.lock:
            self.waiting.pop(rid, None)
        return ans

    def close(self):
        try:
            self.call("quit", timeout=20)
            self.sock.close()
        except OSError:
            pass


class LocalLoad:
    """--layout single: one local dirtool, plus this PC's CPU."""

    def __init__(self, lab, run, call_timeout_ms):
        self.name = "local"
        self.dt = L.DirTool(lab, run, call_timeout_ms)
        self.cpu = Cpu()

    def call(self, op, timeout=900, **kw):
        if op == "cpu":
            return {"ok": True, "cpu_pct": self.cpu.sample()}
        return self.dt.call(op, timeout=timeout, **kw)

    def close(self):
        self.dt.close()


def start_agents(lab, a, run):
    if len(lab.clients) != 3:
        raise SystemExit("--layout split needs 3 client PCs in the config, found %d" % len(lab.clients))
    port = int(lab.section("max_clients").get("agent_port", 7702))
    py = lab.tools.get("python", "python3")
    cmd = "ulimit -n 65536 2>/dev/null || ulimit -n $(ulimit -Hn); %s scripts/lab/max_clients.py agent --port %d" % (py, port)
    procs, manual = [], []
    for c in lab.clients:
        if c.mode == "ssh":
            log = open(run.path("agent-%s.log" % c.name), "a")
            procs.append(subprocess.Popen([L._bash(), L.PCCTL, "bg", cmd], env=L._env(c), stdout=log,
                                          stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL))
            run.event("agent_started", pc=c.name, command=cmd, via="ssh")
        else:
            manual.append(c)
    if manual:
        L.prompt("MANUAL STEP: start the max-clients agent on %s. On each, in its repo, run:\n>>>     %s\n"
                 ">>> and press Enter here when each prints 'listening'." % (", ".join(c.name for c in manual), cmd))
        for c in manual:
            run.event("agent_started", pc=c.name, command=cmd, via="manual")
    hello = {"dirtool": lab.tools.get("dirtool", "scripts/lab/dirtool/target/release/dirtool"),
             "nodes": ",".join("%s=%s" % (p.node_id, p.node_grpc) for p in lab.cloud),
             "call_timeout_ms": a.call_timeout_ms}
    loads = []
    for c in lab.clients:
        loads.append(RemoteDirTool(c, port, hello))
        run.event("agent_connected", pc=c.name, hello=loads[-1].hello)
    return loads, procs


def s3_requests_total(lab):
    """Sum of SeaweedFS_s3_request_total over the [[pc]] metrics URLs, or None if none is set."""
    urls = [p.raw.get("metrics") for p in lab.cloud if p.raw.get("metrics")]
    if not urls:
        return None
    total = 0.0
    for u in urls:
        st, data, _, _ = L.http_call(u, timeout=5)
        if st != 200:
            return None
        for line in data.decode(errors="replace").splitlines():
            if line.startswith("SeaweedFS_s3_request_total"):
                try:
                    total += float(line.rsplit(" ", 1)[1])
                except ValueError:
                    pass
    return total


def hb_totals(loads):
    tot = {}
    for ld in loads:
        s = ld.call("hb_stats")
        for n, v in (s.get("per_node") or {}).items():
            t = tot.setdefault(n, {"ok": 0, "unknown": 0, "other": 0})
            for k in t:
                t[k] += v.get(k, 0)
    return tot


def run_step(lab, a, run, loads, step_no, n, pool):
    ids = list(range(a.first_client_id, a.first_client_id + n))
    share = [ids[i::len(loads)] for i in range(len(loads))]
    res = {"step": step_no, "clients": n, "layout": a.layout}
    # 1. Register
    t0 = time.time()
    futs = [pool.submit(ld.call, "register", ids=part) for ld, part in zip(loads, share) if part]
    answers = [f.result() for f in futs]
    failed = sum(x.get("failed") or 0 for x in answers) + sum(1 for x in answers if "failed" not in x)
    res["register_s"] = round(time.time() - t0, 2)
    res["register_failed"] = failed
    res["register_success_rate"] = round((n - failed) / n, 6) if n else None
    errors = [r.get("error") for x in answers for r in x.get("results", []) if not r.get("ok")]
    res["register_errors_sample"] = errors[:5]
    run.event("registered", step=step_no, clients=n, failed=failed, seconds=res["register_s"])
    # 2. Hold: heartbeats + Queries at a fixed rate
    hb0 = hb_totals(loads)
    s3_0, t_s3_0 = s3_requests_total(lab), time.time()
    for ld in loads:
        ld.call("cpu")  # start the CPU interval
    lat, qfail = [], 0
    qlock = threading.Lock()
    nodes = [p.node_id for p in lab.cloud]

    def one_query(k):
        nonlocal qfail
        ld, node = loads[k % len(loads)], nodes[k % len(nodes)]
        ans = ld.call("query", node=node, brief=True, timeout=30)
        row = {"step": step_no, "k": k, "via": ld.name, "node": node, "ok": ans.get("ok"),
               "ms": round(ans.get("ms") or 0, 2), "count": ans.get("count"), "error": ans.get("error")}
        run.row("queries.jsonl", row)
        with qlock:
            if ans.get("ok"):
                lat.append(ans["ms"])
            else:
                qfail += 1

    t_start = time.time()
    qfuts, k = [], 0
    with cf.ThreadPoolExecutor(max_workers=a.query_workers) as qpool:
        while time.time() - t_start < a.hold_s:
            target = t_start + k / a.query_rate
            d = target - time.time()
            if d > 0:
                time.sleep(d)
            qfuts.append(qpool.submit(one_query, k))
            k += 1
        for f in qfuts:
            f.result()
    hold = time.time() - t_start
    res["cpu_pct"] = {ld.name: ld.call("cpu").get("cpu_pct") for ld in loads}
    hb1 = hb_totals(loads)
    s3_1, t_s3_1 = s3_requests_total(lab), time.time()
    # 3. Numbers
    inf = float("inf")
    allq = sorted(lat + [inf] * qfail)
    p = lambda q: (None if not allq else (round(L.pct(allq, q), 2) if L.pct(allq, q) != inf else "failed"))
    res.update(queries=len(allq), queries_failed=qfail, query_rate_achieved=round(len(allq) / hold, 1) if hold else None,
               query_p50_ms=p(50), query_p95_ms=p(95), query_p99_ms=p(99),
               query_max_ms=(round(max(lat), 2) if lat else None))
    hb = {nn: {kk: hb1.get(nn, {}).get(kk, 0) - hb0.get(nn, {}).get(kk, 0) for kk in ("ok", "unknown", "other")}
          for nn in set(hb0) | set(hb1)}
    sent = sum(v["ok"] + v["unknown"] + v["other"] for v in hb.values())
    bad = sum(v["unknown"] + v["other"] for v in hb.values())
    res.update(heartbeats=sent, heartbeat_errors=bad, heartbeat_error_rate=round(bad / sent, 6) if sent else None,
               heartbeats_per_node=hb)
    res["entries_per_node"] = {str(nn): loads[0].call("query", node=nn, brief=True, timeout=30).get("count")
                               for nn in nodes}
    res["s3_requests_per_s"] = (round((s3_1 - s3_0) / (t_s3_1 - t_s3_0), 1)
                                if s3_0 is not None and s3_1 is not None else None)
    # 4. Pass?
    why = []
    if failed:
        why.append("%d Register(s) failed" % failed)
    p99 = res["query_p99_ms"]
    if p99 == "failed" or (p99 is not None and p99 > a.p99_limit_ms):
        why.append("Query p99 %s ms > %g ms" % (p99, a.p99_limit_ms))
    if res["heartbeat_error_rate"] is not None and res["heartbeat_error_rate"] > a.hb_error_limit:
        why.append("heartbeat errors %.2f%% > %.2f%%" % (100 * res["heartbeat_error_rate"], 100 * a.hb_error_limit))
    if not sent:
        why.append("no heartbeat was sent during the hold (is --hold-s shorter than the 10 s interval?)")
    res["passed"], res["failed_because"] = not why, why
    # 5. Deregister
    t0 = time.time()
    futs = [pool.submit(ld.call, "deregister", ids=part) for ld, part in zip(loads, share) if part]
    res["deregister_failed"] = sum(f.result().get("failed") or 0 for f in futs)
    res["deregister_s"] = round(time.time() - t0, 2)
    run.row("steps.jsonl", res)
    run.event("step_done", step=step_no, clients=n, passed=res["passed"], why=why, p99=p99,
              hb_error_rate=res["heartbeat_error_rate"], entries=res["entries_per_node"], cpu=res["cpu_pct"])
    time.sleep(a.gap_s)
    return res


def main():
    if len(sys.argv) > 1 and sys.argv[1] == "agent":
        ap = argparse.ArgumentParser(description="max-clients agent (one per client PC)")
        ap.add_argument("cmd")
        ap.add_argument("--port", type=int, default=7702)
        ap.add_argument("--bind", default="0.0.0.0", help="address to listen on (default all)")
        agent_main(ap.parse_args())
        return
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    L.common_args(ap)
    ap.add_argument("--layout", choices=["split", "single"], required=True)
    ap.add_argument("--steps", default="1000,2000,5000,10000", help="client counts, in order (default 1000,2000,5000,10000)")
    ap.add_argument("--hold-s", type=float, default=60.0, help="heartbeat and Query time per step (default 60)")
    ap.add_argument("--query-rate", type=float, default=50.0, help="Queries per second in total (default 50)")
    ap.add_argument("--query-workers", type=int, default=200, help="most Queries in flight (default 200)")
    ap.add_argument("--first-client-id", type=int, default=800000)
    ap.add_argument("--p99-limit-ms", type=float, default=1000.0)
    ap.add_argument("--hb-error-limit", type=float, default=0.01, help="largest passing heartbeat error share (default 0.01)")
    ap.add_argument("--gap-s", type=float, default=15.0, help="pause after each step's Deregisters (default 15)")
    ap.add_argument("--call-timeout-ms", type=int, default=1000, help="Presence per-node call timeout (default 1000)")
    a = ap.parse_args()
    steps = [int(x) for x in a.steps.split(",") if x.strip()]
    lab = L.Lab(a.config)
    run = L.Run("maxclients", a, lab)
    run.event("plan", layout=a.layout, steps=steps, hold_s=a.hold_s, query_rate=a.query_rate, repeats=a.repeats,
              first_client_id=a.first_client_id)
    L.confirm_start(a, "Max clients (%s layout): steps %s, %.0f s each at %.0f Queries/s; stop at p99 > %.0f ms, a failed "
                       "Register or heartbeat errors > %.1f%%; %d repeat(s)." % (
                           a.layout, steps, a.hold_s, a.query_rate, a.p99_limit_ms, 100 * a.hb_error_limit, a.repeats))
    procs = []
    if a.layout == "split":
        loads, procs = start_agents(lab, a, run)
    else:
        loads = [LocalLoad(lab, run, a.call_timeout_ms)]
    per_repeat = []
    try:
        with cf.ThreadPoolExecutor(max_workers=8) as pool:
            for rep in range(1, a.repeats + 1):
                run.event("repeat_start", repeat=rep)
                rows, best = [], None
                for i, n in enumerate(steps, 1):
                    r = run_step(lab, a, run, loads, i, n, pool)
                    r["repeat"] = rep
                    rows.append(r)
                    if not r["passed"]:
                        break
                    best = n
                per_repeat.append({"repeat": rep, "max_clients": best, "steps": rows,
                                   "stopped_at": None if rows[-1]["passed"] else rows[-1]["clients"]})
                run.event("repeat_done", repeat=rep, max_clients=best)
    finally:
        for ld in loads:
            ld.close()
        for p in procs:
            try:
                p.wait(timeout=20)
            except subprocess.TimeoutExpired:
                p.kill()

    agg = {"max_clients": L.describe([r["max_clients"] for r in per_repeat])}
    md = ["# Max clients: %s" % run.run_id, "",
          "Layout **%s** (load PCs: %s); steps %s; %.0f s per step; %.0f Queries/s over the 3 nodes; "
          "pass = all Registers OK, Query p99 <= %.0f ms, heartbeat errors <= %.1f%%. %d repeat(s)." % (
              a.layout, ", ".join(ld.name for ld in loads), steps, a.hold_s, a.query_rate, a.p99_limit_ms,
              100 * a.hb_error_limit, len(per_repeat)), ""]
    for r in per_repeat:
        if r["max_clients"] is None:
            md.append("**Repeat %d: the first step (%d clients) already failed: the max is below it.**" % (
                r["repeat"], steps[0]))
        md += ["## Repeat %d: max = %s clients%s" % (r["repeat"], r["max_clients"],
                                                     "" if r["stopped_at"] is None else " (stopped at %d)" % r["stopped_at"]),
               "", "| clients | Register OK | Query p50 / p95 / p99 ms | Queries failed | heartbeat errors | entries per node | S3 req/s | load PC CPU % | pass |",
               "|---|---|---|---|---|---|---|---|---|"]
        for s in r["steps"]:
            md.append("| %d | %s | %s / %s / %s | %d | %s / %s | %s | %s | %s | %s |" % (
                s["clients"], s["register_success_rate"], s["query_p50_ms"], s["query_p95_ms"], s["query_p99_ms"],
                s["queries_failed"], s["heartbeat_errors"], s["heartbeats"],
                ", ".join("%s: %s" % kv for kv in s["entries_per_node"].items()), s["s3_requests_per_s"],
                ", ".join("%s: %s" % kv for kv in s["cpu_pct"].items()), "yes" if s["passed"] else "NO: " + "; ".join(s["failed_because"])))
        md.append("")
    md.append("- max clients: %s" % L.fmt_desc(agg["max_clients"]))
    if per_repeat and all(r["stopped_at"] is None for r in per_repeat):
        md.append("- every step passed: the max is at least the last step (%d); add a larger step to go further" % steps[-1])
    run.finish({"test": "maxclients", "run_id": run.run_id, "layout": a.layout, "load_pcs": [ld.name for ld in loads],
                "steps": steps, "repeats": len(per_repeat), "results": agg, "per_repeat": per_repeat},
               "\n".join(md) + "\n")


if __name__ == "__main__":
    main()
