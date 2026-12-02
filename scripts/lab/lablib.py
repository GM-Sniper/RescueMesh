"""Shared code for the six-PC lab test scripts (docs/lab-runbook.md). Python 3.8+, standard library only.

Parts:
  config      config/lab.toml (template: config/lab.example.toml)
  Run         results/<run_id>/: meta, events, raw rows (JSON lines), summary.json and summary.md
  stats       raw values, mean, sample SD, min-max over the repeats
  HTTP        a keep-alive S3 gateway connection (copied from spike/seaweedfs/lab-topology/race_test.py)
              and a per-thread keep-alive http_call (copied from fix2_repro.py)
  PC control  kill / start SeaweedFS, reset a test bucket, prompts; all through pcctl.sh (SSH or manual)
  DirTool     the Rust directory tool (scripts/lab/dirtool) driven over its stdin/stdout

Clocks: every time here is the clock of the PC that runs the script. Nothing compares clocks of
different PCs.
"""

import argparse
import hashlib
import http.client
import json
import math
import os
import re
import shlex
import shutil
import socket
import statistics
import subprocess
import sys
import threading
import time
import urllib.parse
import uuid

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(HERE))
PCCTL = os.path.join(HERE, "pcctl.sh")
DEFAULT_CONFIG = os.path.join(REPO, "config", "lab.toml")


# ---------------------------------------------------------------- config

def _toml_value(s):
    s = s.strip()
    if s.startswith('"'):
        return json.loads(s)
    if s.startswith("'"):
        return s[1:-1]
    if s.startswith("["):
        inner = s[1:-1].strip()
        if not inner:
            return []
        parts, depth, cur, q = [], 0, "", None
        for ch in inner:
            if q:
                cur += ch
                if ch == q:
                    q = None
                continue
            if ch in "\"'":
                q = ch
            elif ch == "[":
                depth += 1
            elif ch == "]":
                depth -= 1
            if ch == "," and depth == 0:
                parts.append(cur)
                cur = ""
            else:
                cur += ch
        if cur.strip():
            parts.append(cur)
        return [_toml_value(p) for p in parts]
    if s in ("true", "false"):
        return s == "true"
    try:
        return int(s.replace("_", ""))
    except ValueError:
        return float(s.replace("_", ""))


def _strip_comment(line):
    q = None
    for i, ch in enumerate(line):
        if q:
            if ch == q:
                q = None
        elif ch in "\"'":
            q = ch
        elif ch == "#":
            return line[:i]
    return line


def parse_toml(text):
    """tomllib on Python 3.11+; otherwise a small parser for the subset lab.example.toml uses
    (tables, arrays of tables, one-line strings, numbers, booleans, one-line arrays)."""
    try:
        import tomllib
        return tomllib.loads(text)
    except ImportError:
        pass
    root, cur = {}, None
    cur = root
    for raw in text.splitlines():
        line = _strip_comment(raw).strip()
        if not line:
            continue
        m = re.fullmatch(r"\[\[\s*([\w.-]+)\s*\]\]", line)
        if m:
            cur = {}
            root.setdefault(m.group(1), []).append(cur)
            continue
        m = re.fullmatch(r"\[\s*([\w.-]+)\s*\]", line)
        if m:
            cur = root.setdefault(m.group(1), {})
            continue
        k, _, v = line.partition("=")
        cur[k.strip()] = _toml_value(v)
    return root


class PC:
    def __init__(self, d):
        self.raw = d
        self.name = d["name"]
        self.role = d["role"]
        self.host = d["host"]
        self.mode = d.get("mode", "manual")
        self.user = d.get("user", "")
        self.key = os.path.expanduser(d.get("key", ""))
        self.repo = d.get("repo", "~/RescueMesh")
        self.seaweed_dir = d.get("seaweed_dir", "~/rescuemesh-seaweed")
        self.weed_bin = d.get("weed_bin", "./weed")
        self.gateway = d.get("gateway", "").rstrip("/")
        self.master = d.get("master", "").rstrip("/")
        self.node_grpc = d.get("node_grpc", "")
        self.node_id = d.get("node_id")
        self.node_kill = d.get("node_kill", "")
        self.node_start = d.get("node_start", "")
        if self.role not in ("cloud", "client"):
            raise SystemExit("config: pc %s: role must be cloud or client" % self.name)
        if self.mode not in ("ssh", "manual"):
            raise SystemExit("config: pc %s: mode must be ssh or manual" % self.name)

    def __repr__(self):
        return self.name


class Lab:
    def __init__(self, path):
        self.path = path
        if not os.path.exists(path):
            raise SystemExit("config not found: %s (copy config/lab.example.toml to config/lab.toml and fill it in)" % path)
        text = open(path, encoding="utf-8").read()
        if "REPLACE-ME" in text:
            raise SystemExit("%s still has REPLACE-ME: fill in every PC first" % path)
        self.text = text
        self.data = parse_toml(text)
        self.pcs = [PC(d) for d in self.data.get("pc", [])]
        self.cloud = [p for p in self.pcs if p.role == "cloud"]
        self.clients = [p for p in self.pcs if p.role == "client"]
        if len(self.cloud) != 3:
            raise SystemExit("config: expected 3 cloud PCs, found %d" % len(self.cloud))
        for p in self.cloud:
            for f in ("gateway", "master"):
                if not getattr(p, f):
                    raise SystemExit("config: cloud pc %s has no %s" % (p.name, f))
        self.buckets = self.data.get("buckets", {})
        self.app_bucket = self.buckets.get("app", "rescuemesh")
        self.tools = self.data.get("tools", {})

    def section(self, name):
        return self.data.get(name, {})

    def pc(self, name):
        for p in self.pcs:
            if p.name == name:
                return p
        raise SystemExit("config: no pc named %r (have %s)" % (name, ", ".join(p.name for p in self.pcs)))

    def bucket(self, test):
        b = self.buckets.get(test)
        if not b:
            raise SystemExit("config: [buckets] has no %s" % test)
        check_test_bucket(self, b)
        return b

    def cloud_by_host(self, host):
        for p in self.cloud:
            if p.host == host:
                return p
        return None


# ---------------------------------------------------------------- run directory

class Run:
    """results/<test>-<YYYYMMDD-HHMMSS>[-<tag>]/. Never overwrites or deletes anything."""

    def __init__(self, test, args, lab):
        stamp = time.strftime("%Y%m%d-%H%M%S")
        self.run_id = "%s-%s%s" % (test, stamp, ("-" + args.tag) if getattr(args, "tag", None) else "")
        root = getattr(args, "results_dir", None) or os.path.join(REPO, "results")
        self.dir = os.path.join(root, self.run_id)
        os.makedirs(root, exist_ok=True)
        os.makedirs(self.dir)  # fails if it exists: never write into an earlier run
        self.lock = threading.Lock()
        self.files = {}
        shutil.copyfile(lab.path, os.path.join(self.dir, "lab.toml"))
        self.save_json("meta.json", {
            "test": test, "run_id": self.run_id, "argv": sys.argv,
            "args": {k: v for k, v in vars(args).items()},
            "started": time.strftime("%Y-%m-%dT%H:%M:%S%z"), "started_unix": time.time(),
            "runner_host": socket.gethostname(), "python": sys.version.split()[0],
            "git_commit": _git("rev-parse", "HEAD"), "git_branch": _git("rev-parse", "--abbrev-ref", "HEAD"),
            "git_dirty": bool(_git("status", "--porcelain", "--untracked-files=no")),
        })
        print("run %s -> %s" % (self.run_id, self.dir), flush=True)

    def path(self, name):
        return os.path.join(self.dir, name)

    def row(self, name, obj):
        """Append one JSON line to raw file <name> (flushed at once, so a crash keeps the rows)."""
        with self.lock:
            f = self.files.get(name)
            if f is None:
                f = self.files[name] = open(self.path(name), "a", encoding="utf-8")
            f.write(json.dumps(obj, separators=(",", ":")) + "\n")
            f.flush()

    def event(self, kind, **kw):
        ev = dict(t=round(time.time(), 3), kind=kind, **kw)
        self.row("events.jsonl", ev)
        print("[%s] %s %s" % (time.strftime("%H:%M:%S"), kind,
                              " ".join("%s=%s" % (k, v) for k, v in kw.items() if k != "output")), flush=True)
        return ev

    def save_json(self, name, obj):
        p = self.path(name)
        if os.path.exists(p):
            raise SystemExit("refusing to overwrite %s" % p)
        with open(p, "w", encoding="utf-8") as f:
            json.dump(obj, f, indent=1)
        return p

    def finish(self, summary, md):
        self.save_json("summary.json", summary)
        with open(self.path("summary.md"), "w", encoding="utf-8") as f:
            f.write(md)
        for f in self.files.values():
            f.close()
        print(md)
        print("results: %s" % self.dir, flush=True)


def _git(*args):
    try:
        return subprocess.run(["git", "-C", REPO] + list(args), capture_output=True, text=True,
                              timeout=10).stdout.strip()
    except Exception:  # noqa: BLE001 - git missing is fine
        return ""


def common_args(ap, repeats=3):
    ap.add_argument("--config", default=DEFAULT_CONFIG, help="lab config (default config/lab.toml)")
    ap.add_argument("--repeats", type=int, default=repeats, help="how many times to repeat the test (default %d)" % repeats)
    ap.add_argument("--tag", help="appended to the run_id: <test>-<YYYYMMDD-HHMMSS>-<tag>")
    ap.add_argument("--yes", action="store_true", help="skip the 'start?' confirmation")
    ap.add_argument("--results-dir", help="where run folders go (default results/ in the repo)")


def confirm_start(args, text):
    print(text, flush=True)
    if not args.yes:
        prompt("Start the test?")


# ---------------------------------------------------------------- stats

def describe(values):
    """Raw values plus mean, sample SD (n-1; null for one value), min and max. None values are kept
    in `values` and left out of the numbers."""
    xs = [v for v in values if v is not None and not (isinstance(v, float) and math.isnan(v))]
    out = {"values": values, "n": len(xs)}
    if xs:
        out.update(mean=round(statistics.mean(xs), 6), sd=round(statistics.stdev(xs), 6) if len(xs) > 1 else None,
                   min=min(xs), max=max(xs))
    else:
        out.update(mean=None, sd=None, min=None, max=None)
    return out


def pct(values, p):
    if not values:
        return None
    s = sorted(values)
    return s[max(0, min(len(s) - 1, int(round(p / 100.0 * (len(s) - 1)))))]


def fmt_desc(d, unit="", digits=3):
    if not d or d.get("mean") is None:
        return "n/a"
    f = lambda x: ("%." + str(digits) + "g") % x if isinstance(x, float) else str(x)
    sd = "n/a" if d["sd"] is None else f(d["sd"])
    return "mean %s%s, SD %s, min-max %s-%s (n=%d; values %s)" % (
        f(d["mean"]), unit, sd, f(d["min"]), f(d["max"]), d["n"], d["values"])


# ---------------------------------------------------------------- HTTP

class Gateway:
    """One keep-alive HTTP connection to one S3 gateway (from race_test.py). Not thread-safe:
    one per thread."""

    def __init__(self, url, timeout):
        u = urllib.parse.urlparse(url)
        self.host, self.port, self.timeout, self.url = u.hostname, u.port or 80, timeout, url
        self.conn = None

    def ensure_connected(self):
        if self.conn is not None:
            return 0.0
        t = time.perf_counter()
        self.conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        self.conn.connect()
        self.conn.sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        return time.perf_counter() - t

    def request(self, method, path, body=None, headers=None):
        """(status, headers, body, error); status -1 on a transport error or timeout."""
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
        try:
            self.ensure_connected()
        except OSError as e:
            self.close()
            return -1, {}, b"", ("timeout: %r" % e) if isinstance(e, socket.timeout) else "connect: %r" % e
        return self.request(method, path, body, headers)

    def close(self):
        if self.conn is not None:
            self.conn.close()
        self.conn = None


def classify(status, error):
    """ok / real_412 / timeout / 5xx / client_error (as race_test.py)."""
    if 200 <= status < 300:
        return "ok"
    if status == 412:
        return "real_412"
    if status == -1 and error and error.startswith("timeout"):
        return "timeout"
    if status >= 500:
        return "5xx"
    return "client_error"


_local = threading.local()


def http_call(url, method="GET", body=None, headers=None, timeout=5.0):
    """One call on a per-thread keep-alive connection per host (from fix2_repro.py).
    Returns (status, body, headers, error); status -1 on a transport error or timeout."""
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
            conn.timeout = timeout
            if conn.sock is not None:
                conn.sock.settimeout(timeout)
            conn.request(method, path or "/", body=body, headers=headers or {})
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


def md5(b):
    return hashlib.md5(b).hexdigest()


def gateway_up(url, timeout=2.0):
    st, _, _, _ = http_call(url + "/", timeout=timeout)
    return st == 200


def wait_gateways(urls, up=True, max_s=180.0, every=1.0):
    """Wait until every gateway answers (up=True) or none does (up=False). Returns seconds waited,
    or None on giving up."""
    t0 = time.time()
    while time.time() - t0 < max_s:
        states = [gateway_up(u) for u in urls]
        if all(states) if up else not any(states):
            return round(time.time() - t0, 2)
        time.sleep(every)
    return None


def ensure_bucket(gateway, bucket, timeout=10.0):
    st, data, _, err = http_call("%s/%s" % (gateway, bucket), "PUT", timeout=timeout)
    if st not in (200, 409):
        raise SystemExit("create bucket %s via %s: HTTP %s %s %s" % (bucket, gateway, st, data[:200], err))
    time.sleep(2)  # let the bucket reach the other filers (as the spike harnesses do)


def raft_leader(lab):
    """(leader PC or None, the raw answer): the master Raft leader from /cluster/status of the first
    master that answers."""
    for p in lab.cloud:
        st, data, _, err = http_call(p.master + "/cluster/status", timeout=3.0)
        if st == 200:
            try:
                j = json.loads(data)
            except ValueError:
                continue
            leader = j.get("Leader", "")
            host = leader.rsplit(":", 1)[0]
            return lab.cloud_by_host(host), {"asked": p.name, "answer": j}
    return None, {"error": "no master answered"}


# ---------------------------------------------------------------- PC control (pcctl.sh)

def _env(pc):
    e = dict(os.environ)
    e.update(PC_NAME=pc.name, PC_HOST=pc.host, PC_MODE=pc.mode, PC_USER=pc.user, PC_KEY=pc.key,
             PC_REPO=pc.repo)
    return e


def _bash():
    return shutil.which("bash") or "bash"


def prompt(message):
    """Prints a message and waits for Enter. Returns (time before, time Enter was pressed)."""
    t0 = time.time()
    subprocess.run([_bash(), PCCTL, "prompt", message], check=False)
    return t0, time.time()


def run_on(pc, desc, command, run=None):
    """Runs a shell command in the repo on <pc>: over SSH, or a manual prompt. Returns a dict
    with the times before and after, the exit code (None for manual) and the output (ssh)."""
    t0 = time.time()
    if pc.mode == "ssh":
        r = subprocess.run([_bash(), PCCTL, "run", desc, command], env=_env(pc), capture_output=True, text=True)
        out = {"pc": pc.name, "desc": desc, "command": command, "mode": "ssh", "t0": round(t0, 3),
               "t1": round(time.time(), 3), "rc": r.returncode, "output": (r.stdout + r.stderr)[-4000:]}
    else:
        subprocess.run([_bash(), PCCTL, "run", desc, command], env=_env(pc), check=False)
        out = {"pc": pc.name, "desc": desc, "command": command, "mode": "manual", "t0": round(t0, 3),
               "t1": round(time.time(), 3), "rc": None}
    if run:
        run.event("pc_command", **out)
    return out


def run_on_many(pcs, desc, command_of, run=None):
    """The same step on several PCs at once: the ssh ones in parallel, the manual ones in ONE prompt
    (so e.g. all 3 SeaweedFS starts happen together). Returns {pc name: result}."""
    results = {}
    ssh = [p for p in pcs if p.mode == "ssh"]
    manual = [p for p in pcs if p.mode != "ssh"]

    def one(p):
        results[p.name] = run_on(p, desc, command_of(p), run)

    threads = [threading.Thread(target=one, args=(p,)) for p in ssh]
    for t in threads:
        t.start()
    if manual:
        t0 = time.time()
        lines = ["MANUAL STEP: %s. Run on each PC (in its repo), as close together as you can:" % desc]
        for p in manual:
            lines.append("    %s (%s), in %s:  %s" % (p.name, p.host, p.repo, command_of(p)))
        lines.append("Press Enter when they have all run.")
        prompt("\n>>> ".join(lines))
        for p in manual:
            out = {"pc": p.name, "desc": desc, "command": command_of(p), "mode": "manual",
                   "t0": round(t0, 3), "t1": round(time.time(), 3), "rc": None}
            results[p.name] = out
            if run:
                run.event("pc_command", **out)
    for t in threads:
        t.join()
    return results


def _remote_path(p):
    return "$HOME/" + p[2:] if p.startswith("~/") else p


def kill_weed_cmd(pc):
    # SIGKILL of every SeaweedFS supervisor and weed server on that PC in one command (a power-cut
    # style stop; never lab-seaweedfs.sh stop). The [r]/[w] keep pkill from matching this shell.
    return ("pkill -KILL -f '[r]escuemesh-weed-supervisor|[w]eed (master|volume|filer|s3) '; "
            "echo \"pkill exit $? (0 = killed, 1 = nothing was running)\"")


def start_weed_cmd(pc, lab):
    ips = ",".join(p.host for p in lab.cloud)
    return "SEAWEED_DIR=%s WEED_BIN=%s ./scripts/lab-seaweedfs.sh start %s %s" % (
        _remote_path(pc.seaweed_dir), pc.weed_bin, pc.host, ips)


def kill_weed(pcs, run, why):
    return run_on_many(pcs, "SIGKILL SeaweedFS (%s)" % why, kill_weed_cmd, run)


def start_weed(pcs, lab, run, why):
    return run_on_many(pcs, "start SeaweedFS (%s)" % why, lambda p: start_weed_cmd(p, lab), run)


def check_test_bucket(lab, bucket):
    if bucket == lab.app_bucket or not bucket.startswith("lab-"):
        raise SystemExit("refusing to touch bucket %r: only test buckets starting with 'lab-' (never the "
                         "app bucket %r)" % (bucket, lab.app_bucket))


def reset_bucket(lab, bucket, run):
    """Deletes a TEST bucket with weed shell on the first cloud PC, then creates it again.
    (weed shell s3.bucket.delete, not curl DELETE: 4.56 answers 409 for a non-empty bucket.)"""
    check_test_bucket(lab, bucket)
    pc = lab.cloud[0]
    cmd = ('echo "s3.bucket.delete -name %s" | %s shell -master=127.0.0.1:9333 -filer=127.0.0.1:8888'
           % (bucket, pc.weed_bin))
    r = run_on(pc, "reset test bucket %s" % bucket, cmd, run)
    time.sleep(3)
    ensure_bucket(lab.cloud[0].gateway, bucket)
    warm_up_bucket(lab, bucket, run)
    return r


def warm_up_bucket(lab, bucket, run=None, max_s=120.0, every=1.0):
    """After a bucket reset: waits until a test write AND a read of it succeed through EVERY cloud
    PC's gateway, so the test's first writes are not refused. (Seen on 4.56: for a few seconds after
    the bucket is created through PC1, PC2's and PC3's gateways answer 403 until the new bucket
    reaches their filers.) Each gateway writes and reads its own key under _warmup/; no test reads
    or lists that prefix. Exits with a clear error if a gateway never manages it within max_s."""
    t0 = time.time()
    waited = {}
    for p in lab.cloud:
        key = "/%s/_warmup/%s-%s" % (bucket, p.name, uuid.uuid4().hex[:8])
        body = ("warm-up %s %s" % (p.name, key)).encode()
        last = None
        while True:
            st, _, _, err = http_call(p.gateway + key, "PUT", body=body,
                                      headers={"Content-Type": "application/octet-stream"}, timeout=5.0)
            if 200 <= st < 300:
                st2, data, _, err2 = http_call(p.gateway + key, "GET", timeout=5.0)
                if st2 == 200 and data == body:
                    break
                last = "read: HTTP %s %s" % (st2, err2 or data[:80])
            else:
                last = "write: HTTP %s %s" % (st, err or "")
            if time.time() - t0 > max_s:
                if run:
                    run.event("bucket_warm_up_failed", bucket=bucket, pc=p.name, last=last, waited_s=round(time.time() - t0, 1))
                raise SystemExit("warm-up of bucket %s: %s's gateway (%s) still refuses a test write+read %.0f s "
                                 "after the reset (last: %s). Check that PC's SeaweedFS (filer and S3 gateway) "
                                 "and run the test again." % (bucket, p.name, p.gateway, max_s, last))
            time.sleep(every)
        waited[p.name] = round(time.time() - t0, 2)
    if run:
        run.event("bucket_warm", bucket=bucket, ready_after_s=waited)
    return waited


# ---------------------------------------------------------------- DirTool (Rust, scripts/lab/dirtool)

class DirTool:
    """The directory tool, one process: JSON requests on its stdin, JSON answers on its stdout,
    matched by "id" (several calls can be open at once). Its stderr goes to <run>/dirtool.stderr."""

    def __init__(self, lab, run, call_timeout_ms=1000):
        exe = lab.tools.get("dirtool", "scripts/lab/dirtool/target/release/dirtool")
        if not os.path.isabs(exe):
            exe = os.path.join(REPO, exe)
        if not os.path.exists(exe) and os.path.exists(exe + ".exe"):
            exe += ".exe"
        if not os.path.exists(exe):
            raise SystemExit("dirtool not found at %s. Build it: cargo build --release --manifest-path "
                             "scripts/lab/dirtool/Cargo.toml (needs p4/directory merged in)" % exe)
        nodes = ",".join("%s=%s" % (p.node_id, p.node_grpc) for p in lab.cloud)
        self.err = open(run.path("dirtool.stderr"), "a")
        self.proc = subprocess.Popen([exe, "--nodes", nodes, "--call-timeout-ms", str(call_timeout_ms)],
                                     stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=self.err,
                                     text=True, bufsize=1)
        self.lock = threading.Lock()
        self.next_id = 0
        self.waiting = {}
        self.reader = threading.Thread(target=self._read, daemon=True)
        self.reader.start()
        self.hello = self.call("hello")
        run.event("dirtool", hello=self.hello)

    def _read(self):
        for line in self.proc.stdout:
            try:
                msg = json.loads(line)
            except ValueError:
                continue
            with self.lock:
                slot = self.waiting.get(msg.get("id"))
            if slot:
                slot["answer"] = msg
                slot["event"].set()
        with self.lock:  # the tool exited: wake every caller
            for slot in self.waiting.values():
                slot["answer"] = {"ok": False, "error": "dirtool exited"}
                slot["event"].set()

    def call(self, op, timeout=600, **kw):
        with self.lock:
            self.next_id += 1
            rid = self.next_id
            slot = self.waiting[rid] = {"event": threading.Event(), "answer": None}
        self.proc.stdin.write(json.dumps(dict(kw, id=rid, op=op)) + "\n")
        self.proc.stdin.flush()
        if not slot["event"].wait(timeout):
            ans = {"ok": False, "error": "no answer from dirtool in %s s" % timeout}
        else:
            ans = slot["answer"]
        with self.lock:
            self.waiting.pop(rid, None)
        return ans

    def close(self):
        try:
            self.call("quit", timeout=10)
        except (OSError, ValueError):
            pass
        try:
            self.proc.wait(timeout=10)
        except subprocess.TimeoutExpired:
            self.proc.kill()
        self.err.close()
