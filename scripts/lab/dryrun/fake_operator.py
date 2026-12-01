#!/usr/bin/env python3
"""Dry run (docs/lab-runbook.md, "Dry run without the lab"): plays the lab operator.

Runs one lab script with its input and output piped, and answers every prompt by doing the step on
this machine, against fake_s3.py and (for Storage stopped and Rebuild) 3 local nodes:
  SIGKILL SeaweedFS on PC N    -> fake_s3 /down?pc=N         start SeaweedFS on PC N -> /up?pc=N
  POWER OFF PC N               -> fake_s3 /hang?pc=N         POWER ON                 -> Enter
  reset test bucket B          -> fake_s3 /reset?bucket=B    start the agents (N1, max clients) -> 3 local agents
  kill / start node N          -> kill / start the local node process N
Use it with scripts/lab/dryrun/lab.dryrun.toml (all PCs in manual mode, so every step is a prompt).

  python3 scripts/lab/dryrun/fake_operator.py [--start-nodes] -- scripts/lab/n2_stale.py \\
      --config scripts/lab/dryrun/lab.dryrun.toml --results-dir /tmp/dryrun --yes

--start-nodes starts 3 nodes first (target/release/node, config/nodes.toml: 127.0.0.1:50051-50053)
and kills them at the end. Logs: --log-dir (default: <temp>/rescuemesh-dryrun).
"""
import argparse
import http.client
import os
import re
import subprocess
import sys
import tempfile
import time

HERE = os.path.dirname(os.path.abspath(__file__))
REPO = os.path.dirname(os.path.dirname(os.path.dirname(HERE)))
HOSTS = {"PC1": 1, "PC2": 2, "PC3": 3, "A": 4, "B": 5, "C": 6}  # as in lab.dryrun.toml
nodes = {}


def ctl(path):
    c = http.client.HTTPConnection("127.0.0.1", 19900, timeout=5)  # no proxy, unlike urllib
    c.request("GET", path)
    c.getresponse().read()
    c.close()


def start_node(n, a):
    log = open(os.path.join(a.log_dir, "node%d.log" % n), "a")
    nodes[n] = subprocess.Popen([a.node_bin, "--id", str(n), "--config", a.node_config], cwd=REPO,
                                stdout=log, stderr=subprocess.STDOUT)


def act(pc, cmd, a):
    print("   [fake operator] %s: %s" % (pc, cmd), flush=True)
    n = HOSTS.get(pc)
    if "[r]escuemesh-weed-supervisor" in cmd:
        ctl("/down?pc=%d" % n)
    elif "lab-seaweedfs.sh start" in cmd:
        time.sleep(1)
        ctl("/up?pc=%d" % n)
    elif "s3.bucket.delete" in cmd:
        ctl("/reset?bucket=" + re.search(r"-name (\S+)", cmd).group(1).strip('"'))
    elif re.search(r"scripts/lab/\w+\.py agent", cmd):
        script = re.search(r"scripts/lab/(\w+\.py) agent", cmd).group(1)
        port = re.search(r"--port (\d+)", cmd).group(1)
        log = open(os.path.join(a.log_dir, "agent-%s-%s.log" % (script[:-3], pc)), "a")
        subprocess.Popen([sys.executable, os.path.join(REPO, "scripts", "lab", script), "agent",
                          "--port", port, "--bind", "127.0.0.%d" % n], stdout=log, stderr=subprocess.STDOUT)
    elif "[t]arget/release/node" in cmd:
        k = int(re.search(r"--id (\d+)", cmd).group(1))
        nodes[k].kill()
        nodes[k].wait()
    elif "release/node --id" in cmd:
        start_node(int(re.search(r"--id (\d+)", cmd).group(1)), a)
    else:
        print("   [fake operator] unknown command, only pressing Enter", flush=True)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--start-nodes", action="store_true")
    ap.add_argument("--node-bin", default=os.path.join(REPO, "target", "release",
                                                       "node.exe" if os.name == "nt" else "node"))
    ap.add_argument("--node-config", default="config/nodes.toml")
    ap.add_argument("--log-dir", default=os.path.join(tempfile.gettempdir(), "rescuemesh-dryrun"))
    ap.add_argument("script", nargs=argparse.REMAINDER, help="-- <script.py> [its arguments]")
    a = ap.parse_args()
    script = a.script[1:] if a.script[:1] == ["--"] else a.script
    if not script:
        ap.error("give the script to run after --")
    os.makedirs(a.log_dir, exist_ok=True)
    if a.start_nodes:
        for n in (1, 2, 3):
            start_node(n, a)
        time.sleep(4)
    p = subprocess.Popen([sys.executable, "-u"] + script, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT, cwd=REPO)
    buf, block, cur_pc, agent_pcs = "", [], None, []
    try:
        while True:
            ch = p.stdout.read(1)
            if not ch:
                break
            c = ch.decode(errors="replace")
            sys.stdout.write(c)
            if c == "\r":
                continue
            if c != "\n":
                buf += c
                if not buf.endswith("Press Enter here when it has run: ") and not buf.endswith("Press Enter: "):
                    continue
            line, buf = buf, ""
            sys.stdout.flush()
            m = re.search(r"start the (?:N1 writer|max-clients) agent on (.+?)\. On each", line)
            if m:
                agent_pcs = [x.strip() for x in m.group(1).split(",")]
                continue
            if agent_pcs and re.search(r"scripts/lab/\w+\.py agent", line):
                block += [(pc, line.replace(">>>", "").strip()) for pc in agent_pcs]
                agent_pcs = []
            m = re.search(r"MANUAL STEP on (\S+) ", line)
            if m:
                cur_pc = m.group(1)
            m = re.match(r"^(?:>>> )?\s+(\S+) \((\S+)\), in \S+:  (.*)$", line)
            if m:
                block.append((m.group(1), m.group(3)))
            elif cur_pc and re.match(r"^      \S", line):
                block.append((cur_pc, line.strip()))
            m = re.search(r"POWER OFF (\S+) ", line)
            if m:
                time.sleep(0.5)
                ctl("/hang?pc=%d" % HOSTS[m.group(1)])
            if "Press Enter" in line and line.rstrip().endswith(":"):
                for pc, cmd in block:
                    act(pc, cmd, a)
                block, cur_pc = [], None
                time.sleep(0.3)
                p.stdin.write(b"\n")
                p.stdin.flush()
        p.wait()
    finally:
        for n in nodes.values():
            n.kill()
    print("[fake operator] script exited with %s" % p.returncode, flush=True)
    sys.exit(p.returncode)


if __name__ == "__main__":
    main()
