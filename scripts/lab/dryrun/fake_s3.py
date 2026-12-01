#!/usr/bin/env python3
"""Dry run (docs/lab-runbook.md, "Dry run without the lab"): a fake 3-PC SeaweedFS on one machine.

NOT SeaweedFS: it only lets the lab scripts run end to end, so the plumbing (prompts, kills, phases,
raw rows, summaries) can be checked without the lab. Its numbers mean nothing. Python 3.8+, stdlib.

  PC N (N = 1..3): S3 gateway http://127.0.0.N:18333, master http://127.0.0.N:19333 (/cluster/status)
  Control (used by fake_operator.py): http://127.0.0.1:19900
      /down?pc=N   connections to PC N are dropped (as after a SIGKILL of its SeaweedFS)
      /hang?pc=N   requests to PC N get no answer (as after a power cut: clients time out)
      /up?pc=N     PC N answers again
      /reset?bucket=B   delete bucket B with its objects
      /leader?pc=N      PC N is the master Raft leader (default 1)

Gateway: PUT bucket (200, 409 if it exists), PUT object with If-None-Match: * / If-Match (412 on a
failed condition, 404 for If-Match on a missing key), GET / HEAD object, GET / (200).
Options to see the scripts count problems:
  --lag-ms L --lag-prob P   an object is invisible on the OTHER gateways for up to L ms, with probability P (N2)
  --double-prob D           a conditional PUT right after a win also wins, with probability D (N1 double winners)
"""
import argparse
import hashlib
import json
import random
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

A = None
LOCK = threading.Lock()
BUCKETS = {}      # bucket -> {key: (body, etag, written_via_pc, visible_elsewhere_at)}
RECENT_WIN = {}   # key -> time of the last conditional win
LEADER = [1]
DOWN, HANG = set(), set()


class Gateway(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    pc = 0

    def log_message(self, *a):
        pass

    def handle_one_request(self):
        if self.pc in HANG:
            time.sleep(30)
            self.close_connection = True
            return
        if self.pc in DOWN:
            self.close_connection = True
            try:
                self.connection.shutdown(2)
            except OSError:
                pass
            return
        return super().handle_one_request()

    def send(self, code, body=b"", headers=None):
        self.send_response(code)
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if self.command != "HEAD":
            self.wfile.write(body)

    def parts(self):
        b, _, k = urllib.parse.urlparse(self.path).path.lstrip("/").partition("/")
        return b, k

    def do_GET(self):
        if self.path.startswith("/cluster/status"):
            j = {"IsLeader": LEADER[0] == self.pc, "Leader": "127.0.0.%d:19333" % LEADER[0],
                 "Peers": ["127.0.0.%d:19333" % i for i in (1, 2, 3) if i != LEADER[0]]}
            return self.send(200, json.dumps(j).encode(), {"Content-Type": "application/json"})
        b, k = self.parts()
        if not b:
            return self.send(200, b"<ListAllMyBucketsResult/>")
        with LOCK:
            o = BUCKETS.get(b, {}).get(k)
        if o is None or (o[2] != self.pc and time.time() < o[3]):
            return self.send(404, b"NoSuchKey")
        return self.send(200, o[0], {"ETag": o[1]})

    do_HEAD = do_GET

    def do_PUT(self):
        n = int(self.headers.get("Content-Length") or 0)
        body = self.rfile.read(n) if n else b""
        b, k = self.parts()
        with LOCK:
            if not k:
                if b in BUCKETS:
                    return self.send(409, b"BucketAlreadyExists")
                BUCKETS[b] = {}
                return self.send(200)
            if b not in BUCKETS:
                return self.send(404, b"NoSuchBucket")
            store = BUCKETS[b]
            cur = store.get(k)
            inm, im = self.headers.get("If-None-Match"), self.headers.get("If-Match")
            bug = (A.double_prob and k in RECENT_WIN and time.time() - RECENT_WIN[k] < 0.002
                   and random.random() < A.double_prob)
            if inm == "*" and cur is not None and not bug:
                return self.send(412, b"PreconditionFailed")
            if im is not None:
                if cur is None:
                    return self.send(404, b"NoSuchKey")
                if cur[1] != im and not bug:
                    return self.send(412, b"PreconditionFailed")
            etag = '"%s"' % hashlib.md5(body).hexdigest()
            lag = random.random() * A.lag_ms / 1000 if random.random() < A.lag_prob else 0
            store[k] = (body, etag, self.pc, time.time() + lag)
            if inm or im:
                RECENT_WIN[k] = time.time()
        return self.send(200, b"", {"ETag": etag})


def serve(pc, port):
    s = ThreadingHTTPServer(("127.0.0.%d" % pc, port), type("Gateway%d" % pc, (Gateway,), {"pc": pc}))
    s.daemon_threads = True
    threading.Thread(target=s.serve_forever, daemon=True).start()


class Control(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        u = urllib.parse.urlparse(self.path)
        q = dict(urllib.parse.parse_qsl(u.query))
        pc = int(q.get("pc", 0))
        if u.path == "/down":
            DOWN.add(pc)
        elif u.path == "/hang":
            HANG.add(pc)
        elif u.path == "/up":
            DOWN.discard(pc)
            HANG.discard(pc)
        elif u.path == "/reset":
            with LOCK:
                BUCKETS.pop(q["bucket"], None)
        elif u.path == "/leader":
            LEADER[0] = pc
        print("control %s %s" % (u.path, q), flush=True)
        self.send_response(200)
        self.send_header("Content-Length", "2")
        self.end_headers()
        self.wfile.write(b"ok")


def main():
    global A
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--lag-ms", type=float, default=0)
    ap.add_argument("--lag-prob", type=float, default=0)
    ap.add_argument("--double-prob", type=float, default=0)
    A = ap.parse_args()
    for pc in (1, 2, 3):
        serve(pc, 18333)
        serve(pc, 19333)
    ctl = ThreadingHTTPServer(("127.0.0.1", 19900), Control)
    print("fake SeaweedFS up: gateways http://127.0.0.{1,2,3}:18333, control http://127.0.0.1:19900", flush=True)
    ctl.serve_forever()


if __name__ == "__main__":
    main()
