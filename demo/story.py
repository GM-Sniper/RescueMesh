"""The Phase 2 story (the "Phase 2 Story" tab): a short guided demo of what the clients do for
each other, driven step by step from the browser.

  prepare   the four named clients (hospital, clinic, fire station, shelter), then a quiet crowd
            of simulated clients (registered, nothing scheduled), in the same run folder
  discover  the shelter asks the directory who has an ambulance; any of the 3 nodes answers
  lend      the fire station borrows an ambulance straight from its owner: a lease, no cloud
  gossip    the fire station reports an incident to its zone: it spreads client to client
  claim     the shelter and the fire station ask for the same ambulance at the same moment
  offline   the holder goes offline past its lease: the owner moves on, and on reconnect the
            clash is surfaced (IN_RECONCILIATION), never silently overwritten

Like the rest of the panel it only sends the peer program's own commands (need, release, use,
incident, query, disconnect) and reads what the programs print and log. Nothing is killed.
"""
import random
import time

import phase2


def now_ms():
    return phase2.now_ms()   # set by phase2.bind() when the panel starts


NAMES = ("hospital", "clinic", "fire-station", "shelter")
QUIET_SIM = {"owner_share": 0, "need_every_ms": 86400000, "offline_every_ms": 0, "kill_share": 0,
             "disseminate": False, "secs": 7200}
STEPS = ("prepare", "discover", "lend", "gossip", "claim", "offline")


class StoryActions:
    """Mixed into server.Actions next to phase2.Phase2Actions."""

    # ---------------- helpers
    def _st(self):
        return self.p2().story

    def _sess(self, name):
        s = self.p2().peers.get(name)
        if not s or s.proc.poll() is not None:
            raise RuntimeError("%s is not running: press Prepare first" % name)
        return s

    def _send(self, a, name, cmd):
        self._sess(name).send(cmd)
        a["steps"].append({"title": "%s: %s" % (name, cmd), "status": "ok", "hosts": {}})

    def _wait(self, pred, secs, step=0.2):
        end = time.time() + secs
        while time.time() < end:
            with self.p2().lock:
                v = pred()
            if v:
                return v
            time.sleep(step)
        return None

    def _held(self, name):
        """The leases a named client holds now (one whose time ran out on its own is gone too)."""
        s = self.p2().peers.get(name)
        now = now_ms()
        return {k: v for k, v in s.held.items() if not v.get("ms") or v["at"] + int(v["ms"]) > now} if s else {}

    def _lent(self, name):
        s = self.p2().peers.get(name)
        return dict(s.lent) if s else {}

    def _events_since(self, t0):
        return [e for e in self.p2().events if e["t"] >= t0]

    def _release_all(self, a, names):
        for n in names:
            for lease in list(self._held(n)):
                self._send(a, n, "release %s" % lease[:8])
        self._wait(lambda: not any(self._held(n) for n in names), 8)
        self._wait(lambda: not self._lent("hospital") and not self._lent("clinic"), 4)

    def _nodes_up(self):
        snap = self.hub.snapshot()["machines"]
        return sum(1 for m in snap.values() if m["role"] == "node" and m["state"] == "online")

    # ---------------- the action
    def do_p2_story(self, a, p):
        step = p.get("step")
        if step not in STEPS:
            raise RuntimeError("unknown story step %r" % step)
        st = self._st()
        if st.get("busy"):
            raise RuntimeError("the story is still running the step '%s'" % st["busy"])
        a["title"] = "Story: " + step
        rec = {"status": "running", "t": now_ms(), "note": ""}
        with self.p2().lock:
            st["busy"], st["step"] = step, step
            st["steps"][step] = rec
        try:
            ok, note = getattr(self, "_story_" + step)(a, p, rec)
        except Exception as e:  # noqa: BLE001 - shown on the story page
            ok, note = False, str(e)
        with self.p2().lock:
            rec.update(status="ok" if ok else "fail", note=note, ended=now_ms())
            st["busy"] = None
        a["summary"] = note
        return ok

    # ---------------- the steps
    def _story_prepare(self, a, p, rec):
        P2 = self.p2()
        if self._nodes_up() < 3:
            self.step(a, "Fewer than 3 nodes online: one-click bring-up")
            if not self.do_bringup(a, {}):
                return False, "the cloud did not come up: see Consoles"
        # A clean slate: the named clients leave the directory (Deregister), the old crowd stops.
        for s in list(P2.peers.values()):
            s.stop()
        self._wait(lambda: all(s.proc.poll() is not None for s in P2.peers.values()), 10)
        self.do_p2_sim_stop(a, {})
        run_id = "story-" + time.strftime("%m%d-%H%M%S")
        per_pc = max(10, min(200, int(p.get("clients") or 100)))
        with P2.lock:
            P2.reset()
            P2.peers.clear()
            P2.story.update(run_id=run_id, message=None, found=None, lend=None, claim=None, offline=None,
                            crowd=per_pc * 3, steps={"prepare": rec})
        # The named clients first, then the crowd: as in the real system, every client subscribes
        # to the others in its zone when it starts, so the named clients have subscribers too and
        # an incident report goes to all of them, then on by gossip (hop limit 3, fan-out 3).
        if not self.do_p2_peers_start(a, {"run_id": run_id, "names": list(NAMES)}):
            return False, "a named client did not start"
        up = self._wait(lambda: all(P2.peers.get(n) and P2.peers[n].state == "online" for n in NAMES), 45, step=0.5)
        if not up:
            down = [n for n in NAMES if not (P2.peers.get(n) and P2.peers[n].state == "online")]
            return False, "not registered: " + ", ".join(down)
        sim = dict(QUIET_SIM, clients=per_pc, seed=random.randint(1, 10 ** 6))
        ok, _, ms = self.start_sim(a, run_id, sim, None)
        if not ok:
            return False, "the simulated crowd did not start: see Consoles"
        want = per_pc * len(ms)
        st = self.step(a, "Wait for %d simulated clients to register" % want)
        got = self._wait(lambda: len(P2.zones) >= want * 0.97 and len(P2.zones), 120, step=1)
        st["status"] = "ok" if got else "fail"
        if not got:
            return False, "only %d of %d simulated clients registered" % (len(P2.zones), want)
        return True, "%d simulated clients and the 4 named clients are registered (run %s)" % (len(P2.zones), run_id)

    def _story_discover(self, a, p, rec):
        t0 = now_ms()
        self._send(a, "shelter", "query ambulance")
        f = self._wait(lambda: (self._st().get("found") or {}).get("t", 0) >= t0 and self._st()["found"], 10)
        if not f:
            return False, "no answer from the directory in 10 s"
        names = [h["name"] for h in f["hits"]]
        return True, "node %s answered: ambulance owners %s" % (f["answered_by"], ", ".join(names) or "none")

    def _story_lend(self, a, p, rec):
        self._release_all(a, ["fire-station", "shelter"])
        self._send(a, "fire-station", "need ambulance 1 8")
        h = self._wait(lambda: self._held("fire-station"), 12)
        if not h:
            return False, "the fire station got no ambulance in 12 s"
        lease, v = next(iter(h.items()))
        with self.p2().lock:
            self._st()["lend"] = {"holder": "fire-station", "owner": v["owner"], "lease": lease, "v": v["v"],
                                  "resource": v["resource"], "ms": v["ms"], "t": now_ms()}
        return True, "%s lent ambulance %s to the fire station (lease %s %s, %s ms)" % (v["owner"], v["resource"], lease[:8], v["v"], v["ms"])

    def _story_gossip(self, a, p, rec):
        t0 = now_ms()
        self._send(a, "fire-station", "incident Fire at the fuel depot. East road blocked.")
        P2 = self.p2()
        mid = self._wait(lambda: self._st().get("message") if (P2.pushes.get(self._st().get("message") or "") or {}).get("t", 0) >= t0 else None, 10)
        if not mid:
            return False, "the fire station did not send the report"
        self._wait(lambda: len((P2.waves.get(mid) or {}).get("rows", [])) > 3, 8)
        time.sleep(3)   # the last copies, from every client PC's log
        w = P2.wave_view(mid) or {}
        reached = {r[0] for r in w.get("rows", []) if r[1] == 0 and r[6] == 0}
        others = [m for m in w.get("members", []) if m != w.get("origin")]
        cov = 100.0 * len(reached & set(others)) / max(1, len(others))
        return True, "reached %d of %d clients in zone (%s) (%.0f%%)" % (len(reached & set(others)), len(others),
                                                                        ",".join(map(str, w.get("zone", []))), cov)

    def _story_claim(self, a, p, rec):
        self._release_all(a, ["fire-station", "shelter"])
        time.sleep(1.0)
        t0 = now_ms()
        # The same ambulance, asked for at the same moment (15 s leases, for the next step).
        self._send(a, "shelter", "need ambulance 1 9 15000")
        self._send(a, "fire-station", "need ambulance 1 9 15000")
        both = self._wait(lambda: self._held("shelter") and self._held("fire-station"), 15)
        refused = [e for e in self._events_since(t0) if e["kind"] == "busy"]
        held = {n: max(self._held(n).values(), key=lambda v: v["at"], default=None) for n in ("shelter", "fire-station")}
        with self.p2().lock:
            self._st()["claim"] = {"held": held, "refused": [e["text"] for e in refused], "t": now_ms()}
        if not both:
            return False, "not both served in 15 s: %s" % ", ".join("%s holds %s" % (n, h and h["owner"]) for n, h in held.items())
        win = [n for n, h in held.items() if h and h["owner"] == "hospital"]
        return True, "%s got the hospital's ambulance; the other was refused (busy) and fell back to %s" % (
            win[0] if win else "nobody", next((h["owner"] for n, h in held.items() if n not in win and h), "-"))

    def _story_offline(self, a, p, rec):
        lent = self._lent("hospital")
        if not lent:
            return False, "the hospital has no ambulance lent: run step 4 (claim) first"
        holder = next(iter(lent.values()))["to"]
        other = "fire-station" if holder == "shelter" else "shelter"
        t0 = now_ms()
        with self.p2().lock:
            self._st()["offline"] = {"holder": holder, "other": other, "t": t0, "phase": "offline"}
        # Offline for longer than the lease: the hospital's 15 s run out while it is away.
        self._send(a, holder, "disconnect 26")
        time.sleep(1.5)
        self._send(a, holder, "use")    # sent to the incident while offline: logged, checked later
        exp = self._wait(lambda: not self._lent("hospital"), 25, step=0.5)
        with self.p2().lock:
            self._st()["offline"]["phase"] = "expired" if exp else "still lent"
        if exp:
            # The ambulance is free again: the other client, still waiting for one, takes it.
            self._release_all(a, [other])
            self._send(a, other, "need ambulance 1 9")
            self._wait(lambda: any(v["owner"] == "hospital" for v in self._held(other).values()), 10)
        with self.p2().lock:
            self._st()["offline"]["phase"] = "reassigned"
        back = self._wait(lambda: [e for e in self._events_since(t0) if e["kind"] in ("conflict", "check") and e["from"] == holder], 30, step=0.5)
        with self.p2().lock:
            o = self._st()["offline"]
            o["phase"] = "reconciled" if back else "no check"
            o["checks"] = [e["text"] for e in (back or [])]
        if not back:
            return False, "%s did not report its reconnect check in time" % holder
        conflict = any(e["kind"] == "conflict" for e in back)
        return True, "%s came back: %s" % (holder, "its offline use is IN_RECONCILIATION (the lease ended while it was away)"
                                           if conflict else "; ".join(e["text"] for e in back)[:200])
