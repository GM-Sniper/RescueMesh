"""The Phase 2 story (the "Phase 2 Story" tab): a short guided demo of what the clients do for
each other, driven step by step from the browser.

  prepare   fresh nodes with no cloud resources (every resource is a client's offer), the four
            named clients (the shelter moves next to the hospital), then a quiet crowd of
            simulated responders, 30% of them owning a resource, all in one run folder
  pipeline  one incident end to end: the shelter reports a fire; the nodes elect a planner; the
            plan's resources are leased from their owners directly; the zone is told by gossip
  resolve   the incident is closed: its leases released, the cloud told
  discover  who is online, who is in the shelter's zone, who has an ambulance (any of the 3 nodes
            answers); then the clinic moves zone and the move reaches all 3 directory copies
  lend      the fire station borrows an ambulance straight from its owner: a lease, no cloud
  gossip    the fire station reports an incident to its zone: it spreads client to client
  claim     the shelter and the fire station ask for the same ambulance at the same moment
  offline   the holder goes offline and uses the ambulance; the owner takes it back (a note waits
            in the cloud) and lends it on; on reconnect the note comes first, then the clash is
            surfaced (IN_RECONCILIATION), never silently overwritten
  scale     the live directory next to the scale results measured in the lab

Like the rest of the panel it only sends the peer program's own commands (need, release, use,
incident, query, move, revoke, disconnect) and reads what the programs print and log. Nothing is killed.
"""
import random
import re
import time

import phase2


def now_ms():
    return phase2.now_ms()   # set by phase2.bind() when the panel starts


NAMES = ("hospital", "clinic", "fire-station", "shelter")
QUIET_SIM = {"owner_share": 0.3, "need_every_ms": 86400000, "offline_every_ms": 0, "kill_share": 0,
             "disseminate": False, "secs": 43200}
STEPS = ("prepare", "pipeline", "resolve", "discover", "lend", "gossip", "claim", "offline", "scale")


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
        self._close_incident(a)
        for n in names:
            for lease in list(self._held(n)):
                self._send(a, n, "release %s" % lease[:8])
        self._wait(lambda: not any(self._held(n) for n in names), 8)
        self._wait(lambda: not self._lent("hospital") and not self._lent("clinic"), 4)

    def _resolve(self, a, out):
        """Resolve the reported incident. Returns its RESOLVED record, or one with mode "ttl" when the
        incident had already closed itself (the peer's workflow closes an incident 15 s after it was
        reported and returns its leases; the incident leases themselves last 10 s)."""
        st = self._st()
        res = st.get("resolved")
        if res and res.get("incident") == out["incident"]:
            return res
        t0 = now_ms()
        self._send(a, out["by"], "resolve %s" % out["incident"])
        sess = self._sess(out["by"])
        err = lambda: sess and any(t >= t0 and l.startswith("ERR") and "incident" in l for t, l in list(sess.lines))
        self._wait(lambda: (self._st().get("resolved") or {}).get("t", 0) >= t0 or err(), 10)
        r = self._st().get("resolved")
        if r and r.get("t", 0) >= t0:
            r["mode"] = "resolved"
            return r
        if err():
            r = {"by": out["by"], "incident": out["incident"], "released": 0, "mode": "ttl", "t": now_ms()}
            st["resolved"] = r
            return r
        return None

    def _close_incident(self, a):
        out = self._st().get("pipeline_out")
        if out and out.get("incident"):
            self._resolve(a, out)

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
        # A clean slate: the named clients leave the directory (Deregister), the old crowd stops.
        for s in list(P2.peers.values()):
            s.stop()
        self._wait(lambda: all(s.proc.poll() is not None for s in P2.peers.values()), 10)
        self.do_p2_sim_stop(a, {})
        if self._nodes_up() < 3:
            self.step(a, "Fewer than 3 nodes online: one-click bring-up")
            if not self.do_bringup(a, {}):
                return False, "the cloud did not come up: see Consoles"
        # The final system (design B): no cloud resources, every resource is a client's offer, so
        # the cloud's plan recommends owners among the clients. Fresh nodes, empty logs.
        self.do_nodes_stop(a, {})
        if not self.do_nodes_start(a, {"resource_count": 0, "clear_logs": True}):
            return False, "the nodes did not start: see Consoles"
        if not self._wait(lambda: self._nodes_up() == 3, 40, step=1):
            return False, "not all 3 nodes came back online"
        run_id = "story-" + time.strftime("%m%d-%H%M%S")
        per_pc = max(10, min(200, int(p.get("clients") or 100)))
        share = max(0.0, min(1.0, float(p.get("owner_pct") if p.get("owner_pct") is not None else 30) / 100.0))
        with P2.lock:
            P2.reset()
            P2.peers.clear()
            P2.story.update(run_id=run_id, message=None, found=None, lend=None, claim=None, offline=None,
                            pipeline_out=None, election=None, resolved=None, owner_types={}, online=None, disc=None, home=None, owner_pct=round(share * 100),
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
        sim = dict(QUIET_SIM, clients=per_pc, owner_share=share, seed=random.randint(1, 10 ** 6))
        # Where the named clients stand. Owners are ranked available, then nearest, and owners
        # equally near come in a shuffled order (fix 5), so the hospital is the one ambulance the
        # fire station and the shelter ask first only if no simulated ambulance owner shares their
        # zone. The same seed places the same clients in the same zones, so: a first crowd shows
        # where the ambulance owners are, the named clients move to the zone nearest the centre
        # with none (the clinic next door), then the crowd starts again with the same seed. It
        # subscribes to the named clients in their new zone, so their zone news reaches everyone.
        ok, _, ms = self.start_sim(a, run_id + "-placement", sim, None)
        if not ok:
            return False, "the simulated crowd did not start: see Consoles"
        want = per_pc * len(ms)
        entries = lambda: [v or 0 for v in self.hub.snapshot()["p2"]["kpi"]["entries"].values()]
        st = self.step(a, "Wait for %d simulated clients to register (placement)" % want)
        got = self._wait(lambda: min(entries() or [0]) >= (want + len(NAMES)) * 0.97, 120, step=1)
        st["status"] = "ok" if got else "fail"
        if not got:
            return False, "only %s of %d simulated clients registered" % (entries(), want)
        home = self._pick_home(a)
        self.do_p2_sim_stop(a, {})
        if not home:
            return False, "could not ask the directory for the ambulance owners"
        (hx, hy), (cx, cy) = home
        where = (("hospital", (hx, hy)), ("fire-station", (hx, hy)), ("shelter", (hx, hy)), ("clinic", (cx, cy)))
        for n, (x, y) in where:
            self._send(a, n, "move %d %d" % (x, y))
        self._wait(lambda: all(list(P2.peers[n].zone) == list(z) for n, z in where), 10)
        time.sleep(2)
        with P2.lock:
            P2.story["found"] = None
            P2.story["home"] = [hx, hy]
        ok, _, ms = self.start_sim(a, run_id, sim, None)
        if not ok:
            return False, "the simulated crowd did not start: see Consoles"
        st = self.step(a, "Wait for %d simulated clients to register" % want)
        got = self._wait(lambda: len(P2.zones) >= want * 0.97 and len(P2.zones), 120, step=1)
        st["status"] = "ok" if got else "fail"
        if not got:
            return False, "only %d of %d simulated clients registered" % (len(P2.zones), want)
        return True, "%d simulated responders (%d%% own a resource) and the 4 named clients are registered (run %s)" % (
            len(P2.zones), round(share * 100), run_id)

    def _pick_home(self, a):
        """The zone for the named clients: no simulated ambulance owner in it, nearest (2,2)."""
        t0 = now_ms()
        self._send(a, "shelter", "query ambulance")
        f = self._wait(lambda: (self._st().get("found") or {}).get("t", 0) >= t0 and self._st()["found"], 10)
        if not f:
            return None
        taken = {tuple(h["zone"]) for h in f["hits"] if h.get("zone") and int(h["id"]) >= 11000}
        free = [(x, y) for x in range(5) for y in range(5) if (x, y) not in taken]
        if not free:
            free = [(2, 2)]
        hx, hy = min(free, key=lambda z: (abs(z[0] - 2) + abs(z[1] - 2), z))
        return (hx, hy), ((hx + 1, hy) if hx < 4 else (hx - 1, hy))

    def _story_pipeline(self, a, p, rec):
        """One incident, end to end: the shelter reports a fire; the cloud elects a node, which
        plans; the shelter gets each recommended resource from its owner directly; the zone is
        told by gossip. One command; the page replays the stages from what it printed and logged."""
        t0 = now_ms()
        self._send(a, "shelter", "incident fire 8")
        out = self._wait(lambda: (self._st().get("pipeline_out") or {}).get("t", 0) >= t0 and self._st()["pipeline_out"], 25)
        if not out:
            return False, "no answer to the incident in 25 s"
        # The election that planned it: the newest one the nodes logged since the report.
        el = self._wait(lambda: self.hub.last_election if self.hub.last_election and self.hub.last_election["srv"] >= t0 - 50 else None, 4)
        with self.p2().lock:
            self._st()["election"] = dict(el, t=now_ms()) if el else None
        if out.get("message"):
            self._wait(lambda: len((self.p2().waves.get(out["message"]) or {}).get("rows", [])) > 3, 6)
            time.sleep(2.5)
        # Labels for the page: which type each owner offers (the plan carries IDs only).
        sess = self._sess("shelter")
        for kind in ("ambulance", "fire_truck", "rescue_team", "supply_truck"):
            with self.p2().lock:
                sess.quiet.append(kind)
            sess.send("query %s" % kind)
        got = [r for r in out["responders"] if r["kind"] == "lease"]
        return True, "incident %s: planned by node %s in %.1f ms; %d of %d resources leased from their owners" % (
            out["incident"], el["winner"] if el else "?", out["plan_ms"], len(got), len(out["responders"]))

    def _story_resolve(self, a, p, rec):
        out = self._st().get("pipeline_out")
        if not out or not out.get("incident"):
            return False, "report the incident first"
        st = self._st()
        if (st.get("resolved") or {}).get("incident") == out["incident"]:
            st["resolved"] = dict(st["resolved"], t=now_ms())
            r = st["resolved"]
        else:
            r = self._resolve(a, out)
        if not r:
            return False, "no answer to resolve in 10 s"
        if r.get("mode") == "ttl":
            return True, "incident %s had already closed itself (15 s): its leases ran out and went back to their owners" % r["incident"]
        return True, "incident %s resolved: %s lease(s) released, closed in the cloud" % (r["incident"], r["released"])

    def _story_scale(self, a, p, rec):
        k = self.hub.snapshot()["p2"]["kpi"]
        return True, "live: %s clients in each directory copy, %s" % (
            "/".join(str(v) for v in k["entries"].values()), "identical" if k["agree"] else "converging")

    def _digests(self):
        d = self.hub.snapshot()["p2"]["kpi"].get("digests") or {}
        return {k: (v or {}).get("digest") for k, v in d.items()}

    def _story_discover(self, a, p, rec):
        """The directory's three questions (who is online, who is in my zone, who has a capability),
        then a client moving zone: the move reaches all three copies (same new digest)."""
        P2 = self.p2()
        with P2.lock:
            self._st()["disc"] = None
        sess = self._sess("shelter")
        t0 = now_ms()
        with P2.lock:
            sess.quiet.append("*all")
        self._send(a, "shelter", "query")
        on = self._wait(lambda: (self._st().get("online") or {}).get("t", 0) >= t0 and self._st()["online"], 10)
        if not on:
            return False, "no answer to 'who is online' in 10 s"
        t1 = now_ms()
        self._send(a, "shelter", "query ambulance")
        f = self._wait(lambda: (self._st().get("found") or {}).get("t", 0) >= t1 and self._st()["found"], 10)
        if not f:
            return False, "no answer to 'who has an ambulance' in 10 s"
        zone = list(sess.zone)
        here = [h for h in on["hits"] if h.get("zone") == zone and h["name"] != "shelter"]
        disc = {"online": len(on["hits"]), "online_by": on["answered_by"], "zone": zone, "in_zone": len(here),
                "cap": len(f["hits"]), "cap_by": f["answered_by"], "t": now_ms()}
        with P2.lock:
            self._st()["disc"] = disc
        # A user moving between zones: the clinic moves to the far corner and back.
        clinic = self._sess("clinic")
        old = list(clinic.zone)
        far = [4, 0] if old != [4, 0] else [0, 4]
        before = self._digests()
        t2 = time.time()
        self._send(a, "clinic", "move %d %d" % tuple(far))
        conv, end = None, time.time() + 10
        while time.time() < end:
            d = self._digests()
            vals = set(d.values())
            if len(d) == 3 and len(vals) == 1 and None not in vals and not (vals & set(before.values())):
                conv = {"digest": vals.pop(), "secs": round(time.time() - t2, 1)}
                break
            time.sleep(0.25)
        with P2.lock:
            disc["move"] = {"from": old, "to": far, "before": next(iter(before.values()), None),
                            "after": conv and conv["digest"], "secs": conv and conv["secs"], "t": now_ms()}
        time.sleep(4)   # the clinic is seen in the far corner, then goes back
        self._send(a, "clinic", "move %d %d" % tuple(old))
        self._wait(lambda: list(clinic.zone) == old, 6)
        with P2.lock:
            disc["move"]["back"] = True
        if not conv:
            return False, "the 3 directory copies did not agree on the move within 10 s"
        return True, "%d online (node %s), %d in zone (%s), %d ambulance owners (node %s); a move reached all 3 copies in %.1f s" % (
            disc["online"], disc["online_by"], disc["in_zone"], ",".join(map(str, zone)), disc["cap"], disc["cap_by"], conv["secs"])

    def _story_lend(self, a, p, rec):
        self._release_all(a, ["fire-station", "shelter"])
        self._send(a, "fire-station", "need ambulance 1 8")
        h = self._wait(lambda: self._held("fire-station"), 12)
        if not h:
            return False, "the fire station got no ambulance in 12 s"
        lease, v = next(iter(h.items()))
        v = dict(v)                                   # a copy: the live record changes on renewal
        with self.p2().lock:
            self._st()["lend"] = {"holder": "fire-station", "owner": v["owner"], "lease": lease, "v": v["v"],
                                  "resource": v["resource"], "ms": v["ms"], "t": now_ms()}
        # A few seconds later, before the lease runs out, the fire station renews it: the owner
        # grants a fresh period and the lease's version goes up by one.
        time.sleep(5)
        self._send(a, "fire-station", "renew %s" % lease[:8])
        r = self._wait(lambda: (self._held("fire-station").get(lease) or {}).get("v") not in (None, v["v"]) and self._held("fire-station")[lease], 8)
        if not r:
            return False, "the fire station's renewal got no answer in 8 s"
        with self.p2().lock:
            self._st()["lend"]["renewed"] = {"v": r["v"], "ms": r["ms"], "t": now_ms()}
        return True, "%s lent ambulance %s to the fire station (lease %s %s, %s ms), renewed to %s" % (
            v["owner"], v["resource"], lease[:8], v["v"], v["ms"], r["v"])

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
        win = [n for n, h in held.items() if h and h["owner"] == "hospital"]
        loser = refused[0]["to"] if refused else next((n for n in held if n not in win), None)
        busy_ms = None
        if refused:
            m = re.search(r"busy for (\d+) ms", refused[0]["text"])
            busy_ms = int(m.group(1)) if m else None
        with self.p2().lock:
            self._st()["claim"] = {"held": held, "refused": [e["text"] for e in refused], "winner": win[0] if win else None,
                                   "loser": loser, "busy_ms": busy_ms, "t": now_ms()}
        if not both:
            return False, "not both served in 15 s: %s" % ", ".join("%s holds %s" % (n, h and h["owner"]) for n, h in held.items())
        win = [n for n, h in held.items() if h and h["owner"] == "hospital"]
        return True, "%s got the hospital's ambulance; the other was refused (busy) and went on to owner %s" % (
            win[0] if win else "nobody", next((h["owner"] for n, h in held.items() if n not in win and h), "-"))

    def _story_offline(self, a, p, rec):
        """The shelter borrows the hospital's ambulance and loses its link. Offline it uses it (logged,
        speculative). Meanwhile the hospital takes it back (a push the shelter cannot get, and a note
        left in the cloud) and lends it to the fire station. On reconnect the shelter handles the
        note first, then checks what it did offline: the clash is IN_RECONCILIATION."""
        self._release_all(a, ["fire-station", "shelter"])
        time.sleep(1.0)
        self._send(a, "shelter", "need ambulance 1 9 20000")
        if not self._wait(lambda: any(v["owner"] == "hospital" for v in self._held("shelter").values()), 12):
            return False, "the shelter did not get the hospital's ambulance"
        holder, other = "shelter", "fire-station"
        lease = next(k for k, v in self._held("shelter").items() if v["owner"] == "hospital")
        t0 = now_ms()
        o = {"holder": holder, "other": other, "lease": lease[:8], "t": t0, "phase": "offline"}
        with self.p2().lock:
            self._st()["offline"] = o
        self._send(a, holder, "disconnect 16")
        time.sleep(1.5)
        self._send(a, holder, "use %s" % lease[:8])   # sent to an incident while offline: logged, speculative
        used = self._wait(lambda: [e for e in self._events_since(t0) if e["kind"] == "offline" and "speculative" in e["text"]], 4)
        with self.p2().lock:
            o["used"] = bool(used)
        time.sleep(2.0)
        # Elsewhere, while the shelter is away: the hospital needs its ambulance back.
        self._send(a, "hospital", "revoke %s" % lease[:8])
        rv = self._wait(lambda: lease not in self._lent("hospital"), 6)
        with self.p2().lock:
            o["phase"] = "revoked" if rv else "not revoked"
        if not rv:
            return False, "the hospital could not take its ambulance back"
        time.sleep(2.0)
        self._send(a, other, "need ambulance 1 9")
        got = self._wait(lambda: any(v["owner"] == "hospital" for v in self._held(other).values()), 10)
        with self.p2().lock:
            o["phase"] = "reassigned" if got else o["phase"]
        back = self._wait(lambda: [e for e in self._events_since(t0) if e["kind"] in ("conflict", "check") and e["from"] == holder], 25, step=0.5)
        notes = [e for e in self._events_since(t0) if e["kind"] == "note" and e.get("to") == holder and "got a note" in e["text"]]
        with self.p2().lock:
            o["phase"] = "reconciled" if back else "no check"
            o["checks"] = [e["text"] for e in (back or [])]
            o["notes"] = len(notes)
        if not back:
            return False, "%s did not report its reconnect check in time" % holder
        conflict = any(e["kind"] == "conflict" for e in back)
        return True, "%s came back: %d note handled first, then %s" % (
            holder, len(notes), "its offline use is IN_RECONCILIATION (taken back by the owner)" if conflict else "; ".join(o["checks"])[:200])
