"use strict";
// Phase 2 Story tab. Part 1: one incident end to end (the shelter reports a fire; the cloud
// elects a planner; the plan's resources are leased from their owners directly; the zone is told
// by gossip; then it is resolved), replayed stage by stage from what the programs printed and
// logged. Part 2: one showcase per Phase 2 scenario of the spec (5 to 9): discovery (online, zone,
// capability, a zone move on all 3 copies), direct exchange (lease, renewal, gossip), offline
// (a note waits; reconciled on return), conflicting claim, scale.
// Drawn from snap.p2 (demo/phase2.py) and snap.p2.story (demo/story.py); each step's button runs
// the action p2_story {step}. Needs app.js ($, $$, esc, runAction, S, nodes, hhmmss, fmtInt, NODE_COL).

const ST = { cur: 0, notes: false, waveSig: "", waveTimer: null, built: false, feedSig: "",
             pStage: 0, pInc: null, pTimer: null, pHold: false };
const PEOPLE = {
  hospital: { col: "#f87171", letter: "H", label: "Hospital", owns: "ambulance" },
  clinic: { col: "#a78bfa", letter: "C", label: "Clinic", owns: "ambulance" },
  "fire-station": { col: "#fbbf24", letter: "F", label: "Fire station", owns: "fire_truck" },
  shelter: { col: "#34d399", letter: "S", label: "Shelter", owns: null },
};
const IDS = { 10001: "hospital", 10002: "clinic", 10003: "fire-station", 10004: "shelter" };
const TYPE = { ambulance: "ambulance", fire_truck: "fire truck", rescue_team: "rescue team", supply_truck: "supply truck" };
const nice = n => (PEOPLE[n] || {}).label || (IDS[n] ? PEOPLE[IDS[n]].label : /^\d+$/.test(String(n)) ? "Responder " + n : n);

function setHTML(el, h) { if (el && el._h !== h) { el._h = h; el.innerHTML = h; } }
function storyOf(snap) { return (snap.p2 && snap.p2.story) || { steps: {} }; }
function stepRec(snap, id) { return storyOf(snap).steps[id] || null; }
function peerOf(snap, n) { return (snap.p2 && snap.p2.peers && snap.p2.peers[n]) || null; }
function online(snap, n) { const p = peerOf(snap, n); return !!p && p.state === "online"; }
function lentBy(snap, n) { const p = peerOf(snap, n); return p ? Object.entries(p.lent || {}) : []; }
function heldBy(snap, n) { const p = peerOf(snap, n); return p ? Object.entries(p.held || {}).filter(([, h]) => h.left == null || h.left > 0) : []; }
function sinceStep(snap, id) { const r = stepRec(snap, id); return r ? r.t : Infinity; }
function evSince(snap, id) { const t0 = sinceStep(snap, id); return ((snap.p2 || {}).events || []).filter(e => e.t >= t0); }
function ownerName(id) { return IDS[id] ? PEOPLE[IDS[id]].label : "Responder " + id; }
function ownerType(st, id) { if (IDS[id]) return PEOPLE[IDS[id]].owns; return (st.owner_types || {})[String(id)] || null; }
function resLabel(st, id) { const t = ownerType(st, id); return ownerName(id) + "'s " + (t ? TYPE[t] || t : "resource"); }
function fireZone(snap) { const p = peerOf(snap, "shelter"); return (p && p.zone) || storyOf(snap).home || [2, 2]; }
function pipeOut(snap) { const o = storyOf(snap).pipeline_out; return o && o.t >= sinceStep(snap, "pipeline") ? o : null; }

/* ---------------------------------------------------------------- the steps */
const PSTAGES = [
  { t: "Report", d: "to all 3 cloud nodes" },
  { t: "Election", d: "who plans it" },
  { t: "Plan", d: "which resources" },
  { t: "Find the owners", d: "the directory" },
  { t: "Lease", d: "peer to peer" },
  { t: "Tell the zone", d: "gossip" },
];
const crowdN = () => (S.snap && storyOf(S.snap).sim_clients) || 300;
const ownPct = () => (S.snap && storyOf(S.snap).owner_pct) || 30;

const STEPS = [
  { id: "prepare", group: "Part 1 · one incident", short: "The scene", title: "The scene: a city after a disaster",
    explain: () => `A 5 × 5 grid of city zones. <b>${crowdN()} simulated responders</b> are registered with the cloud directory, and <b>${ownPct()}% of them (about ${Math.round(crowdN() * ownPct() / 100)}) own a resource</b> they can lend: an ambulance, a fire truck, a rescue team or a supply truck. Four named organisations join them: a <b>hospital</b> and a <b>clinic</b> with an ambulance each, a <b>fire station</b> with a fire truck, and a <b>shelter</b> that owns nothing. The cloud keeps no resources of its own: <b>every resource belongs to a client</b>.`,
    say: "Run this before the audience arrives (about a minute: fresh cloud nodes, then the clients). Point at the three directory copies: same number of entries, same digest.",
    button: "Prepare the scene", wait: "fresh cloud nodes, then the named clients and the crowd…",
    checks: snap => {
      const n = nodes(snap).filter(m => m.state === "online").length, st = storyOf(snap), k = snap.p2.kpi;
      return [["3 cloud nodes online", n === 3, n + "/3"],
              ["simulated responders registered", !!st.crowd && st.sim_clients >= st.crowd * 0.97, `${st.sim_clients || 0}/${st.crowd || "-"}`],
              ["4 named organisations online", Object.keys(PEOPLE).every(x => online(snap, x)), Object.keys(PEOPLE).filter(x => online(snap, x)).length + "/4"],
              ["the 3 directory copies are identical", !!k.agree, k.agree ? "identical" : "not yet"]];
    } },
  { id: "pipeline", group: "Part 1 · one incident", short: "A fire, end to end", title: "A fire, from report to responders",
    explain: () => `A fire breaks out next to the shelter. The shelter reports it, and <b>the whole system works through it</b>: the cloud nodes <b>elect</b> one of them to plan, the plan names the <b>resources</b> to send, the shelter finds their <b>owners</b> in the directory and gets each one <b>directly from its owner</b> as a lease, and the rest of the zone is <b>told by gossip</b>. It all takes a fraction of a second; here it is replayed stage by stage.`,
    say: "Press the button once: the real run takes well under a second. The stages then play by themselves (about 3 s each); → / ← (or the clicker) move through them, R plays them again. Every number is what the programs printed or logged.",
    button: "Shelter: report a fire", wait: "the incident is being handled…",
    checks: snap => {
      const o = pipeOut(snap), st = storyOf(snap), e = st.election, w = o ? waveStats(st.wave) : null;
      const got = o ? o.responders.filter(r => r.kind === "lease").length : 0;
      return [["reported to the cloud", !!o && o.via === "cloud", o ? "via " + o.via : "-"],
              ["a node was elected to plan it", !!o && !!e, o && e ? "node " + e.winner : "-"],
              ["the plan named resources", !!o && o.responders.length > 0, o ? `${o.responders.length} in ${o.plan_ms.toFixed(1)} ms` : "-"],
              ["leased from their owners, peer to peer", got > 0, o ? `${got}/${o.responders.length}` : "-"],
              ["the zone was told by gossip", !!w && w.reached > 0, w ? `${w.reached}/${w.others.length}` : "-"]];
    } },
  { id: "resolve", group: "Part 1 · one incident", short: "Resolved", title: "The fire is out: resolve",
    explain: () => `The responders are done. The shelter <b>resolves</b> the incident: it gives every resource back to its owner (each lease is <b>released</b>) and tells the cloud the incident is <b>closed</b>. And if nobody resolves it, nothing stays stuck: an incident's leases are short (10 s here) and the incident <b>closes itself 15 s after it was reported</b>, so every resource goes back to its owner on its own.`,
    say: "If the replay took longer than 15 s, the incident has already closed itself: say so, it is the point of the leases (no resource stays stuck with a client that forgot it).",
    button: "Shelter: resolve the incident", wait: "releasing the leases…",
    checks: snap => {
      const r = storyOf(snap).resolved, fresh = r && r.t >= sinceStep(snap, "resolve"), ttl = fresh && r.mode === "ttl";
      return [["every resource back with its owner", !!fresh, !fresh ? "-" : ttl ? "leases ran out" : r.released + " released"],
              ["the incident is closed", !!fresh, !fresh ? "-" : ttl ? "closed itself (15 s)" : "resolved by the shelter"]];
    } },
  { id: "discover", group: "Part 2 · the scenarios", short: "5 Discovery", title: "Scenario 5 · Peer discovery",
    explain: () => `The directory answers the three questions of the spec: <b>who is online</b>, <b>who is in my zone</b>, and <b>who has what I need</b> (here: an ambulance). <b>Any of the three cloud nodes</b> answers, from its own copy. Then the clinic <b>moves to another zone</b>: the move is written to all three copies, which show the <b>same new digest</b> a moment later, and the clinic moves back.`,
    say: "Point at the tiles under the map: the number online, the shelter's zone, the ambulance owners (ringed). Then the clinic in the far corner: three copies, one digest. The cloud only says who is where and has what; it never hands out the ambulance.",
    button: "Ask the directory, then move the clinic", wait: "asking the directory, then moving the clinic…",
    checks: snap => {
      const d = storyOf(snap).disc, fresh = d && d.t >= sinceStep(snap, "discover"), m = fresh && d.move;
      return [["who is online", !!fresh, fresh ? `${d.online} clients (node ${d.online_by})` : "-"],
              ["who is in the shelter's zone", !!fresh, fresh ? `${d.in_zone} in zone ${d.zone.join(",")}` : "-"],
              ["who has an ambulance", !!fresh && d.cap >= 2, fresh ? `${d.cap} owners (node ${d.cap_by})` : "-"],
              ["a zone move reached all 3 copies", !!m && !!m.after, m ? (m.after ? `same digest in ${m.secs} s` : "not yet") : "-"],
              ["directory copies identical", !!snap.p2.kpi.agree, snap.p2.kpi.agree ? "yes" : "not yet"]];
    } },
  { id: "lend", group: "Part 2 · the scenarios", short: "6 Borrow & renew", title: "Scenario 6 · Direct exchange: borrow and renew",
    explain: () => `The fire station needs an ambulance. It calls the nearest owner, the hospital, <b>directly</b>: no server in the middle. The hospital decides and grants a <b>lease</b>: the ambulance is the fire station's for 20 seconds, then it goes back on its own. Still busy, the fire station <b>renews</b> the lease before it runs out: the hospital adds 20 seconds and the lease's <b>version goes up</b> (v1 → v2), so an old copy can always be told from the current one. The owner also records each version of the assignment (who holds what, until when) on <b>all three cloud nodes</b>, so the cloud knows it without carrying the exchange.`,
    say: "The cloud was asked once, for the directory lookup. The request, the lease and the renewal went between the two clients only. Watch the countdown on the green link jump up by 20 s when it is renewed.",
    button: "Fire station: borrow, then renew", wait: "asking the owner, then renewing…",
    checks: snap => {
      const l = storyOf(snap).lend, fresh = l && l.t >= sinceStep(snap, "lend");
      const lent = lentBy(snap, "hospital").concat(lentBy(snap, "clinic"));
      const q = fresh ? (storyOf(snap).quorum || {})[l.lease] : null;
      return [["the owner granted a lease", !!fresh, fresh ? `${nice(l.owner)} → Fire station` : "-"],
              ["renewed before it ran out", !!fresh && !!l.renewed, fresh && l.renewed ? `${l.v} → ${l.renewed.v}` : "-"],
              ["both sides hold the same lease", !!fresh && lent.some(([id]) => id === l.lease), fresh && lent.some(([id]) => id === l.lease) ? "yes" : "ended"],
              ["the assignment is on record in the cloud", !!fresh && !!q && q.acks === q.of, q ? `${q.v} on ${q.acks}/${q.of} nodes` : "-"]];
    } },
  { id: "gossip", group: "Part 2 · the scenarios", short: "6 Gossip", title: "Scenario 6 · Direct exchange: gossip",
    explain: () => `The fire station sends an update to <b>the other clients in its zone</b>. The cloud does not carry it: the fire station sends it straight to the clients subscribed to its zone, and each one passes it on to <b>up to 3 others</b>, for <b>at most 3 hops</b>, so clients the fire station does not know get it too. A copy that arrives twice is dropped. It is best effort: in our test runs it reached <b>98%</b> of a zone on average.`,
    say: "Press the button, then R to replay. Rings are hops. Purple lines: who passed it to whom, from the senders' own logs. Red dashes: repeats that were dropped. Grey: clients it did not reach.",
    button: "Fire station: send an update", wait: "collecting every copy from the 3 client PCs…",
    checks: snap => {
      const wv = storyOf(snap).wave, fresh = wv && wv.t >= sinceStep(snap, "gossip"), w = fresh ? waveStats(wv) : null;
      return [["the update spread through the zone", !!w && w.reached > 0, w ? `${w.reached}/${w.others.length} (${w.coverage.toFixed(0)}%)` : "-"],
              ["at most 3 hops", !!w && w.depthMax <= 3, w ? w.depthMax + " hops" : "-"],
              ["every repeat dropped", !!w, w ? `${w.dups} dropped` : "-"]];
    } },
  { id: "offline", group: "Part 2 · the scenarios", short: "7 Offline", title: "Scenario 7 · Offline peer",
    explain: () => `The shelter borrows the hospital's ambulance, then <b>loses its connection</b> for 16 s. It keeps working: offline, it sends the ambulance to an incident, and that is <b>logged as speculative</b>. Meanwhile, elsewhere, the hospital <b>takes its ambulance back</b>: the shelter cannot hear it, so a <b>note waits in the cloud</b>; the ambulance goes to the fire station. When the shelter <b>reconnects</b> it reads its notes <b>first</b>, then checks what it did offline: the clash is <b>flagged for review</b> (IN_RECONCILIATION), never silently accepted.`,
    say: "About 25 seconds. Narrate the four phases above the map. Best effort: offline actions stay speculative until checked; the owner's word wins; a clash is shown, not hidden. Both sides flag it, the shelter and the hospital.",
    button: "Shelter: borrow, then lose the link", wait: "the shelter is offline…",
    checks: snap => {
      const o = storyOf(snap).offline, fresh = o && o.t >= sinceStep(snap, "offline");
      const at = fresh ? ["offline", "revoked", "reassigned", "reconciled"].indexOf(o.phase) : -1;
      return [["the holder went offline", !!fresh, fresh ? nice(o.holder) : "-"],
              ["used offline, logged as speculative", !!fresh && !!o.used, fresh && o.used ? "logged" : "-"],
              ["the owner took it back: a note waits", at >= 1, at >= 1 ? "note left" : "-"],
              ["the ambulance went to the fire station", at >= 2, at >= 2 ? nice(o.other) : "-"],
              ["on reconnect: the note first, then the check", at === 3 && (o.checks || []).some(t => t.includes("IN_RECONCILIATION")), at === 3 ? `${o.notes} note · IN_RECONCILIATION` : "-"]];
    } },
  { id: "claim", group: "Part 2 · the scenarios", short: "8 Conflict", title: "Scenario 8 · Conflicting claim",
    explain: () => `<b>Two clients want the same resource.</b> The shelter and the fire station both claim the hospital's <b>one ambulance</b> at the same moment. The hospital, the owner, decides alone, <b>first come, first served</b>: one claim gets the lease, the other is told <b>busy</b> (with how long it stays busy). The refused client does not wait: it goes straight to the <b>next nearest ambulance owner</b> and gets one there. Both are served, and there are <b>never two leases on one ambulance</b>.`,
    say: "Four beats, shown above the map: both claim, one granted, the other told busy, the other served by the next nearest owner. R replays them.",
    button: "Both claim the hospital's ambulance", wait: "both asking at once…",
    checks: snap => {
      const busy = evSince(snap, "claim").filter(e => e.kind === "busy");
      const hosp = lentBy(snap, "hospital"), c = storyOf(snap).claim, fresh = c && c.t >= sinceStep(snap, "claim");
      return [["two clients claimed the one ambulance", !!fresh, fresh ? `${nice(c.winner)} · ${nice(c.loser)}` : "-"],
              ["one got it", !!fresh && !!c.winner, fresh && c.winner ? nice(c.winner) : "-"],
              ["the other was told busy", busy.length > 0, busy.length ? nice(c.loser) : "-"],
              ["both were served", !!fresh && Object.values(c.held || {}).every(Boolean), fresh ? Object.entries(c.held || {}).map(([n, h]) => `${nice(n)}: ${h ? nice(h.owner) : "none"}`).join(" · ") : "-"],
              ["never two leases on one ambulance", hosp.length <= 1, `${hosp.length} on the hospital's`]];
    } },
  { id: "scale", group: "Part 2 · the scenarios", short: "9 Scale", title: "Scenario 9 · Scale",
    explain: () => `Everything above ran with ${crowdN()} responders registered. In the lab we measured the system from <b>100 to 600 clients</b> (2 to 3 runs each): directory queries stay around <b>1 ms up to 300 clients</b> and grow past 400, and gossip still reaches <b>98% of a zone at 600 clients</b>.`,
    say: "The chart is our lab measurements (mean of 2-3 runs per point); the tiles on the right are live from this run.",
    button: "Refresh the live numbers", wait: "",
    checks: snap => {
      const k = snap.p2.kpi;
      return [["directory copies identical (live)", !!k.agree, Object.values(k.entries || {}).join(" / ")],
              ["discovery query p50 (live)", k.query_p50 != null, k.query_p50 == null ? "-" : k.query_p50.toFixed(1) + " ms"],
              ["gossip coverage at 600 clients (lab)", true, "98.2%"]];
    } },
];

/* ---------------------------------------------------------------- layout and keys */
function buildStory() {
  let html = "", last = "", n = 0;
  STEPS.forEach((s, i) => {
    if (s.group !== last) { html += `<li class="grp">${esc(s.group)}</li>`; last = s.group; }
    const mark = i === 0 ? "★" : s.group.startsWith("Part 1") ? String(++n) : "·";
    html += `<li data-i="${i}"><span class="n">${mark}</span>${esc(s.short)}</li>`;
  });
  $("#st-steps").innerHTML = html;
  $$("#st-steps li[data-i]").forEach(li => li.addEventListener("click", () => { stopAutoAll(); goStep(+li.dataset.i); }));
  $("#st-notes-btn").addEventListener("click", () => toggleNotes());
  $("#st-full-btn").addEventListener("click", () => toggleFull());
  $("#st-replay").addEventListener("click", () => replay());
  $("#st-auto-btn").addEventListener("click", () => toggleAuto());
  document.addEventListener("keydown", e => {
    if (S.view !== "story" || /INPUT|TEXTAREA|SELECT/.test(e.target.tagName)) return;
    const k = e.key;
    if (k === "p" || k === "P") { toggleAuto(); return; }
    if (k === "ArrowRight" || k === "PageDown") { stopAutoAll(); next(+1); e.preventDefault(); }
    else if (k === "ArrowLeft" || k === "PageUp") { stopAutoAll(); next(-1); e.preventDefault(); }
    else if (k === "Enter" || k === " ") { $("#st-go").click(); e.preventDefault(); }
    else if (k === "n" || k === "N") toggleNotes();
    else if (k === "f" || k === "F") toggleFull();
    else if (k === "r" || k === "R") replay();
  });
  $("#st-go").addEventListener("click", e => runAction("p2_story", { step: STEPS[ST.cur].id, clients: +($("#st-crowd").value || 100), owner_pct: +($("#st-owners").value || 30) }, e.target));
  if (/[?&]auto/.test(location.search)) setTimeout(() => toggleAuto(), 1500);   // ?auto#story starts Play all
  if (/[?&]still/.test(location.search)) document.body.classList.add("st-still");
  ST.built = true;
  const m = location.search.match(/[?&]step=(\d)/);   // ?step=3#story opens a step directly
  const ps = location.search.match(/[?&]stage=(\d)/);  // ?stage=4 holds a pipeline stage
  if (ps) { ST.pStage = +ps[1]; ST.pHold = true; }
  goStep(m ? Math.min(STEPS.length - 1, +m[1]) : 0);
}
// → / ←: through the pipeline's stages first, then to the next step
function next(d) {
  const s = STEPS[ST.cur];
  if (s.id === "pipeline" && S.snap && pipeOut(S.snap)) {
    const n = ST.pStage + d;
    if (n >= 0 && n < PSTAGES.length) { stopAuto(); setStage(n); return; }
  }
  goStep(Math.max(0, Math.min(STEPS.length - 1, ST.cur + d)));
}
function goStep(i) { stopAuto(); ST.cur = i; ST.waveSig = ""; ST.feedSig = ""; if (S.snap) renderStory(S.snap); }
function setStage(n) { ST.pStage = n; ST.waveSig = ""; ST.replayAsked = n === 5; if (S.snap) renderStory(S.snap); }
function stopAuto() { if (ST.pTimer) { clearInterval(ST.pTimer); ST.pTimer = null; } }
function autoPlay() {
  stopAuto(); setStage(0);
  ST.pTimer = setInterval(() => { if (ST.pStage >= PSTAGES.length - 1) { stopAuto(); return; } setStage(ST.pStage + 1); }, 3200);
}
function replay() {
  if (STEPS[ST.cur].id === "pipeline" && S.snap && pipeOut(S.snap)) { autoPlay(); return; }
  ST.claimStart = Date.now();
  ST.waveSig = ""; ST.replayAsked = true; if (S.snap) renderStory(S.snap);
}
function toggleNotes() { ST.notes = !ST.notes; $("#st-notes-box").classList.toggle("hidden", !ST.notes); $("#st-notes-btn").classList.toggle("on", ST.notes); }
function toggleFull() {
  const el = $("#v-story");
  if (!document.fullscreenElement) (el.requestFullscreen ? el.requestFullscreen() : Promise.resolve()).catch(() => {});
  else document.exitFullscreen();
}

/* ---------------------------------------------------------------- render */
function renderStory(snap) {
  if (!snap.p2) return;
  if (!ST.built) buildStory();
  const st = storyOf(snap), s = STEPS[ST.cur], rec = stepRec(snap, s.id);
  $$("#st-steps li[data-i]").forEach(li => {
    const i = +li.dataset.i, r = stepRec(snap, STEPS[i].id);
    li.className = (i === ST.cur ? "cur " : "") + (r ? r.status : "");
  });
  // a new incident: play its stages from the start (when the pipeline step is on screen)
  const o = pipeOut(snap);
  if (o && o.incident !== ST.pInc) { ST.pInc = o.incident; if (!ST.pHold && s.id === "pipeline") autoPlay(); }
  const busy = st.busy;
  $("#st-num").textContent = s.group;
  $("#st-title").textContent = s.title;
  setHTML($("#st-explain"), s.explain());
  setHTML($("#st-notes-box"), `<b>Say:</b> ${esc(s.say)}`);
  const go = $("#st-go");
  go.textContent = rec && rec.status === "ok" ? "↻ Run again" : "▶ " + s.button;
  go.disabled = !!busy;
  $("#st-crowd-wrap").classList.toggle("hidden", s.id !== "prepare");
  $("#st-owners-wrap").classList.toggle("hidden", s.id !== "prepare");
  $("#st-replay").classList.toggle("hidden", !(s.id === "gossip" || s.id === "claim" || (s.id === "pipeline" && o)));
  $("#st-replay").textContent = s.id === "pipeline" ? "↻ Replay the stages" : "↻ Replay";
  setHTML($("#st-state"), busy === s.id ? `<span class="chip run">running</span> ${esc(s.wait)}`
    : busy ? `<span class="chip run">busy</span> running "${esc(busy)}"`
    : rec ? `<span class="chip ${rec.status === "ok" ? "ok" : "fail"}">${rec.status === "ok" ? "done" : "problem"}</span> ${esc(rec.note || "")}`
    : `<span class="muted">Press the button (or Enter). ← → move between steps.</span>`);
  let checks = [];
  try { checks = s.checks(snap); } catch (e) { checks = []; }
  setHTML($("#st-checks"), checks.map(([label, ok, val]) => `<li class="${ok ? "pass" : ""}">${esc(label)}<span class="val">${esc(val)}</span></li>`).join(""));
  renderFeed(snap, s);
  $("#st-strip").classList.toggle("hidden", s.id !== "pipeline");
  if (s.id === "pipeline") renderStrip(o);
  if (s.id === "gossip" || (s.id === "pipeline" && o && ST.pStage === 5)) renderWave(snap);
  else if (s.id === "scale") { stopWave(); renderScale(snap); }
  else { stopWave(); renderCity(snap, s); }
}

function renderStrip(o) {
  const sig = (o ? o.incident : "-") + ":" + ST.pStage;
  if (ST.stripSig === sig) return;
  ST.stripSig = sig;
  $("#st-strip").innerHTML = PSTAGES.map((p, i) => `<div class="ps ${!o ? "" : i < ST.pStage ? "done" : i === ST.pStage ? "cur" : ""}" data-s="${i}"><span class="pn">${i + 1}</span><div><b>${esc(p.t)}</b><small>${esc(p.d)}</small></div></div>`).join(`<i class="pa">→</i>`);
  $$("#st-strip .ps").forEach(el => el.addEventListener("click", () => { if (S.snap && pipeOut(S.snap)) { stopAuto(); setStage(+el.dataset.s); } }));
}

function renderFeed(snap, s) {
  const t0 = sinceStep(snap, s.id);
  const evs = ((snap.p2 || {}).events || []).filter(e => e.t >= t0 && e.kind !== "info").slice(-9).reverse();
  const sig = s.id + ":" + evs.map(e => e.t + e.text).join("|");
  if (sig === ST.feedSig) return;
  ST.feedSig = sig;
  const col = { grant: "var(--ok)", lend: "var(--ok)", renew: "var(--ok)", busy: "var(--bad)", conflict: "var(--bad)", offline: "var(--warn)",
                expire: "var(--warn)", note: "var(--warn)", summary: "#c084fc", query: "var(--info)", ready: "var(--info)", check: "var(--info)", release: "var(--dim)" };
  $("#st-feed").innerHTML = evs.length ? evs.map(e => `<div class="sf"><time>${hhmmss(e.t)}</time><i style="background:${col[e.kind] || "var(--dim)"}"></i><span>${esc(friendly(e.text))}</span></div>`).join("")
    : `<div class="muted">Nothing yet for this step.</div>`;
}
function friendly(t) {
  for (const [k, v] of Object.entries(PEOPLE)) t = t.split(k).join(v.label);
  return t.replace(/\b(?:client )?(1000[1-4])\b/g, (m, id) => PEOPLE[IDS[id]].label)
    .replace(/\b([0-9a-f]{8})-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/g, "$1")
    .replace(/; tried [^)]*\)/, ")").replace(/, \d+ ms\)/, ")");
}

/* ---------------------------------------------------------------- the city */
const G = { W: 1000, H: 640, left: 40, top: 168, cw: 184, ch: 92 };
const NODE_X = id => 330 + (id - 1) * 170, NODE_Y = 86;
function cellXY(x, y) { return [G.left + x * G.cw, G.top + y * G.ch]; }
function hash(i) { let h = (i * 2654435761) >>> 0; h = (h ^ (h >>> 15)) >>> 0; return (h % 10000) / 10000; }

function peoplePos(snap) {
  const pos = {}, slots = {};
  const offs = [[-64, -2], [64, -2], [0, -2], [0, 26]];   // up to 3 side by side in one zone
  for (const n of Object.keys(PEOPLE)) {
    const pe = peerOf(snap, n), c = (snap.p2.clients || {})[n];
    const z = (pe && pe.zone) || (c && c.zone) || [0, 0];
    const k = z.join(","), i = (slots[k] = (slots[k] || 0) + 1) - 1;
    const [x, y] = cellXY(z[0], z[1]);
    pos[n] = [x + G.cw / 2 + offs[i % 4][0], y + G.ch / 2 + offs[i % 4][1]];
  }
  return pos;
}
function crowdPos(id, z) { const [x, y] = cellXY(z[0], z[1]); return [x + 24 + hash(id) * (G.cw - 48), y + 34 + hash(id + 3) * (G.ch - 48)]; }
// any owner: a named client's spot, or a responder's spot in its zone
function ownerPos(snap, pos, id) {
  if (IDS[id]) return pos[IDS[id]];
  const z = (storyOf(snap).owner_zones || {})[String(id)];
  return z ? crowdPos(id, z) : null;
}
const arc = (a, b, lift, cls, extra) => { const mx = (a[0] + b[0]) / 2, my = Math.min(a[1], b[1]) - lift; return { d: `<path d="M${a[0]} ${a[1]} Q${mx} ${my} ${b[0]} ${b[1]}" class="${cls}" ${extra || ""}/>`, mx, my }; };
const tag = (x, y, text, cls) => { const w = Math.max(44, text.length * 7.4 + 18); return `<rect x="${x - w / 2}" y="${y - 12}" width="${w}" height="24" rx="12" class="st-tag ${cls}"/><text x="${x}" y="${y + 5}" class="st-tagt">${esc(text)}</text>`; };
const flow = now => `style="animation-delay:-${now % 1200}ms"`;

function renderCity(snap, s) {
  const svg = $("#st-svg"), st = storyOf(snap), now = snap.now;
  const pos = peoplePos(snap);
  let g = `<defs><filter id="glow"><feGaussianBlur stdDeviation="3.5" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter></defs>`;
  // the cloud: three directory copies
  const ns = nodes(snap), d = snap.p2.kpi.digests || {}, agree = snap.p2.kpi.agree;
  const o = pipeOut(snap), el = st.election, stage = s.id === "pipeline" && o ? ST.pStage : -1;
  g += `<rect x="190" y="14" width="620" height="120" rx="22" class="st-cloud"/>`
    + `<text x="210" y="40" class="st-h">CLOUD · directory and incident planning</text>`
    + `<text x="790" y="40" class="st-h ${agree ? "ok" : "warn"}" text-anchor="end">${agree ? "3 directory copies identical ✓" : "copies converging…"}</text>`;
  const answered = s.id === "discover" && st.found && st.found.t >= sinceStep(snap, "discover") ? +st.found.answered_by : null;
  const bids = el ? Object.fromEntries(String(el.bids || "").split(";").filter(Boolean).map(x => x.split(":")).map(([i, v]) => [+i, +v])) : {};
  ns.forEach(m => {
    const x = NODE_X(m.id), y = NODE_Y, dd = d[m.id], on = m.state === "online";
    const win = (stage >= 1 && stage <= 2 && el && el.winner === m.id) || answered === m.id;
    const dim = stage >= 1 && stage <= 2 && el && el.winner !== m.id;
    g += `<circle cx="${x}" cy="${y}" r="24" fill="${NODE_COL[m.id]}" fill-opacity="${!on ? 0.25 : dim ? 0.3 : 0.9}" ${win ? 'filter="url(#glow)" class="st-pulse"' : ""}/>`
      + `<text x="${x}" y="${y + 5}" class="st-node">N${m.id}</text>`;
    if (stage === 1 && el) g += `<text x="${x + 32}" y="${y - 4}" class="st-small ${el.winner === m.id ? "hl" : ""}">bid ${bids[m.id] != null ? bids[m.id].toFixed(4) : "none"}</text>`
      + `<text x="${x + 32}" y="${y + 12}" class="st-small ${el.winner === m.id ? "hl" : ""}">${el.winner === m.id ? "lowest: plans it" : "load score"}</text>`;
    else g += `<text x="${x + 32}" y="${y - 4}" class="st-small">${dd ? fmtInt(dd.entries) + " entries" : esc(m.state)}</text>`
      + `<text x="${x + 32}" y="${y + 12}" class="st-small mono">${dd ? esc(String(dd.digest).slice(0, 8)) : ""}</text>`;
  });
  // the grid and the crowd
  const zc = st.zone_counts || {};
  const disc = s.id === "discover" && st.disc && st.disc.t >= sinceStep(snap, "discover") ? st.disc : null;
  const fireOn = (s.id === "pipeline" || s.id === "resolve") && o, fz = fireZone(snap);
  for (let x = 0; x < 5; x++) for (let y = 0; y < 5; y++) {
    const [cx, cy] = cellXY(x, y), n = zc[x + "," + y] || 0;
    const fire = fireOn && x === fz[0] && y === fz[1];
    const mine = disc && x === disc.zone[0] && y === disc.zone[1];
    g += `<rect x="${cx + 3}" y="${cy + 3}" width="${G.cw - 6}" height="${G.ch - 6}" rx="10" class="st-cell ${fire ? "fire" : ""} ${mine ? "mine" : ""}"/>`
      + `<text x="${cx + 12}" y="${cy + 20}" class="st-zone">zone ${x},${y}${n ? " · " + n : ""}</text>`;
    for (let i = 0; i < Math.min(n, 40); i++) {
      const k = x * 1000 + y * 100 + i;
      g += `<circle cx="${cx + 14 + hash(k) * (G.cw - 28)}" cy="${cy + 28 + hash(k + 7) * (G.ch - 38)}" r="2.6" class="st-dot"/>`;
    }
  }
  if (fireOn) { const [fx, fy] = cellXY(fz[0], fz[1]); g += `<text x="${fx + G.cw - 12}" y="${fy + 20}" class="st-fire" text-anchor="end">FIRE</text>`; }
  const claim = s.id === "claim" && st.claim && st.claim.t >= sinceStep(snap, "claim") ? st.claim : null;
  if (stage < 0 && s.id !== "resolve" && !claim) {
    // every lease a named owner has out right now (owner → holder), with its time left
    for (const n of Object.keys(PEOPLE)) for (const [, l] of lentBy(snap, n)) {
      if (!pos[l.to]) continue;
      const a = arc(pos[n], pos[l.to], 70, "st-lease", flow(now));
      g += a.d + tag(a.mx, a.my + 24, "lease · " + (l.left == null ? "" : Math.ceil(l.left / 1000) + " s"), "ok");
    }
    // leases a named client holds from a responder
    for (const n of Object.keys(PEOPLE)) for (const [, h] of heldBy(snap, n)) {
      if (IDS[h.owner] || !/^\d+$/.test(String(h.owner))) continue;
      const p = ownerPos(snap, pos, +h.owner); if (!p) continue;
      g += `<circle cx="${p[0]}" cy="${p[1]}" r="9" class="st-owner"/>`;
      const a = arc(p, pos[n], 60, "st-lease", flow(now));
      g += a.d + tag(a.mx, a.my + 24, "lease · " + (h.left == null ? "" : Math.ceil(h.left / 1000) + " s"), "ok");
    }
    // recent calls (last 4 s): refusals, queries, grants
    const pick = { busy: "bad", query: "info", grant: "ok", note: "warn" };
    ((snap.p2.events || []).filter(e => now - e.t < 4000 && pick[e.kind])).slice(-6).forEach((e, i) => {
      const a = e.from === "cloud" ? [500, 110] : pos[e.from], b = e.to === "cloud" ? [500, 110] : pos[e.to];
      if (!a || !b || e.from === e.to) return;
      const c = arc(a, b, 40 + i * 8, "st-call " + pick[e.kind], `style="opacity:${Math.max(0.2, 1 - (now - e.t) / 4000)}"`);
      g += c.d;
      if (e.kind === "busy") g += tag(c.mx, c.my + 4, "busy", "bad");
    });
  }
  // scenario 5: the owners found, ringed
  if (answered != null) {
    for (const h of st.found.hits) {
      const p = IDS[h.id] ? pos[IDS[h.id]] : crowdPos(h.id, h.zone || [0, 0]);
      g += IDS[h.id] ? `<circle cx="${p[0]}" cy="${p[1]}" r="32" class="st-ring"/>` : `<circle cx="${p[0]}" cy="${p[1]}" r="7" class="st-owner"/>`;
    }
    g += arc(pos.shelter, [NODE_X(answered), NODE_Y + 24], 30, "st-call info").d;
  }
  if (disc && disc.move) {
    const m = disc.move, [ax, ay] = cellXY(m.from[0], m.from[1]), [bx, by] = cellXY(m.to[0], m.to[1]);
    const a = [ax + G.cw / 2, ay + G.ch / 2], b = [bx + G.cw / 2, by + G.ch / 2];
    g += `<path d="M${a[0]} ${a[1]} L${b[0]} ${b[1]}" class="st-plan"/>`;
    g += tag(b[0], b[1] - 30, m.back ? "moved here and back ✓" : m.after ? `all 3 copies: ${String(m.after).slice(0, 8)} ✓` : "moving…", m.after ? "ok" : "info");
  }
  if (stage >= 0) g += pipelineLayer(snap, pos, o, stage);
  let cstage = -1;
  if (claim) { const r = claimLayer(snap, pos, claim); g += r.g; cstage = r.stage; }
  if (s.id === "resolve" && o) {
    const r = st.resolved, done = r && r.t >= sinceStep(snap, "resolve");
    o.responders.forEach((rr, i) => {
      const p = ownerPos(snap, pos, rr.owner || rr.rec_owner); if (!p || rr.kind !== "lease") return;
      if (!IDS[rr.owner]) g += `<circle cx="${p[0]}" cy="${p[1]}" r="9" class="st-owner"/>`;
      if (!done) g += arc(p, pos.shelter, 50 + i * 14, "st-lease", flow(now)).d;
      else g += tag(p[0], p[1] - (IDS[rr.owner] ? 34 : 22), "returned ✓", "ok");
    });
  }
  // the named organisations
  for (const [n, p] of Object.entries(PEOPLE)) {
    const pe = peerOf(snap, n), [x, y] = pos[n], stt = pe ? pe.state : "not started";
    const off = stt === "offline", dead = !pe || !["online", "offline"].includes(stt);
    g += `<g class="st-person ${off ? "off" : ""} ${dead ? "dead" : ""}"><circle cx="${x}" cy="${y}" r="21" fill="${p.col}" ${off ? "" : 'filter="url(#glow)"'}/>`
      + `<text x="${x}" y="${y + 6}" class="st-letter">${p.letter}</text>`
      + `<text x="${x}" y="${y + 36}" class="st-name">${esc(p.label)}</text>`
      + (off ? tag(x, y - 32, "offline", "warn") : "") + `</g>`;
  }
  // scenario 7's phases
  if (s.id === "offline" && st.offline && st.offline.t >= sinceStep(snap, "offline")) {
    const at = ["offline", "revoked", "reassigned", "reconciled"].indexOf(st.offline.phase);
    if ((at === 1 || at === 2) && peerOf(snap, "shelter") && peerOf(snap, "shelter").state === "offline") g += tag(500, 152, "a note for the shelter waits in the cloud", "warn");
    if (at === 3) g += tag(pos.shelter[0], pos.shelter[1] + 62, "IN_RECONCILIATION", "bad");
    ["shelter offline, uses it", "hospital takes it back", "lent to the fire station", "back: note, then check"].forEach((t, i) => {
      g += `<text x="${175 + i * 230}" y="${G.top - 12}" class="st-phase ${i < at ? "ok" : i === at ? "cur" : ""}" text-anchor="middle">${i + 1}. ${t}${i < at || (i === at && i === 3) ? " ✓" : ""}</text>`;
    });
  }
  svg.innerHTML = g;
  setHTML($("#st-caption"), stage >= 0 ? pipelineCaption(snap, o, stage)
    : s.id === "pipeline" ? `<span class="muted">Press “Shelter: report a fire”. The stages above then play one by one.</span>`
    : s.id === "prepare" ? `<span class="muted">Grey dots: simulated responders, by zone (${ownPct()}% of them own a resource). Coloured: the four named organisations. Green arcs: leases (owner → holder).</span>`
    : s.id === "discover" ? discoverCaption(snap)
    : claim ? claimCaption(snap, claim, cstage)
    : s.id === "resolve" && o ? `<span class="muted">${st.resolved && st.resolved.t >= sinceStep(snap, "resolve") ? (st.resolved.mode === "ttl" ? "The incident had already closed itself, 15 s after the report: its leases ran out and every owner has its resource back." : `Incident closed: ${st.resolved.released} lease${st.resolved.released === 1 ? "" : "s"} released, every owner has its resource back.`) : "Green arcs: the incident's leases, still held by the shelter."}</span>`
    : "");
}

// Scenario 8, in four beats (2.5 s each, then it stays): both claim, one granted, the other told
// busy, the other served by the next nearest owner. Drawn from what the step recorded, so it stays
// on screen after the leases themselves end.
const CBEATS = ["both claim it at once", "the hospital grants one", "the other: busy", "it gets the next nearest"];
function claimLayer(snap, pos, c) {
  if (c.t !== ST.claimSeen) { ST.claimSeen = c.t; ST.claimStart = Date.now(); }
  const stage = Math.min(3, Math.floor((Date.now() - (ST.claimStart || 0)) / 2500));
  const H = pos.hospital, win = c.winner, lose = c.loser, held = c.held || {};
  const fb = lose && held[lose] ? held[lose].owner : null;
  const fbPos = fb == null ? null : PEOPLE[fb] ? pos[fb] : ownerPos(snap, pos, +fb);
  let g = `<circle cx="${H[0]}" cy="${H[1]}" r="32" class="st-ring"/>` + tag(H[0], H[1] + 62, "1 ambulance", "info");
  // the two claims: the winner's turns into the lease (green), the loser's into a refusal (red)
  [[win, 46], [lose, 92]].forEach(([n, lift]) => {
    if (!n || !pos[n]) return;
    const p = pos[n], granted = n === win && stage >= 1, refused = n === lose && stage >= 2;
    g += arc(p, H, lift, granted ? "st-lease" : refused ? "st-call bad" : "st-call info").d;
    if (granted) g += tag(p[0], p[1] - 36, "granted ✓", "ok");
    else if (refused) g += tag(p[0], p[1] + 62, `busy${c.busy_ms ? " " + Math.round(c.busy_ms / 1000) + " s" : ""} ✗`, "bad");
    else g += tag(p[0], p[1] - 36, "claim", "info");
  });
  if (stage >= 3 && lose && pos[lose] && fbPos) {
    if (!PEOPLE[fb]) g += `<circle cx="${fbPos[0]}" cy="${fbPos[1]}" r="10" class="st-owner"/><circle cx="${fbPos[0]}" cy="${fbPos[1]}" r="22" class="st-ring"/>`;
    g += arc(fbPos, pos[lose], 30, "st-lease").d + tag(fbPos[0], fbPos[1] - 32, `next nearest: ${PEOPLE[fb] ? nice(fb) : "Responder " + fb} ✓`, "ok");
  }
  CBEATS.forEach((t, i) => {
    g += `<text x="${175 + i * 230}" y="${G.top - 12}" class="st-phase ${i < stage ? "ok" : i === stage ? "cur" : ""}" text-anchor="middle">${i + 1}. ${t}${i < stage || (i === 3 && stage === 3) ? " ✓" : ""}</text>`;
  });
  return { g, stage };
}
function claimCaption(snap, c, stage) {
  const held = c.held || {}, fb = c.loser && held[c.loser] ? held[c.loser].owner : null;
  const fbName = fb == null ? "another owner" : nice(fb);
  const txt = [
    `<b>${nice(c.winner)}</b> and <b>${nice(c.loser)}</b> both ask the hospital for its one ambulance, at the same moment, each directly.`,
    `The hospital decides alone (first come, first served): <b>${nice(c.winner)}</b> gets the lease.`,
    `<b>${nice(c.loser)}</b> is told <b>busy</b>${c.busy_ms ? ` for ${Math.round(c.busy_ms / 1000)} s` : ""}. No second lease is ever made on that ambulance.`,
    `<b>${nice(c.loser)}</b> moves straight on to the next nearest ambulance owner, <b>${esc(fbName)}</b>, and gets one there. Both are served.`,
  ][Math.max(0, stage)];
  return `<div class="st-pcap"><span class="pn">${Math.max(0, stage) + 1}</span><div>${txt}</div></div>`;
}

function discoverCaption(snap) {
  const d = storyOf(snap).disc;
  if (!d || d.t < sinceStep(snap, "discover")) return `<span class="muted">Press the button: three questions to the directory, then a zone move.</span>`;
  const m = d.move;
  return `<div class="st-stats">`
    + `<div><b>${d.online}</b><span>online (node ${esc(d.online_by)} answered)</span></div>`
    + `<div><b>${d.in_zone}</b><span>in the shelter's zone ${esc(d.zone.join(","))}</span></div>`
    + `<div><b>${d.cap}</b><span>ambulance owners, ringed (node ${esc(d.cap_by)})</span></div>`
    + `<div><b>${m ? (m.after ? m.secs + " s" : "…") : "…"}</b><span>${m ? `clinic ${m.from.join(",")} → ${m.to.join(",")}: all 3 copies agree` : "a zone move"}</span></div></div>`;
}

/* ---------------------------------------------------------------- the pipeline */
function pipelineLayer(snap, pos, o, stage) {
  const st = storyOf(snap), el = st.election, sh = pos.shelter;
  let g = "";
  const owners = o.responders.map(r => ({ r, p: ownerPos(snap, pos, r.rec_owner) , q: ownerPos(snap, pos, r.owner || r.rec_owner) }));
  const ring = (id, p, cls) => `<circle cx="${p[0]}" cy="${p[1]}" r="${IDS[id] ? 30 : 11}" class="st-ring ${cls || ""}"/>`;
  if (stage === 0) {
    [1, 2, 3].forEach(i => { g += arc(sh, [NODE_X(i), NODE_Y + 24], 30 + i * 10, "st-call info st-flowing").d; });
    g += tag(sh[0], sh[1] - 44, "fire! severity 8", "bad");
  }
  if (stage === 2 && el) {
    owners.forEach(({ r, p }) => {
      if (!p) return;
      g += `<path d="M${NODE_X(el.winner)} ${NODE_Y + 24} L${p[0]} ${p[1] - 12}" class="st-plan"/>` + ring(r.rec_owner, p, "plan");
      if (!IDS[r.rec_owner]) g += `<circle cx="${p[0]}" cy="${p[1]}" r="6" class="st-owner"/>`;
      g += tag(p[0], p[1] + (IDS[r.rec_owner] ? 52 : 26), TYPE[ownerType(st, r.rec_owner)] || "resource " + r.rec_res, "plan");
    });
  }
  if (stage === 3) {
    g += arc(sh, [500, 128], 20, "st-call info st-flowing").d + tag(500, 152, "directory: where is each owner?", "info");
    owners.forEach(({ r, p }) => { if (p) { g += ring(r.rec_owner, p); if (!IDS[r.rec_owner]) g += `<circle cx="${p[0]}" cy="${p[1]}" r="6" class="st-owner"/>`; } });
  }
  if (stage === 4) {
    owners.forEach(({ r, p, q }, i) => {
      if (r.fallback && p && q !== p) g += tag(p[0], p[1] - 24, "busy", "bad");
      if (!q) return;
      if (!IDS[r.owner]) g += `<circle cx="${q[0]}" cy="${q[1]}" r="9" class="st-owner"/>`;
      if (r.kind === "lease") {
        const a = arc(q, sh, 50 + i * 16, "st-lease", flow(snap.now));
        g += a.d + tag(a.mx, a.my + 22, "lease" + (r.fallback ? " (fallback)" : ""), "ok");
      } else g += tag(q[0], q[1] - 24, r.kind === "none" ? "none free" : "from the cloud", "bad");
    });
  }
  return g;
}
function pipelineCaption(snap, o, stage) {
  const st = storyOf(snap), el = st.election, list = o.responders;
  const got = list.filter(r => r.kind === "lease");
  const bids = el ? String(el.bids || "").split(";").filter(Boolean).map(x => x.split(":")).map(([i, v]) => `N${i} ${(+v).toFixed(4)}`).join(" · ") : "";
  const res = r => `<b>${esc(resLabel(st, r.rec_owner))}</b>`;
  const txt = [
    `The shelter sends incident <b>${esc(o.incident)}</b> (fire, severity 8, zone ${fireZone(snap).join(",")}, time to live 15 s) to <b>all three cloud nodes at once</b>, with one request ID, so it gets exactly one plan whichever node makes it, and a retry is never planned twice.`,
    el ? `The three nodes <b>bid with their load score</b> (${esc(bids)}). The lowest wins: <b>node ${el.winner}</b> plans this incident. The election took <b>${(el.dur_us / 1000).toFixed(2)} ms</b>.`
       : `The nodes bid with their load score; the lowest plans it.`,
    `Node ${el ? el.winner : "?"} planned it in <b>${o.plan_ms.toFixed(1)} ms</b> and recommends <b>${list.length} resource${list.length === 1 ? "" : "s"}</b>, nearest first: ${list.map(res).join(", ")}. The plan is only a recommendation: <b>each owner still decides</b>.`,
    `The plan carries IDs only. The shelter asks the <b>directory</b> where each owner is and how to reach it (any node answers, from its own copy).`,
    `The shelter asks each owner <b>directly</b>, peer to peer, and <b>${got.length} of ${list.length}</b> grant a lease${got.some(r => r.fallback) ? " (one after a fallback to the next nearest owner)" : ""}. The cloud is not part of this exchange. Each lease is short and runs out unless renewed.`,
  ][stage];
  return stage === 5 ? "" : `<div class="st-pcap"><span class="pn">${stage + 1}</span><div>${txt}</div></div>`;
}

/* ---------------------------------------------------------------- the gossip wave */
function waveStats(w) {
  if (!w || !w.rows || !w.rows.length) return null;
  const origin = w.origin, orig = w.rows.find(r => r[1] === 1);
  const H = orig ? orig[4] : 2;                       // hops left as the origin sent it
  const depth = {}; depth[origin] = 0;
  const firstAt = {};
  // each client's first copy (dissemination log): its hops left tells how many hops it took
  for (const r of w.rows) if (r[1] === 0 && r[6] === 0 && depth[r[0]] == null) { depth[r[0]] = H - r[4] + 1; firstAt[r[0]] = r[8]; }
  // who passed it on to whom (peer-call log, the senders' side): the parent is the sender one
  // hop closer to the origin; any other copy to the same client was a repeat
  const sent = (w.fwd || []).filter(f => f[3] === 0);
  const parent = {}, extra = [];
  for (const f of sent) {
    const [from, to] = f;
    if (parent[to] == null && depth[to] != null && depth[from] === depth[to] - 1) parent[to] = from;
    else extra.push(f);
  }
  const reachedSet = new Set(Object.keys(firstAt).map(Number));
  const others = (w.members || []).filter(m => m !== origin);
  const reached = others.filter(m => reachedSet.has(m)).length;
  const t0 = orig ? orig[8] : Math.min(...w.rows.map(r => r[8]));
  const tEnd = Math.max(t0, ...Object.values(firstAt));
  return { origin, depth, parent, extra, firstAt, others, reached, coverage: others.length ? 100 * reached / others.length : 0,
           depthMax: Math.max(0, ...Object.values(depth)), copies: sent.length,
           dups: (w.fwd || []).filter(f => f[3] === 1).length || extra.length, ms: tEnd - t0 };
}

function stopWave() { if (ST.waveTimer) { clearInterval(ST.waveTimer); ST.waveTimer = null; } }

function renderWave(snap) {
  const st = storyOf(snap), w = st.wave, svg = $("#st-svg");
  const sid = STEPS[ST.cur].id, rec = stepRec(snap, sid);
  if (!w || !w.rows || !w.rows.length || (rec && w.t < rec.t)) {
    stopWave(); ST.waveSig = "";
    svg.innerHTML = `<text x="500" y="320" class="st-big" text-anchor="middle">${rec && rec.status === "running" ? "the message is spreading…" : "Press “" + esc(STEPS[ST.cur].button) + "”"}</text>`;
    $("#st-caption").innerHTML = "";
    return;
  }
  const sig = sid + ":" + w.id + ":" + w.rows.length + ":" + (w.fwd || []).length + ":" + (w.members || []).length;
  if (sig === ST.waveSig) return;           // keep the animation running
  // wait until the copies stop arriving (a second without new rows) before replaying
  if (ST.pendingSig !== sig) { ST.pendingSig = sig; ST.pendingAt = Date.now(); if (!ST.replayAsked) { if (!ST.waveSig) waitText(svg); return; } }
  if (!ST.replayAsked && Date.now() - ST.pendingAt < 900) return;
  ST.replayAsked = false;
  ST.waveSig = sig;
  const W = waveStats(w);
  const cx = 500, cy = 330, R = [0, 120, 205, 278];
  const ang = {}; ang[W.origin] = 0;
  const byDepth = {};
  for (const [c, dd] of Object.entries(W.depth)) if (+c !== W.origin) (byDepth[dd] = byDepth[dd] || []).push(+c);
  const par = c => W.parent[c] != null ? W.parent[c] : W.origin;
  const place = {}; place[W.origin] = [cx, cy];
  const delay = {}; delay[W.origin] = 0;
  const STEP = 1100;
  Object.keys(byDepth).sort().forEach(dd => {
    const list = byDepth[dd].sort((a, b) => (ang[par(a)] || 0) - (ang[par(b)] || 0) || (W.firstAt[a] - W.firstAt[b]));
    list.forEach((c, i) => {
      const a = -Math.PI / 2 + (2 * Math.PI * (i + 0.5)) / list.length;
      ang[c] = a; const r = R[Math.min(+dd, 3)];
      place[c] = [cx + r * Math.cos(a) * 1.45, cy + r * Math.sin(a) * 0.92];
      delay[c] = (+dd - 1) * STEP + 250 + (i / Math.max(1, list.length)) * 500;
    });
  });
  const missed = W.others.filter(m => !(m in W.firstAt));
  missed.forEach((c, i) => { const a = (2 * Math.PI * (i + 0.25)) / Math.max(1, missed.length); place[c] = [cx + 300 * Math.cos(a) * 1.4, cy + 290 * Math.sin(a) * 0.95]; });
  const nameOf = id => IDS[id] ? PEOPLE[IDS[id]].label : null;
  let g = `<defs><filter id="glow2"><feGaussianBlur stdDeviation="4" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter></defs>`;
  for (let d = 1; d <= 3; d++) g += `<ellipse cx="${cx}" cy="${cy}" rx="${R[d] * 1.45}" ry="${R[d] * 0.92}" class="st-hopring"/><text x="${cx + R[d] * 1.45 - 6}" y="${cy - 6}" class="st-small" text-anchor="end">hop ${d}</text>`;
  W.extra.forEach(([from, to]) => {
    if (!place[from] || !place[to]) return;
    const [x1, y1] = place[from], [x2, y2] = place[to], t = Math.max(delay[to] || 0, delay[from] || 0) + 450;
    g += `<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" class="st-dup" style="animation-delay:${t}ms"/>`;
  });
  for (const [c, from] of Object.entries(W.parent)) {
    if (!place[c] || !place[from]) continue;
    const [x1, y1] = place[from], [x2, y2] = place[c], len = Math.hypot(x2 - x1, y2 - y1);
    g += `<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" class="st-edge" style="stroke-dasharray:${len};stroke-dashoffset:${len};animation-delay:${delay[c] - 350}ms"/>`;
  }
  const all = new Set([W.origin, ...W.others, ...Object.keys(W.firstAt).map(Number)]);
  for (const c of all) {
    if (!place[c]) continue;
    const [x, y] = place[c], nm = nameOf(c), isO = c === W.origin, hit = c in W.firstAt;
    const col = nm ? PEOPLE[IDS[c]].col : "#60a5fa";
    g += `<g class="st-wnode ${hit || isO ? "hit" : "miss"}" style="animation-delay:${isO ? 0 : hit ? delay[c] : 0}ms">`
      + `<circle cx="${x}" cy="${y}" r="${nm ? 17 : 9}" fill="${hit || isO ? col : "#33415a"}" ${isO ? 'filter="url(#glow2)"' : ""}/>`
      + (nm ? `<text x="${x}" y="${y + 33}" class="st-name">${esc(nm)}</text><text x="${x}" y="${y + 5}" class="st-letter sm">${esc(nm[0])}</text>` : "")
      + `</g>`;
  }
  g += `<text x="${cx}" y="${cy - 30}" class="st-small" text-anchor="middle">origin</text>`;
  missed.forEach(c => { const [x, y] = place[c]; g += `<text x="${x}" y="${y + 24}" class="st-small" text-anchor="middle">not reached</text>`; });
  svg.innerHTML = g;
  stopWave();
  const t0 = Date.now(), total = Math.max(0, W.depthMax - 1) * STEP + 1500;
  const order = Object.keys(W.firstAt).map(c => delay[c] || 0).sort((a, b) => a - b);
  const pre = sid === "pipeline" ? `<div class="st-pcap"><span class="pn">6</span><div>The shelter tells its zone: a summary of the incident goes <b>straight to the clients subscribed to the zone</b>, and each passes it on to up to 3 others, at most 3 hops. The cloud does not carry it.</div></div>` : "";
  const tick = () => {
    const elp = Date.now() - t0, n = order.filter(x => x <= elp).length, done = elp >= total;
    const reachedNow = done ? W.reached : Math.min(W.reached, n);
    setHTML($("#st-caption"), pre + `<div class="st-stats">`
      + `<div><b>${reachedNow}<small>/${W.others.length}</small></b><span>clients in zone ${esc((w.zone || []).join(","))} reached</span></div>`
      + `<div><b>${done ? W.coverage.toFixed(0) : (100 * reachedNow / Math.max(1, W.others.length)).toFixed(0)}%</b><span>coverage</span></div>`
      + `<div><b>${done ? W.depthMax : Math.min(W.depthMax, 1 + Math.floor(elp / STEP))}</b><span>hops (limit 3)</span></div>`
      + `<div><b>${done ? W.copies : "…"}</b><span>copies sent</span></div>`
      + `<div><b>${done ? W.dups : "…"}</b><span>repeats dropped</span></div>`
      + `<div><b>${done ? W.ms + " ms" : "…"}</b><span>to reach them all (real time)</span></div></div>`
      + `<div class="muted small">Replayed slowly: about 1 s per hop on screen. Measured from every client's own log, on the 3 client PCs.</div>`);
    if (done) stopWave();
  };
  tick(); ST.waveTimer = setInterval(tick, 120);
}
function waitText(svg) { svg.innerHTML = `<text x="500" y="320" class="st-big" text-anchor="middle">collecting every copy from the 3 client PCs…</text>`; }

/* ---------------------------------------------------------------- scenario 9: scale */
// Measured in the lab (mean of 2-3 runs per point): the rerun and the Dec 5 runs (300 and 600
// clients). Discovery = the directory query a client makes; coverage = the share of a zone's
// other clients an incident summary reached.
const LAB = { clients: [100, 200, 300, 400, 500, 600],
              p50: [0.84, 0.87, 1.17, 1.71, 3.55, 11.20], p95: [1.34, 1.76, 3.96, 6.70, 13.76, 39.64],
              cpu: [3.91, 6.43, 9.96, 11.97, 20.52, 40.18] };
function renderScale(snap) {
  const k = snap.p2.kpi, svg = $("#st-svg");
  const X0 = 90, X1 = 560, Y0 = 540, Y1 = 150, xs = c => X0 + (c - 100) / 500 * (X1 - X0), ys = v => Y0 - v / 40 * (Y0 - Y1);
  const line = vals => vals.map((v, i) => `${i ? "L" : "M"}${xs(LAB.clients[i])} ${ys(v)}`).join(" ");
  let g = `<text x="${X0 - 40}" y="110" class="st-h">MEASURED IN THE LAB · discovery query latency (ms)</text>`;
  for (let v = 0; v <= 40; v += 10) g += `<line x1="${X0}" x2="${X1}" y1="${ys(v)}" y2="${ys(v)}" class="st-grid"/><text x="${X0 - 10}" y="${ys(v) + 4}" class="st-small" text-anchor="end">${v}</text>`;
  LAB.clients.forEach((c, i) => { g += `<text x="${xs(c)}" y="${Y0 + 22}" class="st-small" text-anchor="middle">${c}</text><text x="${xs(c)}" y="${Y0 + 40}" class="st-small dim" text-anchor="middle">CPU ${LAB.cpu[i].toFixed(0)}%</text>`; });
  g += `<text x="${(X0 + X1) / 2}" y="${Y0 + 66}" class="st-small" text-anchor="middle">clients registered (node CPU below)</text>`;
  g += `<path d="${line(LAB.p95)}" class="st-ln p95"/><path d="${line(LAB.p50)}" class="st-ln p50"/>`;
  LAB.clients.forEach((c, i) => { g += `<circle cx="${xs(c)}" cy="${ys(LAB.p95[i])}" r="5" class="st-pt p95"/><circle cx="${xs(c)}" cy="${ys(LAB.p50[i])}" r="5" class="st-pt p50"/>`; });
  g += `<text x="${xs(600) - 10}" y="${ys(39.64) + 4}" class="st-small" text-anchor="end">p95 39.6 ms</text><text x="${xs(600) - 10}" y="${ys(11.2) + 4}" class="st-small" text-anchor="end">p50 11.2 ms</text>`;
  g += `<line x1="${xs(300)}" y1="${ys(3.96) - 8}" x2="${xs(300)}" y2="${ys(10) + 6}" class="st-grid"/><text x="${xs(300)}" y="${ys(10)}" class="st-small hl" text-anchor="middle">300 clients: p50 1.2 · p95 4.0 ms</text>`;
  g += `<line x1="${X1 - 120}" x2="${X1 - 100}" y1="170" y2="170" class="st-ln p95"/><text x="${X1 - 94}" y="174" class="st-small">p95</text><line x1="${X1 - 60}" x2="${X1 - 40}" y1="170" y2="170" class="st-ln p50"/><text x="${X1 - 34}" y="174" class="st-small">p50</text>`;
  // right: live tiles and the coverage result
  const tile = (x, y, big, small, cls) => `<rect x="${x}" y="${y}" width="330" height="96" rx="16" class="st-tile ${cls || ""}"/><text x="${x + 20}" y="${y + 52}" class="st-tbig">${esc(big)}</text><text x="${x + 20}" y="${y + 78}" class="st-small">${esc(small)}</text>`;
  const ent = Object.values(k.entries || {}).filter(v => v != null);
  g += `<text x="630" y="110" class="st-h">LIVE NOW · this run</text>`;
  g += tile(630, 130, ent.length ? ent.join(" / ") : "-", "entries in each directory copy" + (k.agree ? " · identical ✓" : ""), "ok");
  g += tile(630, 240, k.query_p50 == null ? "-" : k.query_p50.toFixed(1) + " ms", "discovery query p50 (last 30 s)");
  g += `<text x="630" y="380" class="st-h">MEASURED IN THE LAB · gossip</text>`;
  g += tile(630, 400, "98.2%", "of a zone reached by an update, at 300 and at 600 clients");
  g += `<text x="630" y="540" class="st-small">Lab: mean of 2–3 runs per point, 3 node PCs and</text><text x="630" y="558" class="st-small">3 client PCs, 100–600 simulated clients.</text>`;
  svg.innerHTML = g;
  setHTML($("#st-caption"), `<span class="muted">Left: measured in the lab. Discovery stays near 1 ms up to 300 clients and grows past 400 as the node CPU rises (10% at 300, 40% at 600). Right: live from this run.</span>`);
}

/* ---------------------------------------------------------------- Play all */
// Runs every step in order by itself: shows the step, presses its button (the scene only if it is
// not ready yet), waits for it to finish, leaves it on screen long enough to be read, then moves on.
// Any click on a step, ← / → or P stops it.
const DWELL = { prepare: 7000, pipeline: PSTAGES.length * 3200 + 7000, resolve: 8000, discover: 9000,
                lend: 9000, gossip: 11000, offline: 10000, claim: 12000, scale: 14000 };
const AUTO = { on: false, timer: null, i: 0, phase: "", started: 0, doneAt: 0 };
function toggleAuto() { if (AUTO.on) stopAutoAll(); else startAutoAll(); }
function stopAutoAll() {
  if (!AUTO.on) return;
  AUTO.on = false; clearInterval(AUTO.timer); AUTO.timer = null;
  $("#st-auto-btn").textContent = "▶ Play all"; $("#st-auto-btn").classList.remove("on");
}
function startAutoAll() {
  AUTO.on = true; AUTO.i = ST.cur; AUTO.phase = "show";
  $("#st-auto-btn").classList.add("on");
  autoTick(); AUTO.timer = setInterval(autoTick, 400);
}
function autoTick() {
  if (!AUTO.on || !S.snap) return;
  const s = STEPS[AUTO.i], st = storyOf(S.snap), rec = stepRec(S.snap, s.id), now = Date.now();
  if (AUTO.phase === "show") {
    if (ST.cur !== AUTO.i) goStep(AUTO.i);
    if (st.busy) { label(`waiting for “${st.busy}”`); return; }
    // the scene is only set up once: if it is ready, just show it
    const ready = s.id === "prepare" && rec && rec.status === "ok" && checksPass(S.snap, s);
    if (ready) { AUTO.phase = "dwell"; AUTO.doneAt = now; return; }
    AUTO.started = now; AUTO.phase = "run";
    runAction("p2_story", { step: s.id, clients: +($("#st-crowd").value || 100), owner_pct: +($("#st-owners").value || 30) }, $("#st-go"));
    return;
  }
  if (AUTO.phase === "run") {
    const fresh = rec && rec.t >= AUTO.started - 3000;
    if (!fresh || rec.status === "running" || st.busy) { label(`running ${s.short}…`); return; }
    if (rec.status !== "ok") { stopAutoAll(); toast && toast("Play all stopped", `“${s.short}”: ${rec.note || "problem"}`, "fail"); return; }
    AUTO.phase = "dwell"; AUTO.doneAt = now;
    return;
  }
  if (AUTO.phase === "dwell") {
    const left = DWELL[s.id] - (now - AUTO.doneAt);
    if (left > 0) { label(AUTO.i < STEPS.length - 1 ? `next: ${STEPS[AUTO.i + 1].short} in ${Math.ceil(left / 1000)} s` : `finishing in ${Math.ceil(left / 1000)} s`); return; }
    if (AUTO.i >= STEPS.length - 1) { stopAutoAll(); return; }
    AUTO.i += 1; AUTO.phase = "show";
  }
}
function checksPass(snap, s) { try { return s.checks(snap).every(c => c[1]); } catch (e) { return false; } }
function label(t) { $("#st-auto-btn").textContent = "■ Stop · " + t; }
