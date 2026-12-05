"use strict";
// Phase 2 Story tab: a short guided demo of what the clients do for each other. Drawn from
// snap.p2 (demo/phase2.py) and snap.p2.story (demo/story.py); each step's button runs
// the action p2_story {step}. Needs app.js ($, $$, esc, runAction, S, nodes, hhmmss).

const ST = { cur: 0, notes: false, waveSig: "", waveAt: 0, waveTimer: null, built: false };
const PEOPLE = {
  hospital: { col: "#f87171", letter: "H", label: "Hospital", owns: "ambulance" },
  clinic: { col: "#a78bfa", letter: "C", label: "Clinic", owns: "ambulance" },
  "fire-station": { col: "#fbbf24", letter: "F", label: "Fire station", owns: "fire truck" },
  shelter: { col: "#34d399", letter: "S", label: "Shelter", owns: "nothing" },
};
const nice = n => (PEOPLE[n] || {}).label || n;

function storyOf(snap) { return (snap.p2 && snap.p2.story) || { steps: {} }; }
function stepRec(snap, id) { return storyOf(snap).steps[id] || null; }
function peerOf(snap, n) { return (snap.p2 && snap.p2.peers && snap.p2.peers[n]) || null; }
function online(snap, n) { const p = peerOf(snap, n); return !!p && p.state === "online"; }
function lentBy(snap, n) { const p = peerOf(snap, n); return p ? Object.entries(p.lent || {}) : []; }
function heldBy(snap, n) { const p = peerOf(snap, n); return p ? Object.entries(p.held || {}).filter(([, h]) => h.left == null || h.left > 0) : []; }
function sinceStep(snap, id) { const r = stepRec(snap, id); return r ? r.t : Infinity; }
function evSince(snap, id) { const t0 = sinceStep(snap, id); return ((snap.p2 || {}).events || []).filter(e => e.t >= t0); }

const STEPS = [
  { id: "prepare", short: "The scene", title: "The scene: a city after a disaster",
    explain: "A 5 × 5 grid of city zones. <b>@@crowd@@ simulated responders</b> have registered with the cloud directory, spread over the city. Four named organisations join them: a <b>hospital</b> and a <b>clinic</b> that each own an ambulance, a <b>fire station</b> with a fire truck, and a <b>shelter</b> that owns nothing.",
    say: "Run this before the demo starts (under a minute). Three PCs are the cloud, three PCs run the crowd and the four named clients. Point at the three directory copies: same number of entries, same digest.",
    button: "Prepare the scene", wait: "starting the crowd, then the named clients…",
    checks: snap => {
      const n = nodes(snap).filter(m => m.state === "online").length, st = storyOf(snap), k = snap.p2.kpi;
      return [["3 cloud nodes online", n === 3, n + "/3"],
              ["simulated responders registered", st.crowd && st.sim_clients >= st.crowd * 0.97, `${st.sim_clients || 0}/${st.crowd || "-"}`],
              ["4 named organisations online", Object.keys(PEOPLE).every(x => online(snap, x)), Object.keys(PEOPLE).filter(x => online(snap, x)).length + "/4"],
              ["the 3 directory copies are identical", !!k.agree, k.agree ? "identical" : "not yet"]];
    } },
  { id: "discover", short: "Discover", title: "1 · Who has an ambulance near me?",
    explain: "The shelter needs an ambulance. It asks the <b>cloud directory</b>: who owns one, and where? <b>Any of the three cloud nodes</b> can answer, from its own copy of the directory. The three copies are kept identical, so it does not matter which one answers.",
    say: "Press the button. Point at the node that answered and at the two owners found (hospital and clinic). The cloud only tells who has what: it does not hand out the ambulance.",
    button: "Shelter: find an ambulance", wait: "asking the directory…",
    checks: snap => {
      const f = storyOf(snap).found, fresh = f && f.t >= sinceStep(snap, "discover");
      return [["a cloud node answered", !!fresh, fresh ? "node " + f.answered_by : "-"],
              ["ambulance owners found", !!fresh && f.hits.length >= 2, fresh ? f.hits.map(h => nice(h.name)).join(", ") : "-"],
              ["directory copies identical", !!snap.p2.kpi.agree, snap.p2.kpi.agree ? "yes" : "not yet"]];
    } },
  { id: "lend", short: "Borrow", title: "2 · Borrow it, peer to peer",
    explain: "The fire station needs an ambulance too. It calls the hospital <b>directly</b>: no server in the middle. The hospital, as the owner, decides, and grants a <b>lease</b>: the ambulance is the fire station's for 20 seconds. After that it goes back to the hospital, unless the lease is renewed.",
    say: "The cloud was asked once, for the directory lookup. The request and the lease went between the two clients only. Watch the countdown on the green link.",
    button: "Fire station: borrow an ambulance", wait: "asking the owner…",
    checks: snap => {
      const l = storyOf(snap).lend, fresh = l && l.t >= sinceStep(snap, "lend");
      const lent = lentBy(snap, "hospital").concat(lentBy(snap, "clinic"));
      return [["an owner granted a lease", !!fresh, fresh ? `${nice(l.owner)} → Fire station` : "-"],
              ["lease version", !!fresh, fresh ? l.v : "-"],
              ["both sides hold the same lease", !!fresh && lent.some(([id]) => id === l.lease), fresh && lent.some(([id]) => id === l.lease) ? "yes" : "ended"]];
    } },
  { id: "gossip", short: "Spread the word", title: "3 · Spread the word, client to client",
    explain: "The fire station reports a fire to <b>the other clients in its zone</b>. The cloud does not broadcast it: the fire station sends it straight to the clients subscribed to its zone, and each one passes it on to <b>up to 3 others</b>, for <b>at most 3 hops</b>, so clients the fire station does not know get it too. A copy that arrives twice is dropped. It is best effort: in our 300-client test runs it reached <b>98%</b> of a zone on average.",
    say: "Press the button, then Replay (R) to show it again. Rings are hops. Purple lines: who passed it to whom, from the senders' own logs. Red dashes: repeats that were dropped. Grey: clients this message did not reach (it is best effort; 98% on average in the tests).",
    button: "Fire station: report a fire", wait: "collecting every copy from the 3 client PCs…",
    checks: snap => {
      const w = waveStats(storyOf(snap).wave);
      return [["report spread through the zone", !!w && w.reached > 0, w ? `${w.reached}/${w.others.length} (${w.coverage.toFixed(0)}%)` : "-"],
              ["at most 3 hops", !!w && w.depthMax <= 3, w ? w.depthMax + " hops" : "-"],
              ["every repeat dropped", !!w, w ? `${w.dups} dropped` : "-"]];
    } },
  { id: "claim", short: "Same ambulance", title: "4 · Two claims on one ambulance",
    explain: "The shelter and the fire station ask the hospital for its one ambulance <b>at the same moment</b>. The owner serves <b>first come, first served</b>: one gets the lease, the other is told <b>busy</b> and moves on to the clinic's ambulance. There are never two leases on one ambulance.",
    say: "Point at the red 'busy' answer and at the two green links afterwards: one from the hospital, one from the clinic.",
    button: "Both claim the hospital's ambulance", wait: "both asking at once…",
    checks: snap => {
      const evs = evSince(snap, "claim"), busy = evs.filter(e => e.kind === "busy");
      const hosp = lentBy(snap, "hospital"), c = storyOf(snap).claim, fresh = c && c.t >= sinceStep(snap, "claim");
      return [["one claim refused: busy", busy.length > 0, busy.length ? "refused" : "-"],
              ["both were served", !!fresh && Object.values(c.held).every(Boolean), fresh ? Object.entries(c.held).map(([n, h]) => `${nice(n)}: ${h ? nice(h.owner) : "none"}`).join(" · ") : "-"],
              ["never two leases on one ambulance", hosp.length <= 1, `${hosp.length} lease(s) on the hospital's`]];
    } },
  { id: "offline", short: "Offline", title: "5 · Lost connection, then back",
    explain: "The ambulance's holder <b>loses its connection</b> but keeps working: offline, it logs that it sent the ambulance to an incident. Its lease <b>runs out</b> at the hospital, which lends the ambulance to the client still waiting for one. When the holder <b>reconnects</b>, it checks everything it did offline. The clash is <b>flagged for review</b> (IN_RECONCILIATION) and the current state is kept, not silently overwritten.",
    say: "This takes about 30 seconds. Narrate the phases shown on the stage: offline, lease expired, reassigned, reconnected and checked.",
    button: "Cut the holder off", wait: "offline, waiting for the lease to run out…",
    checks: snap => {
      const o = storyOf(snap).offline, fresh = o && o.t >= sinceStep(snap, "offline");
      const ph = fresh ? o.phase : "";
      const order = ["offline", "expired", "reassigned", "reconciled"];
      const at = order.indexOf(ph);
      return [["the holder went offline", !!fresh, fresh ? nice(o.holder) : "-"],
              ["its lease expired at the owner", at >= 1, at >= 1 ? "expired" : "-"],
              ["the ambulance went to the waiting client", at >= 2, at >= 2 ? nice(o.other) : "-"],
              ["clash flagged on reconnect", ph === "reconciled" && (o.checks || []).some(t => t.includes("IN_RECONCILIATION")), ph === "reconciled" ? "IN_RECONCILIATION" : "-"]];
    } },
];

/* ---------------------------------------------------------------- layout */
function buildStory() {
  $("#st-steps").innerHTML = STEPS.map((s, i) => `<li data-i="${i}"><span class="n">${i || "★"}</span>${esc(s.short)}</li>`).join("");
  $$("#st-steps li").forEach(li => li.addEventListener("click", () => goStep(+li.dataset.i)));
  $("#st-notes-btn").addEventListener("click", () => toggleNotes());
  $("#st-full-btn").addEventListener("click", () => toggleFull());
  $("#st-replay").addEventListener("click", () => { ST.waveSig = ""; ST.replayAsked = true; if (S.snap) renderStory(S.snap); });
  document.addEventListener("keydown", e => {
    if (S.view !== "story" || /INPUT|TEXTAREA|SELECT/.test(e.target.tagName)) return;
    if (e.key === "ArrowRight" || e.key === "PageDown") { goStep(Math.min(STEPS.length - 1, ST.cur + 1)); e.preventDefault(); }
    else if (e.key === "ArrowLeft" || e.key === "PageUp") { goStep(Math.max(0, ST.cur - 1)); e.preventDefault(); }
    else if (e.key === "Enter" || e.key === " ") { $("#st-go").click(); e.preventDefault(); }
    else if (e.key === "n" || e.key === "N") toggleNotes();
    else if (e.key === "f" || e.key === "F") toggleFull();
    else if (e.key === "r" || e.key === "R") $("#st-replay").click();
  });
  $("#st-go").addEventListener("click", e => runAction("p2_story", { step: STEPS[ST.cur].id, clients: +($("#st-crowd").value || 100) }, e.target));
  if (/[?&]still/.test(location.search)) document.body.classList.add("st-still");
  ST.built = true;
  const m = location.search.match(/[?&]step=(\d)/);   // ?step=3#story opens a step directly
  goStep(m ? Math.min(STEPS.length - 1, +m[1]) : 0);
}
function goStep(i) { ST.cur = i; ST.waveSig = ""; if (S.snap) renderStory(S.snap); }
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
  $$("#st-steps li").forEach((li, i) => {
    const r = stepRec(snap, STEPS[i].id);
    li.className = (i === ST.cur ? "cur " : "") + (r ? r.status : "");
  });
  const busy = st.busy;
  $("#st-num").textContent = ST.cur ? "Step " + ST.cur + " of " + (STEPS.length - 1) : "Before we start";
  $("#st-title").textContent = s.title;
  $("#st-explain").innerHTML = s.explain.replace("@@crowd@@", st.sim_clients || st.crowd || 300);
  $("#st-notes-box").innerHTML = `<b>Say:</b> ${esc(s.say)}`;
  const go = $("#st-go");
  go.textContent = rec && rec.status === "ok" ? "↻ Run again" : "▶ " + s.button;
  go.disabled = !!busy;
  $("#st-crowd-wrap").classList.toggle("hidden", s.id !== "prepare");
  $("#st-replay").classList.toggle("hidden", s.id !== "gossip");
  $("#st-state").innerHTML = busy === s.id ? `<span class="chip run">running</span> ${esc(s.wait)}`
    : busy ? `<span class="chip run">busy</span> running "${esc(busy)}"`
    : rec ? `<span class="chip ${rec.status === "ok" ? "ok" : "fail"}">${rec.status === "ok" ? "done" : "problem"}</span> ${esc(rec.note || "")}`
    : `<span class="muted">Press the button (or Enter). ← → move between steps.</span>`;
  let checks = [];
  try { checks = s.checks(snap); } catch (e) { checks = []; }
  $("#st-checks").innerHTML = checks.map(([label, ok, val]) => `<li class="${ok ? "pass" : ""}">${esc(label)}<span class="val">${esc(val)}</span></li>`).join("");
  renderFeed(snap, s);
  if (s.id === "gossip") renderWave(snap);
  else { stopWave(); renderCity(snap, s); }
}

function renderFeed(snap, s) {
  const t0 = sinceStep(snap, s.id);
  const evs = ((snap.p2 || {}).events || []).filter(e => e.t >= t0 && e.kind !== "info").slice(-9).reverse();
  const col = { grant: "var(--ok)", lend: "var(--ok)", renew: "var(--ok)", busy: "var(--bad)", conflict: "var(--bad)", offline: "var(--warn)",
                expire: "var(--warn)", note: "var(--warn)", summary: "#c084fc", query: "var(--info)", ready: "var(--info)", check: "var(--info)" };
  const sig = s.id + ":" + evs.map(e => e.t + e.text).join("|");
  if (sig === ST.feedSig) return;
  ST.feedSig = sig;
  $("#st-feed").innerHTML = evs.length ? evs.map(e => `<div class="sf"><time>${hhmmss(e.t)}</time><i style="background:${col[e.kind] || "var(--dim)"}"></i><span>${esc(friendly(e.text))}</span></div>`).join("")
    : `<div class="muted">Nothing yet for this step.</div>`;
}
const IDS = { 10001: "Hospital", 10002: "Clinic", 10003: "Fire station", 10004: "Shelter" };
function friendly(t) {
  for (const [k, v] of Object.entries(PEOPLE)) t = t.split(k).join(v.label);
  return t.replace(/\b(?:client )?(1000[1-4])\b/g, (m, id) => IDS[id])
    .replace(/\b([0-9a-f]{8})-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}\b/g, "$1")
    .replace(/; tried [^)]*\)/, ")").replace(/, \d+ ms\)/, ")");
}

/* ---------------------------------------------------------------- the city */
const G = { W: 1000, H: 640, left: 40, top: 168, cw: 184, ch: 92 };
function cellXY(x, y) { return [G.left + x * G.cw, G.top + y * G.ch]; }
function hash(i) { let h = (i * 2654435761) >>> 0; h ^= h >>> 15; return (h % 10000) / 10000; }

function peoplePos(snap) {
  const pos = {}, slots = {};
  const offs = [[-46, 4], [46, 4], [0, 26], [0, -22]];
  for (const n of Object.keys(PEOPLE)) {
    const pe = peerOf(snap, n), c = (snap.p2.clients || {})[n];
    const z = (pe && pe.zone) || (c && c.zone) || [0, 0];
    const k = z.join(","), i = (slots[k] = (slots[k] || 0) + 1) - 1;
    const [x, y] = cellXY(z[0], z[1]);
    pos[n] = [x + G.cw / 2 + offs[i % 4][0], y + G.ch / 2 + offs[i % 4][1]];
  }
  return pos;
}

function renderCity(snap, s) {
  const svg = $("#st-svg"), st = storyOf(snap), now = snap.now;
  const pos = peoplePos(snap);
  let g = `<defs><filter id="glow"><feGaussianBlur stdDeviation="3.5" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter></defs>`;
  // the cloud: three directory copies
  const ns = nodes(snap), d = snap.p2.kpi.digests || {}, agree = snap.p2.kpi.agree;
  g += `<rect x="190" y="14" width="620" height="120" rx="22" class="st-cloud"/>`
    + `<text x="210" y="40" class="st-h">CLOUD · directory (who is where, who owns what)</text>`
    + `<text x="790" y="40" class="st-h ${agree ? "ok" : "warn"}" text-anchor="end">${agree ? "3 copies identical ✓" : "copies converging…"}</text>`;
  const answered = st.found && st.found.t >= sinceStep(snap, "discover") && s.id === "discover" ? +st.found.answered_by : null;
  ns.forEach((m, i) => {
    const x = 330 + i * 170, y = 86, dd = d[m.id], on = m.state === "online";
    g += `<circle cx="${x}" cy="${y}" r="24" fill="${NODE_COL[m.id]}" fill-opacity="${on ? 0.9 : 0.25}" ${answered === m.id ? 'filter="url(#glow)" class="st-pulse"' : ""}/>`
      + `<text x="${x}" y="${y + 5}" class="st-node">N${m.id}</text>`
      + `<text x="${x + 34}" y="${y - 4}" class="st-small">${dd ? fmtInt(dd.entries) + " entries" : esc(m.state)}</text>`
      + `<text x="${x + 34}" y="${y + 12}" class="st-small mono">${dd ? esc(String(dd.digest).slice(0, 8)) : ""}</text>`;
  });
  // the grid and the crowd
  const zc = st.zone_counts || {};
  const hot = s.id === "gossip" ? (st.wave && st.wave.zone) : null;
  for (let x = 0; x < 5; x++) for (let y = 0; y < 5; y++) {
    const [cx, cy] = cellXY(x, y), n = zc[x + "," + y] || 0;
    g += `<rect x="${cx + 3}" y="${cy + 3}" width="${G.cw - 6}" height="${G.ch - 6}" rx="10" class="st-cell"/>`
      + `<text x="${cx + 12}" y="${cy + 20}" class="st-zone">zone ${x},${y}${n ? " · " + n : ""}</text>`;
    for (let i = 0; i < Math.min(n, 40); i++) {
      const k = x * 1000 + y * 100 + i;
      g += `<circle cx="${cx + 14 + hash(k) * (G.cw - 28)}" cy="${cy + 28 + hash(k + 7) * (G.ch - 38)}" r="2.6" class="st-dot"/>`;
    }
  }
  // links: every lease right now (owner → holder) with its time left
  for (const n of Object.keys(PEOPLE)) {
    for (const [id, l] of lentBy(snap, n)) {
      if (!pos[l.to]) continue;
      const [x1, y1] = pos[n], [x2, y2] = pos[l.to], mx = (x1 + x2) / 2, my = Math.min(y1, y2) - 70;
      const left = l.left == null ? "" : Math.ceil(l.left / 1000) + " s";
      g += `<path d="M${x1} ${y1} Q${mx} ${my} ${x2} ${y2}" class="st-lease" style="animation-delay:-${now % 1200}ms"/>`
        + `<rect x="${mx - 58}" y="${my + 12}" width="116" height="24" rx="12" class="st-tag ok"/>`
        + `<text x="${mx}" y="${my + 29}" class="st-tagt">lease · ${esc(left)}</text>`;
    }
  }
  // recent calls (last 4 s): requests, refusals, queries
  const pick = { busy: "bad", query: "info", grant: "ok", note: "warn" };
  ((snap.p2.events || []).filter(e => now - e.t < 4000 && pick[e.kind])).slice(-6).forEach((e, i) => {
    const a = e.from === "cloud" ? [500, 110] : pos[e.from], b = e.to === "cloud" ? [500, 110] : pos[e.to];
    if (!a || !b || e.from === e.to) return;
    const mx = (a[0] + b[0]) / 2, my = Math.min(a[1], b[1]) - 40 - i * 8;
    g += `<path d="M${a[0]} ${a[1]} Q${mx} ${my} ${b[0]} ${b[1]}" class="st-call ${pick[e.kind]}" style="opacity:${Math.max(0.2, 1 - (now - e.t) / 4000)}"/>`;
    if (e.kind === "busy") g += `<rect x="${mx - 34}" y="${my - 4}" width="68" height="22" rx="11" class="st-tag bad"/><text x="${mx}" y="${my + 11}" class="st-tagt">busy</text>`;
  });
  // the discover answer: owners ringed
  if (s.id === "discover" && answered != null) {
    for (const h of st.found.hits) if (pos[h.name]) g += `<circle cx="${pos[h.name][0]}" cy="${pos[h.name][1]}" r="34" class="st-ring"/>`;
    if (pos.shelter) g += `<path d="M${pos.shelter[0]} ${pos.shelter[1]} Q${(pos.shelter[0] + 330 + (answered - 1) * 170) / 2} 140 ${330 + (answered - 1) * 170} 110" class="st-call info"/>`;
  }
  // the named organisations
  for (const [n, p] of Object.entries(PEOPLE)) {
    const pe = peerOf(snap, n), [x, y] = pos[n], stt = pe ? pe.state : "not started";
    const off = stt === "offline", dead = !pe || !["online", "offline"].includes(stt);
    g += `<g class="st-person ${off ? "off" : ""} ${dead ? "dead" : ""}"><circle cx="${x}" cy="${y}" r="21" fill="${p.col}" ${off ? "" : 'filter="url(#glow)"'}/>`
      + `<text x="${x}" y="${y + 6}" class="st-letter">${p.letter}</text>`
      + `<text x="${x}" y="${y + 38}" class="st-name">${esc(p.label)}</text>`
      + (off ? `<rect x="${x - 34}" y="${y - 44}" width="68" height="20" rx="10" class="st-tag warn"/><text x="${x}" y="${y - 30}" class="st-tagt">offline</text>` : "")
      + `</g>`;
  }
  // the offline step's phases
  if (s.id === "offline" && st.offline && st.offline.t >= sinceStep(snap, "offline")) {
    const order = ["offline", "expired", "reassigned", "reconciled"], at = order.indexOf(st.offline.phase);
    const lab = ["holder offline", "lease expired", "ambulance reassigned", "back & checked"];
    lab.forEach((t, i) => {
      const x = 70 + i * 230, cls = i < at ? "ok" : i === at ? "cur" : "";
      g += `<text x="${x + 105}" y="${G.top - 12}" class="st-phase ${cls}" text-anchor="middle">${i + 1}. ${t}${i < at || (i === at && i === 3) ? " ✓" : ""}</text>`;
    });
  }
  svg.innerHTML = g;
  $("#st-caption").innerHTML = s.id === "prepare"
    ? `<span class="muted">Grey dots: simulated responders, by zone. Coloured: the four named organisations. Green arcs: leases (owner → holder).</span>`
    : "";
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
  const dmax = Math.max(0, ...Object.values(depth));
  return { origin, depth, parent, extra, firstAt, others, reached, coverage: others.length ? 100 * reached / others.length : 0,
           depthMax: dmax, depth_: dmax, copies: sent.length, dups: (w.fwd || []).filter(f => f[3] === 1).length || extra.length,
           ms: tEnd - t0, hasEdges: sent.length > 0 };
}

function stopWave() { if (ST.waveTimer) { clearInterval(ST.waveTimer); ST.waveTimer = null; } }

function renderWave(snap) {
  const st = storyOf(snap), w = st.wave, svg = $("#st-svg");
  const rec = stepRec(snap, "gossip");
  if (!w || !w.rows || !w.rows.length || (rec && w.t < rec.t)) {
    stopWave();
    svg.innerHTML = `<text x="500" y="320" class="st-big" text-anchor="middle">${rec && rec.status === "running" ? "the report is spreading…" : "Press “Fire station: report a fire”"}</text>`;
    $("#st-caption").innerHTML = "";
    return;
  }
  const sig = w.id + ":" + w.rows.length + ":" + (w.members || []).length;
  if (sig === ST.waveSig) return;           // keep the animation running
  // wait until the copies stop arriving (a second without new rows) before replaying
  if (ST.pendingSig !== sig) { ST.pendingSig = sig; ST.pendingAt = Date.now(); if (!ST.replayAsked) { if (!ST.waveSig) waitText(svg); return; } }
  if (!ST.replayAsked && Date.now() - ST.pendingAt < 900) return;
  ST.replayAsked = false;
  ST.waveSig = sig;
  const W = waveStats(w);
  const cx = 500, cy = 330, R = [0, 120, 205, 278, 300];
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
      const a = (dd == 1 ? -Math.PI / 2 : -Math.PI / 2) + (2 * Math.PI * (i + 0.5)) / list.length;
      ang[c] = a; const r = R[Math.min(+dd, 3)];
      place[c] = [cx + r * Math.cos(a) * 1.45, cy + r * Math.sin(a) * 0.92];
      delay[c] = (+dd - 1) * STEP + 250 + (i / Math.max(1, list.length)) * 500;
    });
  });
  const missed = W.others.filter(m => !(m in W.firstAt));
  missed.forEach((c, i) => { const a = (2 * Math.PI * (i + 0.25)) / Math.max(1, missed.length); place[c] = [cx + 330 * Math.cos(a) * 1.4, cy + 290 * Math.sin(a) * 0.95]; });
  const nameOf = id => { const n = (w.names || {})[String(id)]; return n ? (PEOPLE[n] || {}).label || n : null; };
  let g = `<defs><filter id="glow2"><feGaussianBlur stdDeviation="4" result="b"/><feMerge><feMergeNode in="b"/><feMergeNode in="SourceGraphic"/></feMerge></filter></defs>`;
  for (let d = 1; d <= 3; d++) g += `<ellipse cx="${cx}" cy="${cy}" rx="${R[d] * 1.45}" ry="${R[d] * 0.92}" class="st-hopring"/><text x="${cx + R[d] * 1.45 - 6}" y="${cy - 6}" class="st-small" text-anchor="end">hop ${d}</text>`;
  // repeats: copies to a client that already had the message (dropped on arrival)
  W.extra.forEach(([from, to]) => {
    if (!place[from] || !place[to]) return;
    const [x1, y1] = place[from], [x2, y2] = place[to], t = Math.max(delay[to] || 0, delay[from] || 0) + 450;
    g += `<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" class="st-dup" style="animation-delay:${t}ms"/>`;
  });
  // the tree of first copies (only edges the logs show)
  for (const [c, from] of Object.entries(W.parent)) {
    if (!place[c] || !place[from]) continue;
    const [x1, y1] = place[from], [x2, y2] = place[c], len = Math.hypot(x2 - x1, y2 - y1);
    g += `<line x1="${x1}" y1="${y1}" x2="${x2}" y2="${y2}" class="st-edge" style="stroke-dasharray:${len};stroke-dashoffset:${len};animation-delay:${delay[c] - 350}ms"/>`;
  }
  // clients
  const all = new Set([W.origin, ...W.others, ...Object.keys(W.firstAt).map(Number)]);
  for (const c of all) {
    if (!place[c]) continue;
    const [x, y] = place[c], nm = nameOf(c), isO = c === W.origin, hit = c in W.firstAt;
    const col = nm ? (PEOPLE[(w.names || {})[String(c)]] || {}).col : "#60a5fa";
    g += `<g class="st-wnode ${hit || isO ? "hit" : "miss"}" style="animation-delay:${isO ? 0 : hit ? delay[c] : 0}ms">`
      + `<circle cx="${x}" cy="${y}" r="${nm ? 17 : 9}" fill="${hit || isO ? col : "#33415a"}" ${isO ? 'filter="url(#glow2)"' : ""}/>`
      + (nm ? `<text x="${x}" y="${y + 33}" class="st-name">${esc(nm)}</text><text x="${x}" y="${y + 5}" class="st-letter sm">${esc(nm[0])}</text>` : "")
      + `</g>`;
  }
  g += `<text x="${cx}" y="${cy - 30}" class="st-small" text-anchor="middle">origin</text>`;
  missed.forEach(c => { const [x, y] = place[c]; g += `<text x="${x}" y="${y + 24}" class="st-small" text-anchor="middle">not reached</text>`; });
  svg.innerHTML = g;
  // the counters count up with the animation
  stopWave();
  const t0 = Date.now(), total = Math.max(0, W.depthMax - 1) * STEP + 1500;
  const order = Object.keys(W.firstAt).map(c => delay[c] || 0).sort((a, b) => a - b);
  const tick = () => {
    const el = Date.now() - t0, n = order.filter(x => x <= el).length, done = el >= total;
    const reachedNow = done ? W.reached : Math.min(W.reached, n);
    $("#st-caption").innerHTML = `<div class="st-stats">`
      + `<div><b>${reachedNow}<small>/${W.others.length}</small></b><span>clients in zone ${esc((w.zone || []).join(","))} reached</span></div>`
      + `<div><b>${done ? W.coverage.toFixed(0) : (100 * reachedNow / Math.max(1, W.others.length)).toFixed(0)}%</b><span>coverage</span></div>`
      + `<div><b>${done ? W.depthMax : Math.min(W.depthMax, 1 + Math.floor(el / STEP))}</b><span>hops (limit 3)</span></div>`
      + `<div><b>${done ? W.copies : "…"}</b><span>copies sent</span></div>`
      + `<div><b>${done ? W.dups : "…"}</b><span>repeats dropped</span></div>`
      + `<div><b>${done ? W.ms + " ms" : "…"}</b><span>to reach them all (real time)</span></div></div>`
      + `<div class="muted small">Replayed slowly: about 1 s per hop on screen. Measured from every client's own log, on the 3 client PCs. Grey: clients not reached.</div>`;
    if (done) stopWave();
  };
  tick(); ST.waveTimer = setInterval(tick, 120);
}
function waitText(svg) { svg.innerHTML = `<text x="500" y="320" class="st-big" text-anchor="middle">collecting every copy from the 3 client PCs…</text>`; }
