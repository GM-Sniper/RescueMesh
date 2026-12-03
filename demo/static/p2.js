"use strict";
// Peers (P2) and Experiments tabs. Drawn from snap.p2 (demo/phase2.py's P2State.snapshot).
// Needs app.js ($, $$, esc, runAction, toast, S, CONFIRM, PARAMS) and charts.js (Charts).

Object.assign(CONFIRM, {
  p2_storage_stop: "Stop SeaweedFS on all 3 node PCs? The nodes keep answering from their own copies; press Start storage to bring it back.",
  p2_queue_stop: "Stop the experiment queue? The running simulator is stopped and that run is not collected.",
  p2_peers_stop: "Quit all named clients (each sends Deregister)?",
});
Object.assign(PARAMS, {
  p2_clockcheck: () => ({ run_id: ($("#p2-run") || {}).value || "clock", tag: "now" }),
  p2_storage_stop: () => ({ run_id: curRun() }),
  p2_storage_start: () => ({ run_id: curRun() }),
});
function curRun() { const e = S.snap && S.snap.p2 && S.snap.p2.exp; if (e && e.status === "running") { const r = e.runs[e.current]; return r && r.run_id; } return ""; }

const P2 = { cards: "", presetsBuilt: false };
const TYPES = ["ambulance", "fire_truck", "rescue_team", "supply_truck"];
const KIND_COL = { grant: "#34d399", lend: "#34d399", busy: "#f87171", summary: "#c084fc", note: "#fb923c", query: "#60a5fa", ready: "#60a5fa", move: "#60a5fa", release: "#94a3b8", renew: "#34d399", expire: "#fbbf24", conflict: "#f87171" };

function renderP2(snap, view) {
  const p = snap.p2; if (!p) return;
  const e = p.exp;
  const badge = $("#exp-badge");
  if (badge) badge.textContent = e && e.status === "running" ? `${e.current + 1}/${e.runs.length}` : "";
  if (view === "p2") { p2Kpis(p); p2Map(snap, p); p2Cards(p); p2Leases(p); p2Charts(p); p2Events(p); p2DirCheck(snap, p); }
  if (view === "exp") renderExp(p);
}

// ---------------------------------------------------------------- KPIs
function p2Kpis(p) {
  const k = p.kpi, ent = k.entries || {};
  const tile = (label, val, sub, cls) => `<div class="kpi ${cls || ""}"><div class="k-label">${label}</div><div class="k-val">${val}</div><div class="k-sub">${sub || ""}</div></div>`;
  const ms = v => v == null ? "-" : (v >= 100 ? v.toFixed(0) : v.toFixed(1));
  $("#p2-kpis").innerHTML = [
    tile("Directory copies", `${[1, 2, 3].map(i => ent[i] == null ? "-" : ent[i]).join(" / ")}`, k.agree ? `<span style="color:var(--ok)">&#10003; all 3 identical</span>` : `<span style="color:var(--warn)">not all equal yet</span>`, k.agree ? "accent-ok" : "accent-warn"),
    tile("Discovery query", `${ms(k.query_p50)}<small> ms p50</small>`, `p99 ${ms(k.query_p99)} ms (last 30 s)`),
    tile("Peer calls", `${k.peer_ps}<small> /s</small>`, `silent ${k.silent_pct}% · p50 ${ms(k.peer_p50)} ms`),
    tile("Needs", `${fmtInt(k.needs)}`, k.granted_pct == null ? "simulator not running" : `${k.granted_pct}% granted · p50 ${ms(k.acq_p50)} ms`, "accent-ok"),
    tile("Duplicates", k.dup_pct == null ? "-" : `${k.dup_pct}<small>%</small>`, `${fmtInt(k.messages)} messages disseminated`),
    tile("Reconnects", fmtInt(k.reconnects), `kept ${fmtInt(k.kept)} · dropped ${fmtInt(k.dropped)} · notes ${fmtInt(k.notes)}`),
    tile("Conflicts", fmtInt(k.in_recon), "IN_RECONCILIATION (surfaced)", k.in_recon ? "accent-warn" : ""),
    tile("Client faults", fmtInt(k.faults), "disconnects + kills"),
  ].join("");
}

// ---------------------------------------------------------------- zone map
function p2Map(snap, p) {
  const svg = $("#zone-map"); if (!svg) return;
  const W = 760, top = 150, left = 70, cw = 126, ch = 76;
  const cells = {};
  const peers = Object.values(p.clients || {}).map(c => Object.assign({}, c, p.peers[c.name] || { state: "not started" }));
  const pos = {};
  peers.forEach(pe => {
    const z = (pe.zone || [0, 0]), key = z[0] + "," + z[1];
    const i = (cells[key] = (cells[key] || 0) + 1) - 1;
    pos[pe.name] = [left + z[0] * cw + 32 + (i % 2) * 58, top + z[1] * ch + 32 + Math.floor(i / 2) * 22];
  });
  const cloud = { x: W / 2, y: 62 };
  pos.cloud = [cloud.x, cloud.y + 36];
  let g = "";
  // grid
  for (let x = 0; x < 5; x++) for (let y = 0; y < 5; y++) {
    g += `<rect x="${left + x * cw}" y="${top + y * ch}" width="${cw - 4}" height="${ch - 4}" rx="8" class="zcell"/>`
      + `<text x="${left + x * cw + 6}" y="${top + y * ch + 13}" class="zlabel">(${x},${y})</text>`;
  }
  // cloud and nodes
  g += `<rect x="${cloud.x - 210}" y="${cloud.y - 46}" width="420" height="92" rx="16" class="zcloud"/>`
    + `<text x="${cloud.x - 198}" y="${cloud.y - 28}" class="zlabel">cloud: directory, notes, Phase 1 planner</text>`;
  nodes(snap).forEach((m, i) => {
    const x = cloud.x - 120 + i * 120, y = cloud.y + 6, d = (p.kpi.digests || {})[m.id];
    const col = m.state === "online" ? NODE_COL[m.id] : m.state === "muted" ? "#fb923c" : "#5b6b88";
    g += `<circle cx="${x}" cy="${y}" r="20" fill="${col}" fill-opacity="${m.state === "online" ? 0.9 : 0.35}"/><text x="${x}" y="${y + 5}" class="znode">N${m.id}</text>`
      + `<text x="${x}" y="${y + 36}" class="zsmall">${d ? d.entries + " clients · " + String(d.digest).slice(0, 6) : m.state}</text>`;
  });
  // arrows for recent events
  const now = snap.now;
  (p.events || []).filter(e => now - e.t < 3500 && e.from && e.to && pos[e.from] && pos[e.to] && e.from !== e.to).slice(-12).forEach((e, i) => {
    const [x1, y1] = pos[e.from], [x2, y2] = pos[e.to], mx = (x1 + x2) / 2, my = Math.min(y1, y2) - 40 - (i % 3) * 10;
    const col = KIND_COL[e.kind] || "#94a3b8", id = "ar" + e.t + i, fade = Math.max(0.15, 1 - (now - e.t) / 3500);
    g += `<path id="${id}" d="M${x1} ${y1} Q${mx} ${my} ${x2} ${y2}" fill="none" stroke="${col}" stroke-width="2.5" stroke-opacity="${fade}" ${e.kind === "summary" ? 'stroke-dasharray="6 4"' : ""}/>`
      + `<circle r="5" fill="${col}" opacity="${fade}"><animateMotion dur="0.9s" repeatCount="1" fill="freeze"><mpath href="#${id}"/></animateMotion></circle>`;
  });
  // peers
  peers.forEach(pe => {
    const [x, y] = pos[pe.name];
    const st = pe.state, col = st === "online" ? "#34d399" : st === "offline" ? "#fb923c" : st === "starting" ? "#60a5fa" : "#5b6b88";
    const held = Object.keys(pe.held || {}).length, lent = Object.keys(pe.lent || {}).length;
    g += `<g class="zpeer"><circle cx="${x}" cy="${y}" r="15" fill="#0b1220" stroke="${col}" stroke-width="3"/>`
      + `<text x="${x}" y="${y + 4}" class="zicon">${esc((pe.role || pe.name).slice(0, 1).toUpperCase())}</text>`
      + `<text x="${x}" y="${y + 29}" class="zname">${esc(pe.name)}</text>`
      + (held ? `<circle cx="${x + 13}" cy="${y - 12}" r="7" fill="#34d399"/><text x="${x + 13}" y="${y - 9}" class="zbadge">${held}</text>` : "")
      + (lent ? `<circle cx="${x - 13}" cy="${y - 12}" r="7" fill="#fbbf24"/><text x="${x - 13}" y="${y - 9}" class="zbadge">${lent}</text>` : "")
      + `<title>${esc(pe.name)} (${esc(pe.role || "")}), client ${pe.id}, ${st}${pe.epoch ? ", epoch " + pe.epoch : ""}; holds ${held}, lent ${lent}</title></g>`;
  });
  g += `<text x="${left}" y="${top + 5 * ch + 12}" class="zsmall">green badge = leases held · yellow = resources lent · ring: green online, orange disconnected, grey stopped</text>`;
  svg.innerHTML = g;
}

// ---------------------------------------------------------------- client cards
function p2Cards(p) {
  const box = $("#peer-cards");
  const names = Object.keys(p.clients || {});
  const sig = names.join(",");
  if (P2.cards !== sig) {
    P2.cards = sig;
    box.innerHTML = names.map(n => {
      const c = p.clients[n];
      return `<div class="peer-card" data-peer="${esc(n)}">
        <div class="pc-head"><b>${esc(n)}</b><span class="muted">${esc(c.role)} · ${c.id} · offers ${esc((c.offers || []).join(", ") || "nothing")}</span><span class="grow"></span><span class="chip pc-state">-</span></div>
        <div class="pc-info muted"></div>
        <div class="pc-leases"></div>
        <div class="row wrap">
          <select class="pc-type">${TYPES.map(t => `<option>${t}</option>`).join("")}</select>
          <label class="fld">urg<input class="pc-urg" type="number" min="1" max="10" value="7"></label>
          <button class="btn go xs" data-cmd="need">Need</button>
          <button class="btn ghost xs" data-cmd="use">Use</button>
          <button class="btn ghost xs" data-cmd="renew">Renew</button>
          <button class="btn ghost xs" data-cmd="release">Release</button>
          <button class="btn ghost xs" data-cmd="revoke" title="as owner: take a lent resource back">Revoke</button>
        </div>
        <div class="row wrap">
          <button class="btn info xs" data-cmd="query">Query</button>
          <button class="btn info xs" data-cmd="incident">Incident</button>
          <button class="btn warn xs" data-cmd="disconnect 30">Cut 30 s</button>
          <button class="btn warn xs" data-cmd="disconnect">Cut</button>
          <button class="btn go xs" data-cmd="reconnect">Reconnect</button>
          <button class="btn ghost xs" data-cmd="status">Status</button>
          <button class="btn danger xs pc-kill">Kill</button>
          <button class="btn ghost xs pc-start">Start</button>
        </div>
        <div class="row"><input class="pc-cmd grow" placeholder="any command: move 3 1, need ambulance 1 9, help"><button class="btn ghost xs pc-send">Send</button></div>
        <details class="pc-log"><summary>output</summary><pre class="term small"></pre></details>
      </div>`;
    }).join("") || `<div class="empty">No config/clients/*.toml found on the panel PC.</div>`;
    $$(".peer-card", box).forEach(card => {
      const n = card.dataset.peer;
      const send = cmd => runAction("p2_peer_cmd", { name: n, cmd }, null);
      $$("[data-cmd]", card).forEach(b => b.addEventListener("click", () => {
        let cmd = b.dataset.cmd;
        if (cmd === "need") cmd = `need ${$(".pc-type", card).value} 1 ${Math.max(1, Math.min(10, +$(".pc-urg", card).value || 5))}`;
        if (cmd === "query") cmd = `query ${$(".pc-type", card).value}`;
        if (cmd === "incident") cmd = `incident ${n.replace(/[^a-z]/g, "")} reports an incident in its zone`;
        send(cmd);
      }));
      $(".pc-send", card).addEventListener("click", () => { const v = $(".pc-cmd", card).value.trim(); if (v) { send(v); $(".pc-cmd", card).value = ""; } });
      $(".pc-cmd", card).addEventListener("keydown", e => { if (e.key === "Enter") $(".pc-send", card).click(); });
      $(".pc-kill", card).addEventListener("click", e => { if (confirm("Kill " + n + " (kill -9, no Deregister)?")) runAction("p2_peer_kill", { name: n }, e.target); });
      $(".pc-start", card).addEventListener("click", e => runAction("p2_peers_start", { names: [n], run_id: $("#p2-run").value.trim() }, e.target));
    });
  }
  names.forEach(n => {
    const card = box.querySelector(`.peer-card[data-peer="${CSS.escape(n)}"]`); if (!card) return;
    const pe = p.peers[n];
    const st = pe ? pe.state : "not started";
    const chip = $(".pc-state", card);
    chip.textContent = st; chip.className = "chip pc-state " + (st === "online" ? "ok" : st === "offline" ? "warn" : st === "starting" ? "run" : "");
    $(".pc-info", card).textContent = pe ? `client PC ${pe.pc} · zone (${pe.zone.join(",")}) · epoch ${pe.epoch || "-"} · run ${pe.run_id}` : "not started";
    const fmtLeft = v => v == null ? "" : (v / 1000).toFixed(0) + " s left";
    const held = pe ? Object.entries(pe.held) : [], lent = pe ? Object.entries(pe.lent) : [];
    $(".pc-leases", card).innerHTML = held.map(([id, h]) => `<span class="lease held" title="${esc(id)}">holds ${esc(h.resource)} from ${esc(h.owner)} ${esc(h.v)} · ${fmtLeft(h.left)}</span>`).join("")
      + lent.map(([id, l]) => `<span class="lease lent" title="${esc(id)}">lent ${esc(l.resource)} to ${esc(l.to)} · ${fmtLeft(l.left)}</span>`).join("");
    const pre = $(".pc-log pre", card);
    if (pe && card.querySelector(".pc-log").open) {
      const bottom = pre.scrollTop + pre.clientHeight >= pre.scrollHeight - 20;
      pre.textContent = pe.lines.map(([t, l]) => hhmmss(t) + "  " + l).join("\n");
      if (bottom) pre.scrollTop = pre.scrollHeight;
    }
    card.classList.toggle("dim", !pe || st === "stopped" || st === "quit" || st === "killed");
  });
}

function p2Leases(p) {
  const rows = [];
  Object.values(p.peers || {}).forEach(pe => Object.entries(pe.lent || {}).forEach(([id, l]) => rows.push([pe.name, l.to, l.resource, id, l.left])));
  $("#lease-table").innerHTML = rows.length
    ? `<table class="mtable"><thead><tr><th>Owner</th><th>Holder</th><th>Resource</th><th>Lease</th><th>Time left (owner's clock)</th></tr></thead><tbody>`
      + rows.map(r => `<tr><td>${esc(r[0])}</td><td>${esc(r[1])}</td><td>${esc(r[2])}</td><td><code>${esc(r[3].slice(0, 8))}</code></td><td>${r[4] == null ? "-" : (r[4] / 1000).toFixed(0) + " s"}</td></tr>`).join("") + `</tbody></table>`
    : `<div class="muted small">No lease held by a named client right now. A lease is decided by its owner, never by the cloud.</div>`;
}

// ---------------------------------------------------------------- charts and events
function p2Charts(p) {
  const s = p.series, t0 = s.t[s.t.length - 1];
  const pts = k => s.t.map((t, i) => [(t - t0) / 1000, s[k][i]]);
  const o = { width: 420, height: 210, xLabel: "seconds ago" };
  $("#p2c-peer").innerHTML = Charts.line(Object.assign({}, o, { yLabel: "calls/s", series: [{ name: "answered", points: pts("ans") }, { name: "silent", points: pts("silent") }] }));
  $("#p2c-needs").innerHTML = Charts.line(Object.assign({}, o, { yLabel: "needs/s", series: [{ name: "granted", points: pts("granted") }, { name: "not granted", points: pts("other") }] }));
  $("#p2c-dis").innerHTML = Charts.line(Object.assign({}, o, { yLabel: "arrivals/s", series: [{ name: "new", points: pts("new") }, { name: "duplicate", points: pts("dup") }] }));
  ["#p2c-peer", "#p2c-needs", "#p2c-dis"].forEach(id => Charts.hover($(id)));
}

function p2Events(p) {
  $("#p2-events").innerHTML = (p.events || []).slice().reverse().slice(0, 120).map(e =>
    `<div class="ev ${e.kind === "conflict" || e.kind === "busy" || e.kind === "warn" ? "warn" : e.kind === "grant" || e.kind === "ready" || e.kind === "lend" ? "ready" : "info"}"><time>${hhmmss(e.t)}</time><i style="background:${KIND_COL[e.kind] || "#94a3b8"}"></i><span>${esc(e.text)}</span></div>`).join("")
    || `<div class="empty">Nothing yet: start the named clients or the simulator.</div>`;
}

function p2DirCheck(snap, p) {
  const d = p.kpi.digests || {};
  const rows = [1, 2, 3].map(i => { const x = d[i]; return `<tr><td>node ${i}</td><td>${x ? x.entries : "-"}</td><td><code>${x ? esc(String(x.digest).slice(0, 12)) : "-"}</code></td><td>${x ? (x.ready ? "ready" : "rebuilding") : "-"}</td><td>${x ? x.age + " s ago" : "no digest log yet"}</td></tr>`; }).join("");
  $("#dir-check").innerHTML = `<div class="card-head sub"><h3>Directory consistency on all cloud peers</h3>${p.kpi.agree ? '<span class="chip ok">identical</span>' : '<span class="chip warn">not equal (yet)</span>'}</div>`
    + `<table class="mtable"><thead><tr><th>Node</th><th>Entries</th><th>Digest (256 buckets)</th><th>State</th><th>Sample</th></tr></thead><tbody>${rows}</tbody></table>`
    + `<div class="muted small">Each node keeps its own copy and samples a digest every 5 s; anti-entropy (DirectorySync) repairs a copy that differs.</div>`;
}

$("#p2-start").addEventListener("click", e => runAction("p2_peers_start", { run_id: $("#p2-run").value.trim() }, e.target));
$("#qs-go").addEventListener("click", e => runAction("p2_sim_start", { run_id: $("#qs-run").value.trim(), sim: { clients: +$("#qs-clients").value, secs: +$("#qs-secs").value } }, e.target));

// ---------------------------------------------------------------- experiments
function renderExp(p) {
  if (!P2.presetsBuilt && p.presets) {
    P2.presetsBuilt = true;
    let saved = null; try { saved = JSON.parse(localStorage.getItem("rm-exp-sel") || "null"); } catch (e) { /* ignore */ }
    $("#exp-presets").innerHTML = p.presets.map(x => `<label class="exp-preset"><input type="checkbox" class="exp-pick" value="${esc(x.id)}" ${(saved ? saved.includes(x.id) : ["baseline", "node-stop", "storage-stop"].includes(x.id)) ? "checked" : ""}>`
      + `<div><b>${esc(x.title)}</b> <code>${esc(x.id)}</code><div class="muted">${esc(x.goal)}</div></div></label>`).join("");
    $$(".exp-pick").forEach(c => c.addEventListener("change", () => { localStorage.setItem("rm-exp-sel", JSON.stringify($$(".exp-pick").filter(x => x.checked).map(x => x.value))); expEstimate(); }));
    expEstimate();
  }
  const e = p.exp;
  if (!e) { $("#exp-status").textContent = "idle"; return; }
  const done = e.runs.filter(r => r.status === "done").length;
  $("#exp-done").textContent = done; $("#exp-total").textContent = e.runs.length;
  $("#exp-status").textContent = e.status;
  const left = e.until ? Math.max(0, (e.until - S.snap.now) / 1000) : null;
  $("#exp-phase").textContent = e.status === "running" ? e.phase + (left != null ? ` · ${fmtDur(left)}` : "") : "";
  const chip = { pending: "", running: "run", done: "ok", fail: "fail", skipped: "", stopped: "warn" };
  $("#exp-queue").innerHTML = `<table class="mtable"><thead><tr><th>Run</th><th>Scenario</th><th>Status</th><th>Length</th><th>Result</th></tr></thead><tbody>`
    + e.runs.map((r, i) => `<tr class="${i === e.current && e.status === "running" ? "cur" : ""}"><td><b>${esc(r.run_id)}</b></td><td>${esc(r.preset.title)}</td><td><span class="chip ${chip[r.status] || ""}">${esc(r.status)}</span></td>`
      + `<td>${r.started ? fmtDur(((r.ended || S.snap.now) - r.started) / 1000) : "-"}</td><td class="muted">${esc(r.note || "")}</td></tr>`).join("") + `</tbody></table>`;
}
function expEstimate() {
  const n = $$(".exp-pick").filter(x => x.checked).length, reps = +$("#exp-reps").value || 1, secs = +$("#exp-secs").value || 0;
  const per = secs + 90 + ((S.settings && S.settings.p2 && S.settings.p2.settle_secs) || 20);
  $("#exp-est").textContent = n ? `${n} scenario(s) × ${reps} = ${n * reps} runs, about ${fmtDur(n * reps * per)}` : "pick scenarios";
}
["#exp-reps", "#exp-secs"].forEach(id => $(id).addEventListener("input", expEstimate));
$("#exp-all").addEventListener("click", () => { $$(".exp-pick").forEach(c => { c.checked = true; }); $$(".exp-pick")[0] && $$(".exp-pick")[0].dispatchEvent(new Event("change")); });
$("#exp-none").addEventListener("click", () => { $$(".exp-pick").forEach(c => { c.checked = false; }); $$(".exp-pick")[0] && $$(".exp-pick")[0].dispatchEvent(new Event("change")); });
$("#exp-go").addEventListener("click", e => {
  const ids = $$(".exp-pick").filter(x => x.checked).map(x => x.value);
  if (!ids.length) { toast("Experiments", "pick at least one scenario", "fail"); return; }
  const prefix = $("#exp-prefix").value.trim().replace(/[^A-Za-z0-9_.-]/g, "");
  const reps = +$("#exp-reps").value || 3, secs = +$("#exp-secs").value || 900;
  if (!confirm(`Run ${ids.length * reps} runs of ${secs} s each (${ids.join(", ")})? Each run is collected into the results folder when it ends.`)) return;
  runAction("p2_queue", { items: ids.map(id => ({ id, name: prefix ? prefix + "-" + id : id })), reps, first_rep: +$("#exp-first").value || 1, secs }, e.target);
});
$("#exp-save").addEventListener("click", () => $("#save-settings").click());
$("#col-go").addEventListener("click", e => { const r = $("#col-run").value.trim(); if (r) runAction("p2_collect", { run_id: r }, e.target); });
