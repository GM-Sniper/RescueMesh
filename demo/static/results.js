"use strict";
// Results tab: load collected run folders, show every report metric (mean ± SD over r1..r3), draw
// the report figures, show the official tools' outputs, export a report bundle.
// Needs app.js ($, $$, esc, api, toast) and charts.js (Charts).

const R = { root: "", runs: [], selected: new Set(), analyses: {}, summary: null, sweeps: {}, tools: null, focus: null, busy: false };
const RSEL_KEY = "rm-results-selection";

function rFmt(v) { return v == null ? "n/a" : Charts.fmtNum(v); }
function rSize(b) { return b > 1e9 ? (b / 1e9).toFixed(1) + " GB" : b > 1e6 ? (b / 1e6).toFixed(1) + " MB" : Math.max(1, Math.round(b / 1e3)) + " KB"; }

async function resultsLoadRuns() {
  const root = $("#rs-root").value.trim();
  const r = await fetch("/api/results/runs?root=" + encodeURIComponent(root)).then(x => x.json()).catch(() => null);
  if (!r || r.error) { toast("Results", (r && r.error) || "panel server unreachable", "fail"); return; }
  R.root = r.root; R.runs = r.runs;
  $("#rs-root").value = r.root;
  try { (JSON.parse(localStorage.getItem(RSEL_KEY) || "[]") || []).forEach(n => { if (r.runs.some(x => x.name === n)) R.selected.add(n); }); } catch (e) { /* ignore */ }
  renderRunList();
}

function renderRunList() {
  const groups = {};
  R.runs.forEach(r => { (groups[r.group] = groups[r.group] || []).push(r); });
  const names = Object.keys(groups).sort();
  const box = $("#rs-runs");
  if (!names.length) { box.innerHTML = `<div class="empty">No run folders in this folder yet. Collect a run (Experiments tab) or point to a folder that holds run folders.</div>`; return; }
  box.innerHTML = names.map(g => {
    const rs = groups[g].sort((a, b) => (a.rep || 0) - (b.rep || 0) || a.name.localeCompare(b.name));
    const all = rs.every(r => R.selected.has(r.name));
    return `<div class="rs-group"><label class="rs-ghead"><input type="checkbox" class="rs-gpick" data-g="${esc(g)}" ${all ? "checked" : ""}><b>${esc(g)}</b><span class="muted">${rs.length} run${rs.length > 1 ? "s" : ""}</span></label>`
      + rs.map(r => `<label class="rs-run"><input type="checkbox" class="rs-pick" value="${esc(r.name)}" ${R.selected.has(r.name) ? "checked" : ""}>`
        + `<span>${esc(r.name)}</span><span class="muted">${rSize(r.size)}</span>${r.analyzed ? '<span class="chip ok xs">read</span>' : ""}</label>`).join("") + `</div>`;
  }).join("");
  $$(".rs-pick", box).forEach(c => c.addEventListener("change", () => { c.checked ? R.selected.add(c.value) : R.selected.delete(c.value); saveRSel(); renderRunList(); }));
  $$(".rs-gpick", box).forEach(c => c.addEventListener("change", () => {
    groups[c.dataset.g].forEach(r => c.checked ? R.selected.add(r.name) : R.selected.delete(r.name)); saveRSel(); renderRunList();
  }));
  $("#rs-count").textContent = R.selected.size ? `${R.selected.size} selected` : "";
}
function saveRSel() { try { localStorage.setItem(RSEL_KEY, JSON.stringify([...R.selected])); } catch (e) { /* private window */ } }

async function resultsAnalyze(btn) {
  if (!R.selected.size) { toast("Results", "tick one or more runs first (a whole group = its repeats)", "fail"); return; }
  if (btn) btn.disabled = true;
  $("#rs-status").textContent = "reading the logs (a big run takes a few seconds the first time)…";
  try {
    const r = await api("/api/results/analyze", { root: R.root, runs: [...R.selected] });
    if (!r.ok) throw new Error(r.error || "failed");
    R.analyses = {}; r.analyses.forEach(a => { R.analyses[a.run] = a; });
    R.summary = r.summary; R.byGroup = r.by_group || {}; R.sweeps = r.sweeps || {}; R.tools = null;
    if (!R.focus || !R.analyses[R.focus]) R.focus = r.analyses.length ? r.analyses[0].run : null;
    $("#rs-status").textContent = `${r.analyses.length} run(s) read in ${r.secs} s`;
    renderResults();
    resultsLoadRuns();
  } catch (e) {
    $("#rs-status").textContent = ""; toast("Results", String(e.message || e), "fail");
  } finally { if (btn) btn.disabled = false; }
}

async function resultsTools(btn) {
  if (!Object.keys(R.analyses).length) { toast("Results", "read some runs first", "fail"); return; }
  btn.disabled = true; $("#rs-tools").innerHTML = `<div class="empty">running phase2, phase1 and directory_metrics.py on ${Object.keys(R.analyses).length} run(s)…</div>`;
  try {
    const r = await api("/api/results/tools", { root: R.root, runs: Object.keys(R.analyses) });
    if (!r.ok) throw new Error(r.error || "failed");
    R.tools = r.tools; renderTools();
  } catch (e) { $("#rs-tools").innerHTML = `<div class="empty">${esc(e.message || e)}</div>`; }
  finally { btn.disabled = false; }
}

async function resultsExport(btn) {
  const names = Object.keys(R.analyses);
  if (!names.length) { toast("Results", "read some runs first", "fail"); return; }
  btn.disabled = true; $("#rs-status").textContent = "rendering the figures…";
  try {
    const figs = [];
    for (const card of $$("#rs-figs .fig-card")) {
      const svg = card.querySelector("svg"); if (!svg || card.classList.contains("fig-empty")) continue;
      figs.push({ name: card.dataset.name, caption: card.dataset.caption, svg: Charts.svgText(svg), png: await Charts.png(svg, 2) });
    }
    const title = $("#rs-title").value.trim() || defaultTitle();
    const r = await api("/api/results/export", { root: R.root, runs: names, title, figures: figs, tools: R.tools || null });
    if (!r.ok) throw new Error(r.error || "failed");
    $("#rs-status").innerHTML = `report bundle written: <code>${esc(r.path)}</code> (${figs.length} figures)`;
    toast("Export", "written to " + r.path, "ok");
  } catch (e) { toast("Export", String(e.message || e), "fail"); $("#rs-status").textContent = ""; }
  finally { btn.disabled = false; }
}
function defaultTitle() {
  const gs = [...new Set(Object.values(R.analyses).map(a => a.group))];
  return "Results: " + gs.join(", ");
}

// ---------------------------------------------------------------- rendering
function renderResults() {
  const as = Object.values(R.analyses).sort((a, b) => a.run.localeCompare(b.run));
  $("#rs-empty").classList.toggle("hidden", as.length > 0);
  $("#rs-body").classList.toggle("hidden", as.length === 0);
  if (!as.length) return;
  $("#rs-title").placeholder = defaultTitle();
  // the runs strip
  $("#rs-strip").innerHTML = as.map((a, i) => `<div class="rs-runchip ${a.run === R.focus ? "on" : ""}" data-run="${esc(a.run)}" title="focus this run in the time figures">`
    + `<i style="background:${Charts.color(i)}"></i><b>${esc(a.run)}</b><span>${rFmt(a.secs)} s · ${rFmt(a.headline.operations)} ops${a.headline.clients ? " · " + a.headline.clients + " clients" : ""}</span>`
    + `${(a.commits || []).length ? `<span class="muted">build ${esc(a.commits.join(", "))}</span>` : ""}</div>`).join("");
  $$("#rs-strip .rs-runchip").forEach(c => c.addEventListener("click", () => { R.focus = c.dataset.run; renderResults(); }));
  // Conditions are checked inside each scenario's repeats (different scenarios differ on purpose).
  const gs = Object.keys(R.byGroup || {});
  const groupNotes = gs.length > 1 ? gs.flatMap(g => (R.byGroup[g].notes || []).map(n => g + ": " + n)) : (R.summary.notes || []);
  const notes = [...groupNotes, ...as.flatMap(a => (a.notes || []).map(n => a.run + ": " + n))];
  $("#rs-notes").innerHTML = notes.map(n => `<div class="rs-note">&#9888; ${esc(n)}</div>`).join("");
  renderSummary(as);
  renderFigures(as);
  renderTools();
}

function renderSummary(as) {
  const gs = Object.keys(R.byGroup || {}).sort();
  if (gs.length > 1) return renderCompare(gs);
  const h2 = document.querySelector("#rs-body .card-head h2"); if (h2) h2.textContent = "Every metric: mean ± SD over the selected runs";
  const rows = R.summary.rows || [];
  const runs = R.summary.runs || [];
  let spec = null;
  $("#rs-table").innerHTML = `<thead><tr><th>Metric</th><th>Spec item</th><th class="rsn">Mean ± SD</th><th class="rsn">n</th>${runs.map(r => `<th class="rsn">${esc(r)}</th>`).join("")}</tr></thead><tbody>`
    + rows.map(r => {
      const sp = r.spec !== spec ? r.spec : ""; spec = r.spec;
      const u = r.unit ? ` <span class="muted">${esc(r.unit)}</span>` : "";
      return `<tr><td>${esc(r.label)}</td><td class="muted">${esc(sp)}</td><td class="rsn"><b>${rFmt(r.mean)}</b>${r.n > 1 ? ` ± ${rFmt(r.sd)}` : ""}${u}</td><td class="rsn">${r.n}</td>`
        + r.values.map(v => `<td class="rsn">${rFmt(v)}</td>`).join("") + `</tr>`;
    }).join("") + `</tbody>`;
}

// Several scenarios: one column each (mean ± SD over that scenario's own repeats). Runs of different
// scenarios are never averaged together: only runs under the same conditions belong in one mean.
function renderCompare(gs) {
  const by = R.byGroup, keys = [];
  gs.forEach(g => by[g].rows.forEach(r => { if (!keys.some(k => k.key === r.key)) keys.push(r); }));
  const order = (R.summary.rows || []).map(r => r.key);
  keys.sort((a, b) => order.indexOf(a.key) - order.indexOf(b.key));
  let spec = null;
  $("#rs-table").innerHTML = `<thead><tr><th>Metric</th><th>Spec item</th>${gs.map(g => `<th class="rsn">${esc(g)} <span class="muted">(n=${by[g].runs.length})</span></th>`).join("")}</tr></thead><tbody>`
    + keys.map(k => {
      const sp = k.spec !== spec ? k.spec : ""; spec = k.spec;
      return `<tr><td>${esc(k.label)}${k.unit ? ` <span class="muted">${esc(k.unit)}</span>` : ""}</td><td class="muted">${esc(sp)}</td>`
        + gs.map(g => { const r = by[g].rows.find(x => x.key === k.key); return `<td class="rsn">${r ? `<b>${rFmt(r.mean)}</b>${r.n > 1 ? " ± " + rFmt(r.sd) : ""}` : "n/a"}</td>`; }).join("") + `</tr>`;
    }).join("") + `</tbody>`;
  const head = document.querySelector("#rs-body .card-head h2");
  if (head) head.textContent = "Scenarios side by side: mean ± SD over each scenario's own repeats";
}

function renderTools() {
  const box = $("#rs-tools");
  if (!R.tools) { box.innerHTML = `<div class="empty">Press <b>Run official tools</b>: P6's <code>phase2</code> / <code>phase1</code> and P4's <code>directory_metrics.py</code> on the selected runs. The report quotes these numbers.</div>`; return; }
  box.innerHTML = R.tools.map(t => `<details class="tool" ${t.ok ? "open" : ""}><summary><span class="chip ${t.ok ? "ok" : "fail"} xs">${t.ok ? "ok" : "n/a"}</span> <b>${esc(t.title)}</b> <span class="muted">${esc(t.cmd || "")} ${t.secs != null ? "· " + t.secs + " s" : ""}</span></summary><pre>${esc(t.text)}</pre></details>`).join("");
}

// One entry per report figure: what it shows, which spec metric, and how to draw it.
function figureList(as) {
  const F = a => a.fig || {};
  const focus = R.analyses[R.focus] || as[0];
  const ff = F(focus);
  const runSeries = (key, scale) => as.map((a, i) => ({ name: a.run, color: Charts.color(i), points: (F(a)[key] || []) }));
  const out = [];
  const add = (name, caption, spec, svg, has) => out.push({ name, caption, spec, svg, has });

  // ---- discovery and presence
  add("discovery_cdf", "Discovery query latency at the client (Query sent to reply), one curve per run", "Discovery query latency",
    Charts.line({ title: "Discovery query latency", subtitle: "client side: Query sent to the first node's reply", xLabel: "latency (ms, log scale)", yLabel: "fraction of queries", logX: true, yMax: 1, series: runSeries("discovery_cdf") }),
    as.some(a => (F(a).discovery_cdf || []).length));
  const dg = ff.digest;
  if (dg) {
    const ent = Object.keys(dg.entries).map((n, i) => ({ name: "node " + n + " entries", color: Charts.color(i), points: dg.entries[n] }));
    add("directory_entries", `Directory entries on each node over time, with the faults marked (${focus.run})`, "Presence-table convergence",
      Charts.line({ title: "Directory size on each node", subtitle: `${focus.run}: the three copies should track each other, also through a fault`, xLabel: "time in run (s)", yLabel: "entries", series: ent, marks: ff.marks }), true);
    add("directory_agreement", `Digest samples (every 5 s) at which all three nodes' directories were equal and ready (${focus.run})`, "Presence-table convergence",
      Charts.line({ title: "Do the three directories agree?", subtitle: `${focus.run}: 1 = all 3 digests equal and ready at that 5 s sample (${rFmt(focus.headline.digest_agree_pct)}% of samples)`, xLabel: "time in run (s)", yLabel: "all equal (0/1)", yMax: 1, series: [{ name: "all 3 equal", points: dg.t.map((t, i) => [t, dg.agree[i]]), step: true }], marks: ff.marks }), true);
  } else add("directory_agreement", "Directory agreement (needs the nodes' directory-digest logs)", "Presence-table convergence", Charts.line({ title: "Do the three directories agree?", series: [] }), false);

  // ---- P2P
  const calls = {};
  as.forEach(a => (F(a).peer_latency || []).forEach(c => { (calls[c.call] = calls[c.call] || []).push(c); }));
  const cn = Object.keys(calls).sort((x, y) => calls[y].reduce((s, c) => s + c.n, 0) - calls[x].reduce((s, c) => s + c.n, 0)).slice(0, 7);
  const ms = (arr, k) => { const v = arr.map(c => c[k]).filter(x => x != null); if (!v.length) return [null, null]; const m = v.reduce((s, x) => s + x, 0) / v.length; const sd = v.length > 1 ? Math.sqrt(v.reduce((s, x) => s + (x - m) ** 2, 0) / (v.length - 1)) : 0; return [m, sd]; };
  add("peer_latency", "Direct peer call latency by call (answered calls), mean ± SD over the runs", "P2P delivery latency",
    Charts.bars({ title: "Peer delivery latency by call", subtitle: `answered calls only; bars = mean over ${as.length} run(s), whiskers = SD`, categories: cn, unit: "ms", yLabel: "latency (ms)",
      groups: ["p50", "p95", "p99"].map(k => ({ name: k, values: cn.map(c => ms(calls[c], k)[0]), errors: cn.map(c => ms(calls[c], k)[1]) })) }), cn.length > 0);
  if (ff.peer_series) add("peer_over_time", `Peer calls per second, answered vs silent, with the faults marked (${focus.run})`, "P2P, behaviour under failure",
    Charts.line({ title: "Peer calls per second", subtitle: `${focus.run}: silent = the other client did not answer within the contact timeout`, xLabel: "time in run (s)", yLabel: "calls / s", area: true,
      series: [{ name: "answered", points: ff.peer_series.t.map((t, i) => [t, ff.peer_series.answered[i]]) }, { name: "silent / disconnected", points: ff.peer_series.t.map((t, i) => [t, ff.peer_series.silent[i]]) }], marks: ff.marks }), true);

  // ---- dissemination
  const hop = {};
  as.forEach(a => (F(a).dup_by_hop || []).forEach(([h, n, d]) => { hop[h] = hop[h] || [0, 0]; hop[h][0] += n; hop[h][1] += d; }));
  const hk = Object.keys(hop).map(Number).sort((x, y) => y - x);
  add("dup_by_hop", "Dissemination arrivals by hops left: new copies vs duplicates (all selected runs)", "Duplicate rate, bounded forwarding",
    Charts.bars({ title: "Arrivals by hops left: new vs duplicate", subtitle: `duplicate rate ${rFmt(R.summary.rows.find(r => r.key === "dup_rate_pct")?.mean)}%; forwarding stops at 0 hops left`, categories: hk.map(h => h + " left"), stacked: true, yLabel: "arrivals",
      groups: [{ name: "new", values: hk.map(h => hop[h][0]) }, { name: "duplicate (suppressed)", values: hk.map(h => hop[h][1]) }] }), hk.length > 0);
  const reach = {};
  as.forEach(a => (F(a).reached_hist || []).forEach(([k, n]) => { reach[k] = (reach[k] || 0) + n; }));
  const rk = Object.keys(reach).map(Number).sort((x, y) => x - y);
  add("coverage", "Clients reached per disseminated message (all selected runs)", "Coverage, forwarding overhead",
    Charts.bars({ title: "Clients reached per message", subtitle: `copies per message ${rFmt(R.summary.rows.find(r => r.key === "copies_per_message")?.mean)}, per client reached ${rFmt(R.summary.rows.find(r => r.key === "copies_per_client_reached")?.mean)}`, categories: rk, xLabel: "clients reached", yLabel: "messages", groups: [{ name: "messages", values: rk.map(k => reach[k]) }] }), rk.length > 0);
  add("dissemination_cdf", "Dissemination convergence: originate to the last new receive (clocks of two PCs: see N8)", "Dissemination",
    Charts.line({ title: "Dissemination convergence", subtitle: "per message: last new arrival minus send (cross-PC clocks, error bar = N8 offsets)", xLabel: "time (ms, log scale)", yLabel: "fraction of messages", logX: true, yMax: 1, series: runSeries("dissem_conv_cdf") }),
    as.some(a => (F(a).dissem_conv_cdf || []).length));

  // ---- end to end needs
  add("acquire_cdf", "Time for a client to get a resource (Query to the owner's grant), granted needs, one curve per run", "End to end",
    Charts.line({ title: "Time to get a resource", subtitle: "directory Query, then owners asked directly, best first", xLabel: "time (ms, log scale)", yLabel: "fraction of granted needs", logX: true, yMax: 1, series: runSeries("acquire_cdf") }),
    as.some(a => (F(a).acquire_cdf || []).length));
  if (ff.need_series) {
    const ks = Object.keys(ff.need_series.series);
    add("needs_over_time", `Needs per second by outcome, with the faults marked (${focus.run})`, "Phase 2 during a Phase 1 failure",
      Charts.line({ title: "Needs per second by outcome", subtitle: `${focus.run}: granted ${rFmt(focus.headline.granted_pct)}% of ${rFmt(focus.headline.needs)} needs`, xLabel: "time in run (s)", yLabel: "needs / s", area: true,
        series: ks.map(k => ({ name: k, points: ff.need_series.t.map((t, i) => [t, ff.need_series.series[k][i]]) })), marks: ff.marks }), true);
  }

  // ---- offline
  add("reconcile_cdf", "Offline reconciliation delay: from the reconnect check's start to its last verdict, per reconnect", "Offline reconciliation delay",
    Charts.line({ title: "Offline reconciliation delay", subtitle: "per reconnect (one machine's clock)", xLabel: "delay (ms, log scale)", yLabel: "fraction of reconnects", logX: true, yMax: 1, series: runSeries("reconcile_cdf") }),
    as.some(a => (F(a).reconcile_cdf || []).length));
  const vd = {};
  as.forEach(a => (F(a).verdicts || []).forEach(([v, why, n]) => { const k = v + (why ? " (" + why + ")" : ""); vd[k] = (vd[k] || 0) + n; }));
  const vk = Object.keys(vd).sort((x, y) => vd[y] - vd[x]).slice(0, 8);
  add("verdicts", "Reconnect check verdicts on actions taken offline, by reason (all selected runs)", "Number and type of conflicts",
    Charts.bars({ title: "What happened to offline actions", subtitle: "IN_RECONCILIATION = a conflict surfaced, not hidden", categories: vk, yLabel: "actions", labels: true, groups: [{ name: "actions", values: vk.map(k => vd[k]) }] }), vk.length > 0);
  if (as.some(a => (F(a).conflict_types || []).length)) {
    const ct = {}; as.forEach(a => (F(a).conflict_types || []).forEach(([k, n]) => { ct[k] = (ct[k] || 0) + n; }));
    const ck = Object.keys(ct);
    add("conflict_types", "Lease conflicts by type at the owners (P2's lease log)", "Number and type of conflicts",
      Charts.bars({ title: "Lease conflicts by type", categories: ck, yLabel: "conflicts", labels: true, groups: [{ name: "conflicts", values: ck.map(k => ct[k]) }] }), true);
  }

  // ---- node resources
  const nm = ff.node_metrics;
  if (nm) {
    const per = (k) => Object.keys(nm).map((n, i) => ({ name: "node " + n, color: Charts.color(i), points: nm[n].t.map((t, j) => [t, nm[n][k][j]]) }));
    add("node_cpu", `Node CPU over the run, faults marked (${focus.run})`, "CPU", Charts.line({ title: "Node CPU", subtitle: focus.run, xLabel: "time in run (s)", yLabel: "CPU (%)", series: per("cpu"), marks: ff.marks }), true);
    add("node_mem", `Node memory (resident) over the run (${focus.run})`, "Memory", Charts.line({ title: "Node memory", subtitle: focus.run, xLabel: "time in run (s)", yLabel: "memory (MB)", series: per("mem"), marks: ff.marks }), true);
    add("node_net", `Node PC network receive rate over the run (${focus.run})`, "Network", Charts.line({ title: "Network receive per node PC", subtitle: focus.run + " (includes SeaweedFS traffic)", xLabel: "time in run (s)", yLabel: "kbit/s", series: per("rx"), marks: ff.marks }), true);
    add("node_queue", `Node request queue over the run (${focus.run})`, "Queue", Charts.line({ title: "Node queue length", subtitle: focus.run, xLabel: "time in run (s)", yLabel: "requests in progress", series: per("queue"), marks: ff.marks }), true);
  }

  // ---- Phase 1 on the final build
  if (as.some(a => (F(a).request_cdf || []).length)) {
    add("request_cdf", "Phase 1 request latency on the final build, one curve per run", "Request latency",
      Charts.line({ title: "Phase 1 request latency", subtitle: "send to the reply with a plan (final attempt)", xLabel: "latency (ms, log scale)", yLabel: "fraction of requests", logX: true, yMax: 1, series: runSeries("request_cdf") }), true);
  }
  if (ff.request_series) add("request_over_time", `Phase 1 answered requests per second, faults marked (${focus.run})`, "Throughput, failure behaviour",
    Charts.line({ title: "Phase 1 requests answered per second", subtitle: focus.run, xLabel: "time in run (s)", yLabel: "ok / s", series: [{ name: "ok/s", points: ff.request_series }], marks: ff.marks }), true);
  if (as.some(a => (F(a).win_share || []).length)) {
    const nodesW = ["1", "2", "3"];
    add("win_share", "Share of elections won per node, one bar per run", "Load distribution",
      Charts.bars({ title: "Election win share per node", categories: nodesW.map(n => "node " + n), yLabel: "% of elections", unit: "%",
        groups: as.map(a => ({ name: a.run, values: nodesW.map(n => { const x = (F(a).win_share || []).find(w => w[0] === n); return x ? x[1] : null; }) })) }), true);
  }

  // ---- N8 clock offsets
  const clk = as.flatMap(a => F(a).clock || []);
  if (clk.length) {
    const tags = [...new Set(clk.map(c => c.tag || "run"))], nodesC = [...new Set(clk.map(c => c.node))].sort();
    const val = (t, n, k) => { const v = clk.filter(c => (c.tag || "run") === t && c.node === n); return v.length ? v.reduce((s, c) => s + c[k], 0) / v.length : null; };
    add("clock_offsets", "N8: each node's clock offset from the measuring PC (Cristian's method), error bar = half the best round trip", "N8 (Phase 1 feedback A)",
      Charts.bars({ title: "Node clock offsets", subtitle: "node clock minus the measuring PC's; whiskers = ± half the shortest round trip", categories: nodesC.map(n => "node " + n), yLabel: "offset (ms)", unit: "ms",
        groups: tags.map(t => ({ name: t, values: nodesC.map(n => val(t, n, "offset_ms")), errors: nodesC.map(n => val(t, n, "error_ms")) })) }), true);
  }

  // ---- sweeps (hops-2/3/4, scale-100/200/300, ...)
  Object.entries(R.sweeps || {}).forEach(([base, sw]) => {
    const pick = (keys) => keys.filter(k => sw.series[k]);
    const groupsOf = [
      ["dup_rate_pct", "copies_per_message", "reached_per_message"],
      ["discovery_p50_ms", "discovery_p95_ms", "peer_p50_ms", "acquire_p50_ms"],
      ["granted_pct", "digest_agree_pct", "peer_silent_pct"],
      ["node_cpu_mean_pct", "node_net_rx_mean_kbps"],
    ];
    groupsOf.forEach((keys, gi) => {
      const ks = pick(keys); if (!ks.length) return;
      // one unit per chart: split by unit
      const byUnit = {}; ks.forEach(k => { (byUnit[sw.series[k].unit || "count"] = byUnit[sw.series[k].unit || "count"] || []).push(k); });
      Object.entries(byUnit).forEach(([unit, kk]) => {
        add(`sweep_${base}_${gi}_${unit}`.replace(/[^A-Za-z0-9_]/g, ""), `Sweep over ${base} (${sw.groups.join(", ")}): mean ± SD over each setting's runs`, "Parameter choice",
          Charts.line({ title: `${kk.map(k => sw.series[k].label).join(", ")} vs ${base}`, subtitle: `each point = mean of that setting's runs, whiskers = SD`, xLabel: base, yLabel: unit, errors: true,
            series: kk.map(k => ({ name: sw.series[k].label, points: sw.series[k].points })) }), true);
      });
    });
  });
  return out;
}

function renderFigures(as) {
  const list = figureList(as);
  const show = $("#rs-show-empty").checked;
  $("#rs-figs").innerHTML = list.filter(f => f.has || show).map(f =>
    `<div class="fig-card ${f.has ? "" : "fig-empty"}" data-name="${esc(f.name)}" data-caption="${esc(f.caption)}">`
    + `<div class="fig-head"><span class="chip xs">${esc(f.spec)}</span><span class="grow"></span>`
    + `<button class="btn ghost xs fig-dl" data-kind="svg">SVG</button><button class="btn ghost xs fig-dl" data-kind="png">PNG</button></div>`
    + `<div class="fig-svg">${f.svg}</div><div class="fig-cap">${esc(f.caption)}</div></div>`).join("");
  Charts.hover($("#rs-figs"));
  $$("#rs-figs .fig-dl").forEach(b => b.addEventListener("click", async () => {
    const card = b.closest(".fig-card"), svg = card.querySelector("svg");
    if (b.dataset.kind === "svg") Charts.download(card.dataset.name + ".svg", "data:image/svg+xml;charset=utf-8," + encodeURIComponent(Charts.svgText(svg)));
    else Charts.download(card.dataset.name + ".png", await Charts.png(svg, 2));
  }));
}

$("#rs-refresh").addEventListener("click", resultsLoadRuns);
$("#rs-root").addEventListener("keydown", e => { if (e.key === "Enter") resultsLoadRuns(); });
$("#rs-analyze").addEventListener("click", e => resultsAnalyze(e.target));
$("#rs-tools-go").addEventListener("click", e => resultsTools(e.target));
$("#rs-export").addEventListener("click", e => resultsExport(e.target));
$("#rs-show-empty").addEventListener("change", () => { if (Object.keys(R.analyses).length) renderFigures(Object.values(R.analyses).sort((a, b) => a.run.localeCompare(b.run))); });
$("#rs-clear").addEventListener("click", () => { R.selected.clear(); saveRSel(); renderRunList(); });

// A link to one result set: /?runs=baseline-r1,baseline-r2,baseline-r3[&root=<folder>]#results
(function () {
  const q = new URLSearchParams(location.search);
  if (!q.get("runs")) return;
  if (q.get("root")) $("#rs-root").value = q.get("root");
  resultsLoadRuns().then(() => {
    R.selected = new Set(q.get("runs").split(",").map(x => x.trim()).filter(Boolean));
    renderRunList(); showView("results"); resultsAnalyze();
  });
})();
