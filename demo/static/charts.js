"use strict";
// RescueMesh panel: report figures as SVG (white "paper" style, so an exported figure goes into the
// report as is). Line/CDF/time charts with fault marks, bar charts with error bars, sweep charts.
// Every chart is a self-contained SVG string; Charts.hover() adds the crosshair tooltip after it
// is placed in the page. Palette: the dataviz skill's validated light categorical order.

const Charts = (() => {
  const PAL = ["#257de0", "#f47230", "#00b894", "#f2a600", "#ee7fac", "#008a17", "#6a4ce2", "#ec4647"];
  const INK = "#191919", INK2 = "#666666", GRID = "#e6e6e6", AXIS = "#9a9a9a", SURF = "#ffffff";
  const FONT = "Inter, 'Segoe UI', Arial, sans-serif";
  const W = 640, H = 340;
  const reg = {}; let seq = 0;

  function esc(x) { return String(x == null ? "" : x).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c])); }
  function color(i) { return PAL[i % PAL.length]; }
  function niceStep(span, n) {
    const raw = span / Math.max(1, n), p = Math.pow(10, Math.floor(Math.log10(raw))), f = raw / p;
    return (f < 1.5 ? 1 : f < 3 ? 2 : f < 7 ? 5 : 10) * p;
  }
  function ticks(lo, hi, n) {
    if (!(hi > lo)) hi = lo + 1;
    const st = niceStep(hi - lo, n), out = [];
    for (let v = Math.ceil(lo / st) * st; v <= hi + st * 1e-9; v += st) out.push(+v.toPrecision(12));
    return { ticks: out, lo: Math.min(lo, out[0]), hi: Math.max(hi, out[out.length - 1]) };
  }
  function fmtNum(v) {
    if (v == null || isNaN(v)) return "-";
    const a = Math.abs(v);
    if (a >= 1e6) return (v / 1e6).toFixed(a >= 1e7 ? 0 : 1) + "M";
    if (a >= 1e4) return (v / 1e3).toFixed(0) + "k";
    if (a >= 100) return v.toFixed(0);
    if (a >= 10) return v.toFixed(1).replace(/\.0$/, "");
    if (a >= 1) return v.toFixed(2).replace(/\.?0+$/, "");
    return v.toPrecision(2).replace(/\.?0+$/, "");
  }
  function frame(o, w, h, inner) {
    const title = o.title ? `<text x="16" y="24" font-size="15" font-weight="650" fill="${INK}">${esc(o.title)}</text>` : "";
    const sub = o.subtitle ? `<text x="16" y="42" font-size="11.5" fill="${INK2}">${esc(o.subtitle)}</text>` : "";
    return `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${w} ${h}" width="${w}" height="${h}" font-family="${FONT}" data-chart="${o._id || ""}">`
      + `<rect width="${w}" height="${h}" fill="${SURF}"/>${title}${sub}${inner}</svg>`;
  }
  function legend(items, x, y, maxW) {
    // items: [{name, color, dash}]; laid out in rows from (x, y)
    let out = "", cx = x, cy = y;
    for (const it of items) {
      const tw = 22 + it.name.length * 6.6 + 14;
      if (cx + tw > x + maxW && cx > x) { cx = x; cy += 16; }
      out += it.box
        ? `<rect x="${cx}" y="${cy - 8}" width="12" height="10" rx="2" fill="${it.color}"/>`
        : `<line x1="${cx}" y1="${cy - 3}" x2="${cx + 16}" y2="${cy - 3}" stroke="${it.color}" stroke-width="2.5" ${it.dash ? 'stroke-dasharray="5 3"' : ""}/>`;
      out += `<text x="${cx + 20}" y="${cy + 1}" font-size="11.5" fill="${INK}">${esc(it.name)}</text>`;
      cx += tw;
    }
    return { svg: out, bottom: cy + 8 };
  }

  // ---------------------------------------------------------------- lines / CDFs / time series
  // o: {title, subtitle, xLabel, yLabel, series:[{name, points:[[x,y]...], color?, dash?, step?}],
  //     marks:[{t,label}], yMin, yMax, xMin, xMax, logX, area (stack the series), errors (points [x,y,sd])}
  function line(o) {
    const id = "c" + (++seq); o._id = id;
    const w = o.width || W, h = o.height || H;
    const series = (o.series || []).filter(s => s.points && s.points.some(p => p[1] != null));
    if (!series.length) return empty(o, w, h);
    series.forEach((s, i) => { s.color = s.color || color(i); });
    const leg = series.length > 1 ? legend(series.map(s => ({ name: s.name, color: s.color, dash: s.dash, box: o.area })), 16, o.subtitle ? 60 : 44, w - 32) : { svg: "", bottom: o.subtitle ? 48 : 34 };
    const L = 62, R = 18, T = leg.bottom + 10, B = 46;
    // stacked areas: cumulative y
    let draw = series;
    if (o.area) {
      const xs = series[0].points.map(p => p[0]); let acc = xs.map(() => 0);
      draw = series.map(s => { const lo = acc.slice(); acc = acc.map((v, i) => v + ((s.points[i] || [0, 0])[1] || 0)); return Object.assign({}, s, { lo, hi: acc.slice(), xs }); });
    }
    let xmin = Infinity, xmax = -Infinity, ymin = Infinity, ymax = -Infinity;
    for (const s of draw) {
      s.points.forEach((p, i) => {
        if (p[1] == null) return;
        const x = o.logX ? Math.log10(Math.max(p[0], 1e-3)) : p[0];
        xmin = Math.min(xmin, x); xmax = Math.max(xmax, x);
        const y = o.area ? s.hi[i] : p[1];
        ymin = Math.min(ymin, o.errors ? p[1] - (p[2] || 0) : y); ymax = Math.max(ymax, o.errors ? p[1] + (p[2] || 0) : y);
      });
    }
    if (o.xMin != null) xmin = o.logX ? Math.log10(o.xMin) : o.xMin;
    if (o.xMax != null) xmax = o.logX ? Math.log10(o.xMax) : o.xMax;
    ymin = o.yMin != null ? o.yMin : Math.min(0, ymin);
    if (o.yMax != null) ymax = o.yMax;
    if (o.errors && xmin === xmax) { xmin -= 1; xmax += 1; }
    if (o.errors) { const pad = (xmax - xmin) * 0.06; xmin -= pad; xmax += pad; }
    const yt = ticks(ymin, ymax, 5), xt = o.logX ? null : ticks(xmin, xmax, 7);
    const y0 = yt.lo, y1 = yt.hi, x0 = o.logX ? xmin : (o.errors ? xmin : xt.lo), x1 = o.logX ? xmax : (o.errors ? xmax : xt.hi);
    const X = v => L + ((o.logX ? Math.log10(Math.max(v, 1e-3)) : v) - x0) / ((x1 - x0) || 1) * (w - L - R);
    const Y = v => h - B - (v - y0) / ((y1 - y0) || 1) * (h - T - B);
    let g = "";
    for (const v of yt.ticks) g += `<line x1="${L}" x2="${w - R}" y1="${Y(v)}" y2="${Y(v)}" stroke="${GRID}"/><text x="${L - 8}" y="${Y(v) + 4}" font-size="11" fill="${INK2}" text-anchor="end">${fmtNum(v)}</text>`;
    const xtv = o.logX ? logTicks(xmin, xmax) : (o.errors ? (o.xTicks || [...new Set(draw.flatMap(s => s.points.map(p => p[0])))]) : xt.ticks);
    for (const v of xtv) {
      const px = o.logX ? L + (Math.log10(v) - x0) / ((x1 - x0) || 1) * (w - L - R) : X(v);
      if (px < L - 1 || px > w - R + 1) continue;
      g += `<line x1="${px}" x2="${px}" y1="${h - B}" y2="${h - B + 4}" stroke="${AXIS}"/><text x="${px}" y="${h - B + 17}" font-size="11" fill="${INK2}" text-anchor="middle">${fmtNum(v)}</text>`;
    }
    g += `<line x1="${L}" x2="${w - R}" y1="${h - B}" y2="${h - B}" stroke="${AXIS}"/>`;
    if (o.xLabel) g += `<text x="${(L + w - R) / 2}" y="${h - 8}" font-size="11.5" fill="${INK2}" text-anchor="middle">${esc(o.xLabel)}</text>`;
    if (o.yLabel) g += `<text transform="translate(14 ${(T + h - B) / 2}) rotate(-90)" font-size="11.5" fill="${INK2}" text-anchor="middle">${esc(o.yLabel)}</text>`;
    // fault marks
    (o.marks || []).forEach((m, i) => {
      const px = X(m.t); if (px < L || px > w - R) return;
      g += `<line x1="${px}" x2="${px}" y1="${T}" y2="${h - B}" stroke="#7a7a7a" stroke-dasharray="3 3" stroke-width="1"><title>${esc(m.label)} at ${fmtNum(m.t)} s</title></line>`;
      g += `<text x="${px + 3}" y="${T + 10 + (i % 3) * 11}" font-size="9.5" fill="${INK2}">${esc(m.label)}</text>`;
    });
    // series
    for (const s of draw) {
      if (o.area) {
        let d = "";
        s.xs.forEach((x, i) => { d += (i ? "L" : "M") + X(x).toFixed(1) + " " + Y(s.hi[i]).toFixed(1); });
        for (let i = s.xs.length - 1; i >= 0; i--) d += "L" + X(s.xs[i]).toFixed(1) + " " + Y(s.lo[i]).toFixed(1);
        g += `<path d="${d}Z" fill="${s.color}" fill-opacity="0.85" stroke="${SURF}" stroke-width="1"/>`;
        continue;
      }
      let d = "", started = false, prevY = null;
      for (const p of s.points) {
        if (p[1] == null) { started = false; continue; }
        const px = X(p[0]).toFixed(1), py = Y(p[1]).toFixed(1);
        if (!started) { d += `M${px} ${py}`; started = true; }
        else if (s.step) d += `H${px}V${py}`;
        else d += `L${px} ${py}`;
        prevY = py;
      }
      g += `<path d="${d}" fill="none" stroke="${s.color}" stroke-width="2" stroke-linejoin="round" ${s.dash ? 'stroke-dasharray="6 4"' : ""}/>`;
      if (o.errors) {
        for (const p of s.points) {
          if (p[1] == null) continue;
          const px = X(p[0]), sd = p[2] || 0;
          g += `<line x1="${px}" x2="${px}" y1="${Y(p[1] - sd)}" y2="${Y(p[1] + sd)}" stroke="${s.color}" stroke-width="1.5"/>`
            + `<line x1="${px - 5}" x2="${px + 5}" y1="${Y(p[1] - sd)}" y2="${Y(p[1] - sd)}" stroke="${s.color}" stroke-width="1.5"/>`
            + `<line x1="${px - 5}" x2="${px + 5}" y1="${Y(p[1] + sd)}" y2="${Y(p[1] + sd)}" stroke="${s.color}" stroke-width="1.5"/>`
            + `<circle cx="${px}" cy="${Y(p[1])}" r="4.5" fill="${s.color}" stroke="${SURF}" stroke-width="2"><title>${esc(s.name)}: ${fmtNum(p[0])} -> ${fmtNum(p[1])} ± ${fmtNum(sd)} (${p[3] || "?"} runs)</title></circle>`;
        }
      }
    }
    g += `<g class="hover-layer"></g>`;
    reg[id] = { o, draw, X, Y, L, R, T, B, w, h, x0, x1 };
    return frame(o, w, h, leg.svg + g);
  }
  function logTicks(a, b) { const out = []; for (let e = Math.floor(a); e <= Math.ceil(b); e++) for (const m of [1, 2, 5]) { const v = m * Math.pow(10, e); if (Math.log10(v) >= a - 1e-9 && Math.log10(v) <= b + 1e-9) out.push(v); } return out; }

  // ---------------------------------------------------------------- bars
  // o: {title, subtitle, categories:[...], groups:[{name, values:[...], errors:[...]}], yLabel, stacked, horizontal?}
  function bars(o) {
    const id = "c" + (++seq); o._id = id;
    const w = o.width || W, h = o.height || H;
    const cats = o.categories || [], groups = (o.groups || []).filter(gr => gr.values && gr.values.some(v => v != null));
    if (!cats.length || !groups.length) return empty(o, w, h);
    groups.forEach((gr, i) => { gr.color = gr.color || color(i); });
    const leg = groups.length > 1 ? legend(groups.map(gr => ({ name: gr.name, color: gr.color, box: true })), 16, o.subtitle ? 60 : 44, w - 32) : { svg: "", bottom: o.subtitle ? 48 : 34 };
    const L = 62, R = 18, T = leg.bottom + 10, B = 58;
    let ymax = 0;
    cats.forEach((_, ci) => {
      if (o.stacked) ymax = Math.max(ymax, groups.reduce((a, gr) => a + (gr.values[ci] || 0), 0));
      else groups.forEach(gr => { ymax = Math.max(ymax, (gr.values[ci] || 0) + ((gr.errors || [])[ci] || 0)); });
    });
    if (o.yMax != null) ymax = o.yMax;
    const yt = ticks(0, ymax || 1, 5), y1 = yt.hi;
    const Y = v => h - B - v / (y1 || 1) * (h - T - B);
    const band = (w - L - R) / cats.length, inner = band * 0.72, bw = o.stacked ? inner : inner / groups.length;
    let g = "";
    for (const v of yt.ticks) g += `<line x1="${L}" x2="${w - R}" y1="${Y(v)}" y2="${Y(v)}" stroke="${GRID}"/><text x="${L - 8}" y="${Y(v) + 4}" font-size="11" fill="${INK2}" text-anchor="end">${fmtNum(v)}</text>`;
    cats.forEach((c, ci) => {
      const bx = L + ci * band + (band - inner) / 2;
      let acc = 0;
      groups.forEach((gr, gi) => {
        const v = gr.values[ci]; if (v == null) return;
        const x = o.stacked ? bx : bx + gi * bw, top = o.stacked ? Y(acc + v) : Y(v), bot = o.stacked ? Y(acc) : Y(0);
        const hgt = Math.max(0, bot - top - (o.stacked && acc > 0 ? 2 : 0));
        const r = Math.min(4, hgt / 2, (bw - 2) / 2);
        const tip = `${c} - ${gr.name}: ${fmtNum(v)}${(gr.errors || [])[ci] != null ? " ± " + fmtNum(gr.errors[ci]) : ""}${o.unit ? " " + o.unit : ""}`;
        g += `<path d="M${x + 1} ${bot}V${top + r}Q${x + 1} ${top} ${x + 1 + r} ${top}H${x + bw - 1 - r}Q${x + bw - 1} ${top} ${x + bw - 1} ${top + r}V${bot}Z" fill="${gr.color}"><title>${esc(tip)}</title></path>`;
        const e = (gr.errors || [])[ci];
        if (e && !o.stacked) {
          const cx = x + bw / 2;
          g += `<line x1="${cx}" x2="${cx}" y1="${Y(v - e)}" y2="${Y(v + e)}" stroke="${INK}" stroke-width="1.3"/><line x1="${cx - 4}" x2="${cx + 4}" y1="${Y(v + e)}" y2="${Y(v + e)}" stroke="${INK}" stroke-width="1.3"/><line x1="${cx - 4}" x2="${cx + 4}" y1="${Y(v - e)}" y2="${Y(v - e)}" stroke="${INK}" stroke-width="1.3"/>`;
        }
        if (o.labels && !o.stacked) g += `<text x="${x + bw / 2}" y="${top - 5 - (e ? 0 : 0)}" font-size="10" fill="${INK}" text-anchor="middle">${fmtNum(v)}</text>`;
        acc += v;
      });
      const lbl = String(c).length > 16 ? String(c).slice(0, 15) + "…" : String(c);
      g += `<text x="${L + ci * band + band / 2}" y="${h - B + 16}" font-size="11" fill="${INK2}" text-anchor="middle">${esc(lbl)}</text>`;
    });
    g += `<line x1="${L}" x2="${w - R}" y1="${h - B}" y2="${h - B}" stroke="${AXIS}"/>`;
    if (o.xLabel) g += `<text x="${(L + w - R) / 2}" y="${h - 10}" font-size="11.5" fill="${INK2}" text-anchor="middle">${esc(o.xLabel)}</text>`;
    if (o.yLabel) g += `<text transform="translate(14 ${(T + h - B) / 2}) rotate(-90)" font-size="11.5" fill="${INK2}" text-anchor="middle">${esc(o.yLabel)}</text>`;
    return frame(o, w, h, leg.svg + g);
  }

  function empty(o, w, h) {
    return frame(o, w, h, `<text x="${w / 2}" y="${h / 2}" font-size="13" fill="${INK2}" text-anchor="middle">${esc(o.emptyText || "no data in the selected runs")}</text>`);
  }

  // ---------------------------------------------------------------- hover (crosshair + tooltip)
  function hover(container) {
    container.querySelectorAll("svg[data-chart]").forEach(svg => {
      const c = reg[svg.dataset.chart]; if (!c || c.o.area === undefined && !c.draw) return;
      if (c.o.errors) return; // points carry their own <title>
      const layer = svg.querySelector(".hover-layer"); if (!layer) return;
      const tip = document.getElementById("tip");
      svg.addEventListener("mousemove", e => {
        const r = svg.getBoundingClientRect(), sx = (e.clientX - r.left) * c.w / r.width;
        if (sx < c.L || sx > c.w - c.R) { layer.innerHTML = ""; if (tip) tip.style.display = "none"; return; }
        let lines = [], xv = null, best = null;
        for (const s of c.draw) {
          let bi = -1, bd = Infinity;
          s.points.forEach((p, i) => { if (p[1] == null) return; const d = Math.abs(c.X(p[0]) - sx); if (d < bd) { bd = d; bi = i; } });
          if (bi < 0) continue;
          const p = s.points[bi]; xv = p[0]; best = c.X(p[0]);
          const yv = c.o.area ? s.hi[bi] : p[1];
          lines.push(`<span style="color:${s.color}">&#9632;</span> ${esc(s.name)}: <b>${fmtNum(p[1])}</b>`);
          layer.innerHTML = "";
          s._dot = [c.X(p[0]), c.Y(yv), s.color];
        }
        let dots = `<line x1="${best}" x2="${best}" y1="${c.T}" y2="${c.h - c.B}" stroke="#bbb"/>`;
        for (const s of c.draw) if (s._dot) dots += `<circle cx="${s._dot[0]}" cy="${s._dot[1]}" r="4" fill="${s._dot[2]}" stroke="#fff" stroke-width="2"/>`;
        layer.innerHTML = dots;
        if (tip) {
          tip.innerHTML = `<div class="tt-h">${esc(c.o.xLabel || "x")}: ${fmtNum(xv)}</div>` + lines.join("<br>");
          tip.style.display = "block"; tip.style.left = (e.clientX + 14) + "px"; tip.style.top = (e.clientY + 14) + "px";
        }
      });
      svg.addEventListener("mouseleave", () => { layer.innerHTML = ""; if (tip) tip.style.display = "none"; });
    });
  }

  // ---------------------------------------------------------------- export
  function svgText(svg) {
    const clone = svg.cloneNode(true);
    const hl = clone.querySelector(".hover-layer"); if (hl) hl.innerHTML = "";
    return '<?xml version="1.0" encoding="UTF-8"?>\n' + new XMLSerializer().serializeToString(clone);
  }
  function png(svg, scale = 2) {
    return new Promise((res, rej) => {
      const txt = svgText(svg), img = new Image();
      const w = +svg.getAttribute("width"), h = +svg.getAttribute("height");
      img.onload = () => {
        const cv = document.createElement("canvas"); cv.width = w * scale; cv.height = h * scale;
        const g = cv.getContext("2d"); g.fillStyle = "#fff"; g.fillRect(0, 0, cv.width, cv.height);
        g.drawImage(img, 0, 0, cv.width, cv.height); res(cv.toDataURL("image/png"));
      };
      img.onerror = rej;
      img.src = "data:image/svg+xml;charset=utf-8," + encodeURIComponent(txt);
    });
  }
  function download(name, href) { const a = document.createElement("a"); a.href = href; a.download = name; document.body.appendChild(a); a.click(); a.remove(); }

  return { line, bars, hover, svgText, png, download, color, fmtNum, PAL };
})();
