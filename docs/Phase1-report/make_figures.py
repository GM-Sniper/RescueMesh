"""Draws the report's data figures as PNGs (for the Google Doc) from figure-data/ and the raw CSVs.

usage: python make_figures.py FINAL_RESULTS_DIR
FINAL_RESULTS_DIR = the unzipped "Final Results" folder (only Figure 5 reads it).
"""
import csv, glob, json, os, sys
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = os.path.dirname(os.path.abspath(__file__))
DATA = os.path.join(HERE, "figure-data")
OUT = os.path.join(HERE, "figures")
os.makedirs(OUT, exist_ok=True)

SURFACE, INK, INK2, GRID = "#fcfcfb", "#0b0b0b", "#52514e", "#e4e3df"
C1, C2, C3 = "#2a78d6", "#eb6834", "#1baf7a"          # validated categorical slots 1-3, fixed order
NODE = {1: C1, 2: C2, 3: C3}
RUN = {"ramp-10": C1, "ramp-50": C2, "ramp-100": C3}
RUN_SRC = {"ramp-10": "Run 2 (10 res.)", "ramp-50": "Run 5 (50 res.)", "ramp-100": "Run 4 (100 res.)"}

plt.rcParams.update({
    "figure.facecolor": SURFACE, "axes.facecolor": SURFACE, "savefig.facecolor": SURFACE,
    "axes.edgecolor": GRID, "axes.labelcolor": INK2, "xtick.color": INK2, "ytick.color": INK2,
    "text.color": INK, "font.size": 10, "axes.titlesize": 11, "axes.titleweight": "bold",
    "axes.grid": True, "grid.color": GRID, "grid.linewidth": 0.8, "axes.axisbelow": True,
    "axes.spines.top": False, "axes.spines.right": False, "legend.frameon": False,
    "lines.linewidth": 2, "lines.markersize": 6,
})

def save(fig, name):
    fig.savefig(os.path.join(OUT, name), dpi=200, bbox_inches="tight")
    plt.close(fig)
    print("wrote", name)

def ramp_rows():
    rows = list(csv.DictReader(open(os.path.join(DATA, "fig6-7-latency-throughput-by-clients.csv"))))
    by = {}
    for r in rows:
        for key, src in RUN_SRC.items():
            if r["run"].startswith(src.split(" (")[0]):
                by.setdefault(key, []).append(r)
    return by

# ---------- Figure 6: latency percentiles vs clients (small multiples, one per percentile) ----------
by = ramp_rows()
fig, axes = plt.subplots(1, 3, figsize=(11, 3.6), sharey=True)
for ax, (col, title) in zip(axes, [("p50_ms", "p50"), ("p95_ms", "p95"), ("p99_ms", "p99")]):
    for key in ["ramp-10", "ramp-50", "ramp-100"]:
        xs = [int(r["clients_total"]) for r in by[key]]
        ys = [float(r[col]) for r in by[key]]
        ax.plot(xs, ys, marker="o", color=RUN[key], label=key)
        if col == "p50_ms":
            ax.annotate(f"{ys[-1]:,.0f}", (xs[-1], ys[-1]), textcoords="offset points", xytext=(6, 0),
                        va="center", fontsize=8, color=INK2)
    ax.set_xscale("log", base=2); ax.set_yscale("log")
    ax.set_xticks([6, 12, 24, 48, 96]); ax.set_xticklabels(["6", "12", "24", "48", "96"])
    ax.set_title(f"{title} latency"); ax.set_xlabel("concurrent clients")
axes[0].set_ylabel("latency (ms, log scale)")
axes[0].legend(title="resources", loc="upper left", fontsize=8, title_fontsize=8)
fig.suptitle("Figure 6. Latency percentiles against concurrent clients", x=0.01, ha="left", fontweight="bold")
save(fig, "fig6-latency-vs-clients.png")

# ---------- Figure 7: throughput vs clients, saturation marked ----------
fig, ax = plt.subplots(figsize=(7, 4))
for key in ["ramp-10", "ramp-50", "ramp-100"]:
    xs = [int(r["clients_total"]) for r in by[key]]
    ys = [float(r["throughput_ok_per_s"]) for r in by[key]]
    ax.plot(xs, ys, marker="o", color=RUN[key], label=key)
    ax.annotate(f"{key}: {ys[-1]:,.0f}/s", (xs[-1], ys[-1]), textcoords="offset points", xytext=(6, 0),
                va="center", fontsize=8, color=INK2)
sat = [float(r["throughput_ok_per_s"]) for r in by["ramp-100"]]
ax.axhspan(min(sat), max(sat), color=GRID, alpha=0.6, lw=0)
ax.annotate("ramp-100 saturated: 161-168 req/s from 6 clients", (6, min(sat)), textcoords="offset points", xytext=(4, -16),
            fontsize=8, color=INK2)
ax.set_ylim(0, None)
ax.set_xscale("log", base=2); ax.set_xticks([6, 12, 24, 48, 96]); ax.set_xticklabels(["6", "12", "24", "48", "96"])
ax.set_xlim(5, 200)
ax.set_xlabel("concurrent clients (3 client machines)"); ax.set_ylabel("successful requests per second")
ax.legend(title="resources", loc="upper left", fontsize=8, title_fontsize=8)
ax.set_title("Figure 7. Throughput against concurrent clients", loc="left")
save(fig, "fig7-throughput-vs-clients.png")

# ---------- Figure 8: win share per node ----------
rows = list(csv.DictReader(open(os.path.join(DATA, "fig8-win-share.csv"))))
whole = {r["run"]: r for r in rows if r["scope"] == "whole run"}
bars = [
    ("Uniform load, 100 resources", [float(whole["Run 4 (100 res.)"][f"node{n}_pct"]) for n in (1, 2, 3)], whole["Run 4 (100 res.)"]["jain"]),
    ("Uniform load, 50 resources", [float(whole["Run 5 (50 res.)"][f"node{n}_pct"]) for n in (1, 2, 3)], whole["Run 5 (50 res.)"]["jain"]),
    ("79-min run with 147 mutes", [float(whole["Final lab-500k (with faults)"][f"node{n}_pct"]) for n in (1, 2, 3)], whole["Final lab-500k (with faults)"]["jain"]),
    ("Node 2 loaded (E3, single machine)", [38.0, 24.0, 38.0], "0.962"),   # mean of 3 repeats, e3-local/runs/e3-loaded-r*
]
fig, ax = plt.subplots(figsize=(8, 3.4))
for i, (label, shares, j) in enumerate(bars):
    left = 0
    for n, s in zip((1, 2, 3), shares):
        ax.barh(i, s - 0.6, left=left + 0.3, color=NODE[n], height=0.6, label=f"node {n}" if i == 0 else None)
        ax.text(left + s / 2, i, f"{s:.0f}%", ha="center", va="center", fontsize=8,
                color="white" if n == 1 else INK)
        left += s
    ax.text(101, i, f"Jain {float(j):.3f}", va="center", fontsize=8, color=INK2)
ax.axvline(100 / 3, color=INK2, lw=1, ls=":"); ax.axvline(200 / 3, color=INK2, lw=1, ls=":")
ax.set_yticks(range(len(bars))); ax.set_yticklabels([b[0] for b in bars]); ax.invert_yaxis()
ax.set_xlim(0, 115); ax.set_xticks([0, 33.3, 66.7, 100]); ax.set_xticklabels(["0", "33%", "67%", "100%"])
ax.grid(axis="y", visible=False)
ax.legend(ncol=3, loc="lower center", bbox_to_anchor=(0.45, 1.0), fontsize=8)
ax.set_title("Figure 8. Share of elections won by each node", loc="left", pad=24)
save(fig, "fig8-win-share.png")

# ---------- Figure 5b: latency before / during / after a mute ----------
rows = list(csv.DictReader(open(os.path.join(DATA, "fig5b-latency-around-failures.csv"))))
fig, ax = plt.subplots(figsize=(7, 2.8))
marks = [("p50_ms", "o", "p50"), ("p95_ms", "s", "p95"), ("p99_ms", "D", "p99")]
for i, r in enumerate(rows):
    for col, m, lab in marks:
        v = float(r[col])
        ax.plot(v, i, marker=m, color=C1, ls="none", markersize=7, label=lab if i == 0 else None,
                markerfacecolor=C1 if lab == "p50" else SURFACE, markeredgewidth=1.6)
        ax.annotate(f"{v:,.0f}", (v, i), textcoords="offset points", xytext=(0, -14 if lab == "p99" else 8), ha="center", fontsize=8, color=INK2)
ax.set_xscale("log"); ax.set_xlim(8, 700)
ax.set_yticks(range(len(rows)))
ax.set_yticklabels([f"{r['window']} ({int(r['requests']):,} req.)" for r in rows]); ax.invert_yaxis(); ax.set_ylim(2.6, -0.6)
ax.set_xlabel("latency (ms, log scale)"); ax.grid(axis="y", visible=False)
ax.legend(ncol=3, loc="lower center", bbox_to_anchor=(0.5, 1.0), fontsize=8)
ax.set_title("Figure 5b. Latency before, during and after a mute (147 mutes)", loc="left", pad=22)
save(fig, "fig5b-latency-around-mutes.png")

# ---------- Figure 9: detection and recovery per mute ----------
pm = list(csv.DictReader(open(os.path.join(DATA, "fig9-per-mute-final.csv"))))
fig, axes = plt.subplots(1, 3, figsize=(12, 3.2))
series = [("detection_ms", 1000, "detection (s)", "suspected after 1.5 s of silence"),
          ("failover_median_s", 1, "failover, median per mute (s)", "2 s client deadline"),
          ("recovery_ms", 1000, "recovery (s)", "ready again after the mute")]
for ax, (col, div, lab, note) in zip(axes, series):
    vals = [float(r[col]) / div for r in pm if r[col] not in ("", "None")]
    ax.hist(vals, bins=20, color=C1, edgecolor=SURFACE, linewidth=1)
    med = sorted(vals)[len(vals) // 2]
    ax.axvline(med, color=INK, lw=1, ls="--")
    ax.text(med, 1.01, f"median {med:.2f} s", transform=ax.get_xaxis_transform(), ha="center", va="bottom", fontsize=8)
    ax.set_xlabel(lab)
axes[0].set_ylabel("mutes")
fig.suptitle("Figure 9. Detection, failover and recovery across 147 mutes", x=0.01, ha="left", fontweight="bold", y=1.04)
save(fig, "fig9-detection-failover-recovery.png")

# ---------- Figure 10: stability over the 79-minute run (two panels, no dual axis) ----------
w = list(csv.DictReader(open(os.path.join(DATA, "fig10-final-10min-windows.csv"))))[:-1]   # last window is partial
x = [r["window_min"] for r in w]
fig, axes = plt.subplots(1, 2, figsize=(11, 3.2))
axes[0].plot(x, [float(r["p50_ms"]) for r in w], marker="o", color=C1, label="p50")
axes[0].plot(x, [float(r["p99_ms"]) for r in w], marker="o", color=C2, label="p99")
for lab, col, c in [("p50", "p50_ms", C1), ("p99", "p99_ms", C2)]:
    axes[0].annotate(lab, (len(x) - 1, float(w[-1][col])), textcoords="offset points", xytext=(6, 0), va="center", fontsize=8, color=INK2)
axes[0].set_yscale("log"); axes[0].set_yticks([10, 20, 50, 100, 200, 400]); axes[0].set_yticklabels(["10", "20", "50", "100", "200", "400"]); axes[0].minorticks_off(); axes[0].set_ylabel("latency (ms, log scale)"); axes[0].set_title("Latency per 10-minute window", loc="left")
axes[1].plot(x, [float(r["ok_per_s"]) for r in w], marker="o", color=C1)
axes[1].set_ylim(0, 120); axes[1].set_ylabel("successful requests per second"); axes[1].set_title("Throughput per 10-minute window", loc="left")
for ax in axes:
    ax.set_xlabel("minutes into the run"); ax.tick_params(axis="x", labelsize=8)
fig.suptitle("Figure 10. Stability over the 79-minute run (500,001 requests)", x=0.01, ha="left", fontweight="bold", y=1.04)
save(fig, "fig10-stability.png")

# ---------- Figure 11: store cost under load (Table 6 companion) ----------
t6 = list(csv.DictReader(open(os.path.join(DATA, "table6-state-cost-by-clients.csv"))))
fig, axes = plt.subplots(1, 2, figsize=(11, 3.4))
for key, src in [("ramp-50", "Run 5"), ("ramp-100", "Run 4")]:
    rs = [r for r in t6 if r["run"].startswith(src)]
    xs = [int(r["clients_total"]) for r in rs]
    axes[0].plot(xs, [float(r["snapshot_p50_ms"]) for r in rs], marker="o", color=RUN[key], label=key)
    axes[1].plot(xs, [float(r["resource_taken_pct"]) for r in rs], marker="o", color=RUN[key], label=key)
    axes[1].annotate(f"{float(rs[-1]['resource_taken_pct']):.0f}%", (xs[-1], float(rs[-1]["resource_taken_pct"])),
                     textcoords="offset points", xytext=(6, 0), va="center", fontsize=8, color=INK2)
axes[0].set_ylabel("snapshot p50 (ms)"); axes[0].set_title("Snapshot time on the winning node", loc="left")
axes[1].set_ylabel("% of commit attempts"); axes[1].set_title("Commits rejected as resource taken", loc="left")
for ax in axes:
    ax.set_xscale("log", base=2); ax.set_xticks([6, 12, 24, 48, 96]); ax.set_xticklabels(["6", "12", "24", "48", "96"])
    ax.set_xlabel("concurrent clients"); ax.set_ylim(bottom=0)
axes[0].legend(title="resources", fontsize=8, title_fontsize=8)
fig.suptitle("Figure 11. Commit-path cost against concurrent clients", x=0.01, ha="left", fontweight="bold", y=1.04)
save(fig, "fig11-commit-path-cost.png")

# ---------- Figure 12: load imbalance (E3), node 2's share by stage, 3 repeats each ----------
rows = list(csv.DictReader(open(os.path.join(DATA, "fig12-load-imbalance.csv"))))
fig, ax = plt.subplots(figsize=(7, 3.8))
for kind, color, label in [("uniform", C1, "uniform load"), ("loaded", C2, "node 2 given ~10 ms extra planning")]:
    rs = [r for r in rows if r["run"] == kind and r["stage"] != "all"]
    xs = sorted({int(r["clients_total"]) for r in rs})
    means = []
    for x in xs:
        vals = [float(r["node2_pct"]) for r in rs if int(r["clients_total"]) == x]
        ax.scatter([x] * len(vals), vals, color=color, s=24, alpha=0.6, lw=0)
        means.append(sum(vals) / len(vals))
    ax.plot(xs, means, color=color, marker="o", label=label)
    ax.annotate(f"{means[-1]:.0f}%", (xs[-1], means[-1]), textcoords="offset points", xytext=(8, 8 if kind == "uniform" else 0), va="center", fontsize=8, color=INK2)
ax.axhline(100 / 3, color=INK2, lw=1, ls=":")
ax.annotate("even share 33%", (3, 100 / 3), textcoords="offset points", xytext=(0, 4), fontsize=8, color=INK2)
ax.set_xscale("log", base=2); ax.set_xticks([3, 6, 12]); ax.set_xticklabels(["3", "6", "12"]); ax.set_xlim(2.6, 16)
ax.set_ylim(0, 45); ax.set_xlabel("concurrent clients (3 client processes)"); ax.set_ylabel("node 2 share of elections won (%)")
ax.legend(loc="lower right", fontsize=8)
ax.set_title("Figure 12. Load imbalance: node 2's share of wins (3 repeats each)", loc="left")
save(fig, "fig12-load-imbalance.png")

# ---------- Figure 5: timeline of one real mute (node 1, 12.2 s, lab-500k) ----------
if len(sys.argv) > 1:
    F = sys.argv[1]
    fid = "auto-s42-r43-1793822818494"
    ev = {}
    for p in glob.glob(os.path.join(F, "Node *", "faults-node*.csv")):
        for r in csv.DictReader(open(p)):
            if r["fault_id"] == fid:
                ev[r["event"]] = int(r["wall_ts_us"])
    start, end, ready = ev["MUTE_START"], ev["MUTE_END"], ev["READY"]
    downs = []
    for p in glob.glob(os.path.join(F, "Node *", "faults-node*.csv")):
        for r in csv.DictReader(open(p)):
            if r["event"] == "PEER_DOWN" and r["peer_id"] == "1" and start <= int(r["wall_ts_us"]) <= end:
                downs.append(int(r["wall_ts_us"]))
    det = min(downs)
    lo, hi = start - 8e6, end + 8e6
    pts = {1: [], 2: []}
    for p in glob.glob(os.path.join(F, "Client *", "*.csv")):
        for r in csv.DictReader(open(p)):
            s = int(r["timestamp"]) * 1000
            if lo <= s <= hi:
                pts[min(int(r["attempts"]), 2)].append(((s - start) / 1e6, int(r["latency_us"]) / 1000))
    fig, ax = plt.subplots(figsize=(10, 4))
    ax.axvspan(0, (end - start) / 1e6, color=GRID, alpha=0.7, lw=0)
    ax.scatter(*zip(*pts[1]), s=6, color=C1, alpha=0.5, lw=0, label="answered on the first attempt")
    ax.scatter(*zip(*pts[2]), s=22, color=C2, lw=0, label="answered after a retry")
    for t, lab, side in [(0, "mute starts", -2), ((det - start) / 1e6, f"detected +{(det - start) / 1e6:.2f} s", -2),
                         ((end - start) / 1e6, "mute ends", -2), ((ready - start) / 1e6, f"ready +{(ready - end) / 1e6:.2f} s after the end", 10)]:
        ax.axvline(t, color=INK2, lw=1, ls="--")
        ax.annotate(lab, (t, 5000), rotation=90, va="top", ha="right" if side < 0 else "left", fontsize=8, color=INK2, xytext=(side, 0), textcoords="offset points")
    ax.set_yscale("log"); ax.set_ylim(5, 6000)
    ax.set_xlabel("seconds from the start of the mute (node 1 silent for 12.2 s)"); ax.set_ylabel("request latency (ms, log scale)")
    ax.legend(loc="upper left", bbox_to_anchor=(0.0, -0.18), ncol=2, fontsize=8)
    ax.set_title("Figure 5. One failure from detection to readiness (lab-500k)", loc="left")
    save(fig, "fig5-failure-timeline.png")
