"""Draws the architecture diagram (Figure 1) as figures/arch.png."""
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "figures", "arch.png")

SURFACE, INK, INK2, LINE = "#fcfcfb", "#0b0b0b", "#52514e", "#8a8984"
BLUE, ORANGE, AQUA = "#2a78d6", "#eb6834", "#1baf7a"           # node, client, storage (validated slots 1-3)
BLUE_BG, ORANGE_BG, AQUA_BG, MACH_BG = "#e8f0fb", "#fdeee7", "#e6f6f0", "#f3f2ef"

fig, ax = plt.subplots(figsize=(16, 11))
fig.patch.set_facecolor(SURFACE); ax.set_facecolor(SURFACE)
ax.set_xlim(0, 160); ax.set_ylim(-10, 104); ax.axis("off")

def box(x, y, w, h, fc, ec, lw=1.5, r=1.2, z=1):
    ax.add_patch(FancyBboxPatch((x, y), w, h, boxstyle=f"round,pad=0,rounding_size={r}", fc=fc, ec=ec, lw=lw, zorder=z))

def block(x, y, w, h, text, ec, size=10, z=3):
    box(x, y, w, h, "white", ec, lw=1.3, r=0.8, z=z)
    ax.text(x + w / 2, y + h / 2, text, ha="center", va="center", fontsize=size, color=INK, zorder=z + 1)

def arrow(a, b, color=LINE, lw=1.6, ls="-", cs="arc3,rad=0", both=False, head=True, z=2):
    style = "<|-|>" if both else ("-|>" if head else "-")
    ax.add_patch(FancyArrowPatch(a, b, arrowstyle=style, mutation_scale=13, color=color, lw=lw,
                                 linestyle=ls, connectionstyle=cs, zorder=z, shrinkA=0, shrinkB=0))

ax.text(1, 102, "Figure 1. Overall architecture", fontsize=15, weight="bold", color=INK, va="center")

# ---------------- client machines ----------------
cx = [6, 58, 110]
for i, x in enumerate(cx):
    box(x, 82, 44, 15, ORANGE_BG, ORANGE, lw=1.8)
    ax.text(x + 22, 94.6, f"Client machine {'ABC'[i]}", ha="center", va="center", fontsize=12, weight="bold", color=INK)
    block(x + 2, 84, 18, 7.5, "Simulated users\n(load generator)", ORANGE, size=9.5)
    block(x + 24, 84, 18, 7.5, "Client middleware\n(fan-out, retry)", ORANGE, size=9.5)
    arrow((x + 20, 87.75), (x + 24, 87.75), color=ORANGE)

# multicast bus: every client reaches every node
bus_y = 78
mx = [4, 57, 110]
xs = [x + 33 for x in cx] + [x + 30 for x in mx]
ax.plot([min(xs), max(xs)], [bus_y, bus_y], color=ORANGE, lw=2.4, zorder=2, solid_capstyle="round")
for x in cx:
    arrow((x + 33, 84), (x + 33, bus_y), color=ORANGE, lw=1.8, head=False)
ax.text(80, bus_y + 1.4, "Submit / ResolveIncident, multicast to all three nodes (gRPC)", ha="center", va="bottom",
        fontsize=10, color=INK2, bbox=dict(fc=SURFACE, ec="none", pad=2), zorder=6)

# ---------------- cloud machines ----------------
for i, x in enumerate(mx):
    box(x, 6, 46, 64, MACH_BG, LINE, lw=1.2, r=1.5, z=0)
    ax.text(x + 2, 67.8, f"Cloud machine {i + 1}", ha="left", va="center", fontsize=11.5, weight="bold", color=INK)
    # node process
    box(x + 2, 36, 42, 29, BLUE_BG, BLUE, lw=1.8)
    ax.text(x + 23, 62.4, f"Node {i + 1}", ha="center", va="center", fontsize=11.5, weight="bold", color=INK)
    names = [("gRPC service", "Mute gate"), ("Election", "Load collector"),
             ("Failure detector", "Readiness rule"), ("Planner", "Commit path")]
    for r, (a, b) in enumerate(names):
        y = 54.5 - r * 5.5
        block(x + 4, y, 18.5, 4.3, a, BLUE, size=9.5)
        block(x + 23.5, y, 18.5, 4.3, b, BLUE, size=9.5)
    arrow((x + 30, bus_y), (x + 30, 65), color=ORANGE, lw=1.8)            # requests arrive at the node
    # SeaweedFS stack on the same machine
    box(x + 2, 9, 42, 22, AQUA_BG, AQUA, lw=1.8)
    ax.text(x + 4, 28.4, "SeaweedFS stack", ha="left", va="center", fontsize=11, weight="bold", color=INK)
    block(x + 4, 19.5, 18.5, 5, "Filer", AQUA, size=9.5)
    block(x + 23.5, 19.5, 18.5, 5, "S3 gateway", AQUA, size=9.5)
    block(x + 4, 11.5, 18.5, 5, "Master", AQUA, size=9.5)
    block(x + 23.5, 11.5, 18.5, 5, "Volume server", AQUA, size=9.5)
    arrow((x + 32.75, 38), (x + 32.75, 24.5), color=AQUA, lw=2)            # commit path -> its own gateway
    ax.text(x + 34, 33.5, "local S3", ha="left", va="center", fontsize=8.5, color=INK2, zorder=4)
    arrow((x + 23.5, 22), (x + 22.5, 22), color=AQUA, lw=1.4)              # gateway -> filer
    arrow((x + 32.75, 11.5), (x + 32.75, 1.5), color=AQUA, lw=1.4)        # volume server -> shared store

# peer mesh between nodes: 1-2 and 2-3 straight, 1-3 arched over machine 2
for a, b in [(0, 1), (1, 2)]:
    arrow((mx[a] + 44, 50.5), (mx[b] + 2, 50.5), color=BLUE, lw=2.2, both=True)
arrow((mx[0] + 38, 65), (mx[2] + 38, 65), color=BLUE, lw=2.2, both=True, cs="arc3,rad=-0.15")

# SeaweedFS cluster links between neighbouring stacks
for a, b in [(0, 1), (1, 2)]:
    arrow((mx[a] + 44, 14), (mx[b] + 2, 14), color=AQUA, lw=1.5, ls="--", both=True)
    arrow((mx[a] + 44, 22), (mx[b] + 2, 22), color=AQUA, lw=1.5, ls=":", both=True)
    gx = (mx[a] + 44 + mx[b] + 2) / 2
    ax.text(gx, 16, "Raft", ha="center", va="bottom", fontsize=8.5, color=INK2)
    ax.text(gx, 24, "filer\ngroup", ha="center", va="bottom", fontsize=8.5, color=INK2)

# shared store band
box(4, -4.5, 152, 6, AQUA_BG, AQUA, lw=1.5)
ax.text(80, -1.5, "One logical shared store: bucket rescuemesh (resources, claims, committed requests), each file on two volume servers",
        ha="center", va="center", fontsize=10.5, color=INK)

# legend, one row under the diagram
ly = -8.3
items = [(6, ORANGE, "-", "client requests"),
         (26, BLUE, "-", "peer RPCs: Heartbeat, ExchangeBid, AnnounceWinner, InjectFault"),
         (88, AQUA, "-", "store access"),
         (106, AQUA, "--", "SeaweedFS master Raft"),
         (132, AQUA, ":", "SeaweedFS filer group")]
for x, c, ls, t in items:
    ax.plot([x, x + 3.5], [ly, ly], color=c, lw=2.2, ls=ls)
    ax.text(x + 4.3, ly, t, va="center", fontsize=9, color=INK2)

fig.savefig(OUT, dpi=200, bbox_inches="tight")
print("wrote", OUT)
