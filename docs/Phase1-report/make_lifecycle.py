"""Draws the request lifecycle (Figure 2) as figures/request-lifecycle.png: one Submit, node 1 wins."""
import os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from matplotlib.patches import FancyBboxPatch, FancyArrowPatch, Rectangle

HERE = os.path.dirname(os.path.abspath(__file__))
OUT = os.path.join(HERE, "figures", "request-lifecycle.png")

SURFACE, INK, INK2, LINE = "#fcfcfb", "#0b0b0b", "#52514e", "#8a8984"
BLUE, ORANGE, AQUA = "#2a78d6", "#eb6834", "#1baf7a"
BLUE_BG, ORANGE_BG, AQUA_BG, FRAME = "#e8f0fb", "#fdeee7", "#e6f6f0", "#f3f2ef"

fig, ax = plt.subplots(figsize=(16, 13))
fig.patch.set_facecolor(SURFACE); ax.set_facecolor(SURFACE)
ax.set_xlim(0, 160); ax.set_ylim(-17, 112); ax.axis("off")

L = {"user": (11, "Simulated user", ORANGE, ORANGE_BG), "mw": (37, "Client middleware", ORANGE, ORANGE_BG),
     "n1": (66, "Node 1 (winner)", BLUE, BLUE_BG), "n2": (92, "Node 2", BLUE, BLUE_BG),
     "n3": (118, "Node 3", BLUE, BLUE_BG), "st": (147, "Shared store (S3)", AQUA, AQUA_BG)}
TOP, BOTTOM = 101, -2
for x, name, ec, fc in L.values():
    ax.add_patch(FancyBboxPatch((x - 11.5, TOP), 23, 6, boxstyle="round,pad=0,rounding_size=1", fc=fc, ec=ec, lw=1.8, zorder=3))
    ax.text(x, TOP + 3, name, ha="center", va="center", fontsize=11, weight="bold", color=INK, zorder=4)
    ax.plot([x, x], [BOTTOM, TOP], color=LINE, lw=1.2, ls=(0, (4, 3)), zorder=1)

def X(k): return L[k][0]

def msg(a, b, y, text=None, color=INK2, dashed=False, size=9.5, tx=None, both=False):
    xa, xb = X(a), X(b)
    ax.add_patch(FancyArrowPatch((xa, y), (xb, y), arrowstyle="<|-|>" if both else "-|>", mutation_scale=13, color=color, lw=1.8,
                                 linestyle="--" if dashed else "-", shrinkA=0, shrinkB=0, zorder=3))
    if text:
        ax.text(tx if tx is not None else (xa + xb) / 2, y + 0.7, text, ha="center", va="bottom", fontsize=size,
                color=INK, zorder=5, bbox=dict(fc=SURFACE, ec="none", pad=0.5))

def note(k, y, text, ec, fc, w=20):
    ax.add_patch(FancyBboxPatch((X(k) - w / 2, y - 2), w, 4, boxstyle="round,pad=0,rounding_size=0.8", fc=fc, ec=ec, lw=1.2, zorder=4))
    ax.text(X(k), y, text, ha="center", va="center", fontsize=9.5, color=INK, zorder=5)

def frame(x0, x1, top, bottom, label):
    ax.add_patch(Rectangle((x0, bottom), x1 - x0, top - bottom, fc=FRAME, ec=LINE, lw=1.2, zorder=0))
    ax.text(x0 + 1, top - 0.7, label, ha="left", va="top", fontsize=10, weight="bold", color=INK2, zorder=5,
            bbox=dict(fc=FRAME, ec="none", pad=0.4))

def dot(k, y, color):
    ax.plot([X(k)], [y], marker="o", color=color, ms=6, zorder=4)

ax.text(1, 110.5, "Figure 2. Request lifecycle, from client fan-out to response", fontsize=15, weight="bold", color=INK, va="center")

msg("user", "mw", 96, "submit(incident)", color=ORANGE)
note("mw", 90.5, "new request_id (UUID v4)", ORANGE, ORANGE_BG, w=23)
msg("mw", "n3", 85, "Submit(request_id, incident), multicast to all three nodes", color=ORANGE)
dot("n1", 85, ORANGE); dot("n2", 85, ORANGE)

# 1. duplicate check, every node
frame(53, 159, 81.5, 70.5, "1. Duplicate check (every node)")
for k, y in [("n1", 77), ("n2", 75.2), ("n3", 73.4)]:
    msg(k, "st", y, color=AQUA)
ax.text((X("n3") + X("st")) / 2, 77.7, "lookup(request_id)", ha="center", va="bottom", fontsize=9.5, color=INK,
        zorder=5, bbox=dict(fc=FRAME, ec="none", pad=0.4))
ax.text(X("n1") + 2, 71.6, "a stored plan is returned at once, marked as a duplicate", fontsize=9, color=INK2, va="center", zorder=5)

# 2. election
frame(53, 131, 67.5, 42, "2. Election, at most 300 ms (T)")
for k in ("n1", "n2", "n3"):
    note(k, 62, "validate, fix bid", BLUE, BLUE_BG, w=19)
msg("n1", "n2", 56.5, "ExchangeBid 1 ↔ 2", color=BLUE, both=True)
msg("n2", "n3", 56.5, "ExchangeBid 2 ↔ 3", color=BLUE, both=True)
ax.add_patch(FancyArrowPatch((X("n1"), 52.5), (X("n3"), 52.5), arrowstyle="<|-|>", mutation_scale=13, color=BLUE, lw=1.8,
                             connectionstyle="arc3,rad=0.1", shrinkA=0, shrinkB=0, zorder=3))
ax.text(X("n2"), 50.0, "ExchangeBid 1 ↔ 3; every reply carries the receiver's bid", ha="center", va="top", fontsize=9.3,
        color=INK, zorder=5, bbox=dict(fc=FRAME, ec="none", pad=0.4))
for k in ("n1", "n2", "n3"):
    note(k, 45, "same rule: winner = 1", BLUE, "white", w=21)

msg("n1", "n3", 38, "AnnounceWinner (async; the client does not wait)", color=BLUE, dashed=True)
dot("n2", 38, BLUE)
msg("n2", "mw", 33, "reply: winner = 1, no plan", dashed=True, tx=(X("mw") + X("n1")) / 2 + 3)
msg("n3", "mw", 28.5, "reply: winner = 1, no plan", dashed=True, tx=(X("n2") + X("n3")) / 2)

# 3. plan and commit, winner only
frame(53, 159, 25, 4.5, "3. Plan and commit (node 1 only)")
msg("n1", "st", 21, "snapshot: resources and claims", color=AQUA, tx=(X("n3") + X("st")) / 2 - 4)
note("n1", 16.5, "planner: priority, best resource", BLUE, BLUE_BG, w=28)
msg("n1", "st", 12.5, "claim resource (lease)", color=AQUA, tx=(X("n3") + X("st")) / 2 - 4)
msg("n1", "st", 8, "create requests/<request_id> if absent: the commit point", color=AQUA, tx=(X("n2") + X("st")) / 2 - 2)
ax.add_patch(FancyBboxPatch((X("st") - 1.6, 6.4), 3.2, 3.2, boxstyle="round,pad=0,rounding_size=0.5", fc=AQUA, ec=AQUA, zorder=4))

msg("n1", "mw", 1.5, "reply: plan", color=BLUE)
msg("mw", "user", -2, "plan (the first reply that has one)", color=ORANGE, size=9.3)

# side note: the resolve path
ax.add_patch(FancyBboxPatch((96, -16), 63, 10.5, boxstyle="round,pad=0,rounding_size=1", fc="white", ec=LINE, lw=1.2, zorder=4))
ax.text(98, -8.3, "ResolveIncident takes a shorter path", fontsize=10.5, weight="bold", color=INK, va="center", zorder=5)
ax.text(98, -12.6, "No election and no plan: any node checks the identifiers, marks the\nincident resolved and releases its claims in the shared store.",
        fontsize=9.5, color=INK2, va="center", zorder=5, linespacing=1.25)

fig.savefig(OUT, dpi=200, bbox_inches="tight")
print("wrote", OUT)
