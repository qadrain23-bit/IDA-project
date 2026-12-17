"""Draw PNG previews of the 4 EET dashboards from the SAME panel SQL Grafana runs.

For the report/README only (Grafana renders the live dashboards). Filters = All, time range =
each dashboard's default. Status-history heatmaps are drawn as zone x day grids.
  python scripts/render_eet_previews.py [suffix]   -> docs/dashboards/eet_*.png
"""
import re
import sys
from datetime import datetime
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
from matplotlib.colors import BoundaryNorm, ListedColormap  # noqa: E402
import psycopg2  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "grafana"))
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "src"))
from build_eet_dashboards import DASHBOARDS, TIME  # noqa: E402
import render_bi_previews as R  # noqa: E402
from render_bi_previews import INK, MUTED, OUT, SURFACE, draw  # noqa: E402
from pipeline.config import PG  # noqa: E402

DEFAULT = ("2025-11-01", "2026-03-31 23:59:59")
R.PALETTE = list(R.PALETTE) + [matplotlib.colors.to_hex(c) for c in plt.get_cmap("tab20").colors]   # 24 zone lines


def fill(sql, rng):
    sql = re.sub(r"\$__timeFilter\(([^)]+\)?)\)", rf"(\1 BETWEEN '{rng[0]}' AND '{rng[1]}')", sql)
    sql = sql.replace("'$batch'", "''")
    return re.sub(r"(\w+) IN \(\$\w+\)", r"\1 = \1", sql)


def heatmap(ax, title, rows, steps):
    ax.set_title(title, fontsize=8.5, color=INK, loc="left", pad=6, fontweight="bold")
    if not rows:
        ax.axis("off")
        return
    days = sorted({r[0] for r in rows})
    names = sorted({r[1] for r in rows})
    di, ni = {d: i for i, d in enumerate(days)}, {n: i for i, n in enumerate(names)}
    grid = [[0.0] * len(days) for _ in names]
    for t, m, v in rows:
        grid[ni[m]][di[t]] = float(v or 0)
    bounds = [-0.5] + [s["value"] for s in steps[1:]] + [1e9]
    cmap = ListedColormap([s["color"] for s in steps])
    x0, x1 = mdates.date2num(days[0]), mdates.date2num(days[-1]) + 1
    ax.imshow(grid, aspect="auto", cmap=cmap, norm=BoundaryNorm(bounds, cmap.N), interpolation="nearest",
              extent=[x0, x1, len(names) - 0.5, -0.5])
    ax.set_yticks(range(len(names)))
    ax.set_yticklabels(names, fontsize=5.5, color=MUTED)
    ax.xaxis_date()
    ax.xaxis.set_major_formatter(mdates.DateFormatter("%d %b %y"))
    ax.tick_params(axis="x", labelsize=6.5, colors=MUTED)
    for sp in ax.spines.values():
        sp.set_visible(False)


def render(suffix=""):
    OUT.mkdir(parents=True, exist_ok=True)
    conn = psycopg2.connect(**PG)
    cur = conn.cursor()
    for uid, (title, panels, _v, _t) in DASHBOARDS.items():
        t = TIME.get(uid)
        rng = (t["from"][:10], datetime.now().strftime("%Y-%m-%d")) if t else DEFAULT
        used, x, y, rh = 0, 0, 0, 0
        for _t2, pt, _s, w, h, _o in panels:
            if x + w > 24:
                x, y, rh = 0, y + rh, 0
            hh = 3 if pt == "stat" else h
            x, rh = x + w, max(rh, hh)
            used = max(used, y + hh)
        H = 0.36 * used + 0.9
        fig = plt.figure(figsize=(17, H), dpi=110, facecolor=SURFACE)
        fig.suptitle(f"{title}   (preview: filters = All, {rng[0]} to {rng[1][:10]})", x=0.01, ha="left", fontsize=13,
                     fontweight="bold", color=INK)
        gs = fig.add_gridspec(used, 24, hspace=3.2, wspace=1.4, left=0.05, right=0.97, top=1 - 0.95 / H, bottom=0.03)
        x = y = rh = 0
        for ptitle, ptype, sql, w, h, o in panels:
            if x + w > 24:
                x, y, rh = 0, y + rh, 0
            hh = 3 if ptype == "stat" else h
            cur.execute(fill(sql, rng))
            cols, rows = [d[0] for d in cur.description], cur.fetchall()
            ax = fig.add_subplot(gs[y:y + hh - 1, x:x + w])
            if ptype == "status-history":
                heatmap(ax, ptitle, rows, o["thresholds"])
            else:
                draw(ax, ptitle, ptype, cols, rows, {**o, "bars": False})
            x, rh = x + w, max(rh, hh)
        fig.savefig(OUT / f"{uid}{suffix}.png", facecolor=SURFACE)
        plt.close(fig)
        print("saved", OUT / f"{uid}{suffix}.png")


if __name__ == "__main__":
    render(sys.argv[1] if len(sys.argv) > 1 else "")
