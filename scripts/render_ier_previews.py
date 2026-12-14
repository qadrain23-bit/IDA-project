"""Draw PNG previews of the 4 IER dashboards from the SAME panel SQL Grafana runs.

For the report/README only (Grafana renders the live dashboards). Filters = All,
time range 2025-01-01 .. now. Run after a refresh:
  python scripts/render_ier_previews.py [suffix]   -> docs/dashboards/ier_*.png
"""
import re
import sys
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import psycopg2  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "grafana"))
sys.path.insert(0, str(ROOT / "scripts"))
sys.path.insert(0, str(ROOT / "src"))
from build_ier_dashboards import DASHBOARDS  # noqa: E402
from render_bi_previews import INK, OUT, SURFACE, draw  # noqa: E402
from pipeline.config import PG  # noqa: E402


def fill(sql):
    sql = re.sub(r"\$__timeFilter\(([^)]+\)?)\)", r"(\1 BETWEEN '2025-01-01' AND now())", sql)
    return re.sub(r"(\w+) IN \(\$\w+\)", r"\1 = \1", sql)


def render(suffix=""):
    OUT.mkdir(parents=True, exist_ok=True)
    conn = psycopg2.connect(**PG)
    cur = conn.cursor()
    for uid, (title, panels, _v, _t) in DASHBOARDS.items():
        used, x, y, rh = 0, 0, 0, 0
        for _t2, pt, _s, w, h, _o in panels:
            if x + w > 24:
                x, y, rh = 0, y + rh, 0
            hh = 3 if pt == "stat" else h
            x, rh = x + w, max(rh, hh)
            used = max(used, y + hh)
        H = 0.36 * used + 0.9
        fig = plt.figure(figsize=(17, H), dpi=110, facecolor=SURFACE)
        fig.suptitle(f"{title}   (preview: filters = All)", x=0.01, ha="left", fontsize=13, fontweight="bold", color=INK)
        gs = fig.add_gridspec(used, 24, hspace=3.2, wspace=1.4, left=0.03, right=0.97, top=1 - 0.95 / H, bottom=0.03)
        x = y = rh = 0
        for ptitle, ptype, sql, w, h, o in panels:
            if x + w > 24:
                x, y, rh = 0, y + rh, 0
            hh = 3 if ptype == "stat" else h
            cur.execute(fill(sql))
            cols, rows = [d[0] for d in cur.description], cur.fetchall()
            ax = fig.add_subplot(gs[y:y + hh - 1, x:x + w])
            draw(ax, ptitle, ptype, cols, rows, {**o, "bars": False})
            x, rh = x + w, max(rh, hh)
        fig.savefig(OUT / f"{uid}{suffix}.png", facecolor=SURFACE)
        plt.close(fig)
        print("saved", OUT / f"{uid}{suffix}.png")


if __name__ == "__main__":
    render(sys.argv[1] if len(sys.argv) > 1 else "")
