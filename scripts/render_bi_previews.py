"""Draw PNG previews of the 3 BI dashboards from the SAME panel SQL Grafana runs.

For the report/README only (Grafana renders the live dashboards). Filters are set
to "All" and the time range to 2023-01-01 .. now.
Run:  python scripts/render_bi_previews.py   -> docs/dashboards/bi_*.png
"""
import re
import sys
import textwrap
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.dates as mdates  # noqa: E402
import matplotlib.pyplot as plt  # noqa: E402
import psycopg2  # noqa: E402

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "grafana"))
sys.path.insert(0, str(ROOT / "src"))
from build_bi_dashboards import BLUE, DASHBOARDS  # noqa: E402
from pipeline.config import PG  # noqa: E402

INK, MUTED, GRID, SURFACE = "#1f1f1e", "#6b6a64", "#e6e5e0", "#ffffff"
PALETTE = ["#2a78d6", "#eb6834", "#1baf7a", "#eda100", "#e87ba4", "#008300", "#9a6ad6"]
OUT = ROOT / "docs" / "dashboards"


def fill(sql, cur):
    def allv(q):
        cur.execute(q)
        return ",".join("'%s'" % r[0].replace("'", "''") for r in cur.fetchall())
    vals = {"$channel": allv("SELECT DISTINCT channel_group FROM bi.sales_monthly"),
            "$tclass": allv("SELECT DISTINCT therapeutic_class FROM bi.sales_monthly UNION "
                            "SELECT DISTINCT therapeutic_class FROM bi.demand_monthly"),
            "$hospital": allv("SELECT DISTINCT hospital_name FROM bi.demand_monthly"), "$cold_chain": "'Y','N'"}
    sql = re.sub(r"\$__timeFilter\(([^)]+)\)", r"\1 BETWEEN '2023-01-01' AND now()", sql)
    for k, v in vals.items():
        sql = sql.replace(k, v)
    return sql


def fmt(v, unit, dec):
    if v is None:
        return "-"
    if isinstance(v, str):
        return v
    v = float(v)
    if unit == "currencyUSD":
        return f"${v / 1e6:,.2f}M" if abs(v) >= 1e6 else f"${v:,.{dec or 0}f}"
    if unit == "percent":
        return f"{v:,.{dec if dec is not None else 1}f}%"
    if unit == "x":
        return f"{v:,.1f}x"
    return f"{v:,.{dec if dec is not None else 0}f}"


def style(ax):
    for s in ("top", "right"):
        ax.spines[s].set_visible(False)
    for s in ("left", "bottom"):
        ax.spines[s].set_color(GRID)
    ax.tick_params(colors=MUTED, labelsize=7)
    ax.grid(axis="both", color=GRID, linewidth=0.6)
    ax.set_axisbelow(True)


def draw(ax, title, ptype, cols, rows, o):
    ax.set_title(title, fontsize=8.5, color=INK, loc="left", pad=6, fontweight="bold")
    unit, dec, colors = o.get("unit"), o.get("decimals"), o.get("colors", {})
    if not rows:
        ax.text(0.5, 0.5, "no data", ha="center", va="center", color=MUTED)
        ax.axis("off")
        return
    if ptype == "stat":
        ax.text(0.5, 0.4, fmt(rows[0][0], unit, dec), ha="center", va="center",
                fontsize=13 if isinstance(rows[0][0], str) else 19, color=o.get("color", BLUE), fontweight="bold")
        ax.axis("off")
    elif ptype == "piechart":
        names, vals = cols, [float(v or 0) for v in rows[0]]
        ax.pie(vals, colors=[colors.get(n, PALETTE[i]) for i, n in enumerate(names)], startangle=90, counterclock=False,
               wedgeprops=dict(width=0.38, edgecolor="white", linewidth=2))
        tot = sum(vals)
        ax.legend([f"{n}  {fmt(v, unit, 0)}  ({100 * v / tot:.1f}%)" for n, v in zip(names, vals)], fontsize=7,
                  frameon=False, loc="center left", bbox_to_anchor=(0.95, 0.5))
    elif ptype == "barchart":
        labels = [str(r[0]) for r in rows]
        series = cols[1:]
        horiz = o.get("orientation") == "horizontal"
        stacked = o.get("stacking") == "normal"
        pos = list(range(len(rows)))
        base = [0.0] * len(rows)
        width = 0.6 / (1 if stacked else len(series))
        for j, sname in enumerate(series):
            vals = [float(r[j + 1] or 0) for r in rows]
            c = colors.get(sname, o.get("color", PALETTE[j]) if len(series) == 1 else PALETTE[j])
            offs = pos if stacked else [p + (j - (len(series) - 1) / 2) * width for p in pos]
            if horiz:
                bars = ax.barh(offs, vals, width, left=base if stacked else None, color=c, label=sname)
            else:
                bars = ax.bar(offs, vals, width, bottom=base if stacked else None, color=c, label=sname)
            if o.get("show_value") == "always" and len(series) == 1:
                ax.bar_label(bars, labels=[fmt(v, unit, dec) for v in vals], fontsize=6, color=INK, padding=2)
            if stacked:
                base = [a + b for a, b in zip(base, vals)]
        if horiz:
            ax.set_yticks([])
            ax.invert_yaxis()
            for p_, lab in zip(pos, labels):
                ax.text(0.003, p_ - 0.38, lab[:70], transform=ax.get_yaxis_transform(), fontsize=6, color=MUTED, va="bottom")
            ax.set_ylim(len(rows) - 0.4, -0.95)
            if "min" in o:
                ax.set_xlim(left=o["min"])
        else:
            ax.set_xticks(pos)
            ax.set_xticklabels([textwrap.fill(lab, 14) for lab in labels], fontsize=7)
            if "max" in o:
                ax.set_ylim(0, o["max"])
        if len(series) > 1:
            ax.legend(fontsize=6.5, frameon=False)
        style(ax)
    elif ptype == "timeseries":
        if "metric" in cols:  # long format: time, metric, value
            data = {}
            for t, m, v in rows:
                data.setdefault(m, []).append((t, float(v or 0)))
        else:
            data = {c: [(r[0], float(r[i] or 0)) for r in rows] for i, c in enumerate(cols) if i > 0}
        names = list(data)
        if o.get("bars"):
            base = {}
            for i, n in enumerate(names):
                xs = [p[0] for p in data[n]]
                ys = [p[1] for p in data[n]]
                ax.bar(xs, ys, width=24, bottom=[base.get(x, 0) for x in xs], color=colors.get(n, PALETTE[i]), label=n)
                for x, y in zip(xs, ys):
                    base[x] = base.get(x, 0) + y
        else:
            for i, n in enumerate(names):
                ax.plot([p[0] for p in data[n]], [p[1] for p in data[n]], color=colors.get(n, PALETTE[i]), lw=2,
                        marker="o", ms=2.5, label=n)
            if "soft_min" in o:
                ax.axhline(1.0, color=MUTED, lw=0.8, ls="--")
        ax.xaxis.set_major_formatter(mdates.DateFormatter("%b %y"))
        ax.legend(fontsize=6.5, frameon=False, ncol=min(len(names), 4))
        style(ax)
    elif ptype == "table":
        ax.axis("off")
        show = rows[:12]
        cells = [[("" if v is None else (f"{float(v):,.2f}" if hasattr(v, "as_tuple") and float(v) % 1 else
                   (f"{int(v):,}" if hasattr(v, "as_tuple") or isinstance(v, int) else str(v))))[:28]
                  for v in r] for r in show]
        t = ax.table(cellText=cells, colLabels=[textwrap.fill(c, 14) for c in cols], loc="upper center", cellLoc="left")
        t.auto_set_font_size(False)
        t.set_fontsize(5.8)
        t.scale(1, 1.25)
        for (i, _j), c in t.get_celld().items():
            c.set_edgecolor(GRID)
            if i == 0:
                c.set_facecolor("#f4f3ef")
                c.set_text_props(fontweight="bold")
                c.set_height(c.get_height() * 1.6)


def render():
    OUT.mkdir(parents=True, exist_ok=True)
    conn = psycopg2.connect(**PG)
    cur = conn.cursor()
    for uid, (title, panels, _vars) in DASHBOARDS.items():
        used, x, y, rh = 0, 0, 0, 0
        for _t, pt, _s, w, h, _o in panels:
            if x + w > 24:
                x, y, rh = 0, y + rh, 0
            hh = 3 if pt == "stat" else h
            x, rh = x + w, max(rh, hh)
            used = max(used, y + hh)
        H = 0.36 * used + 0.9
        fig = plt.figure(figsize=(17, H), dpi=110, facecolor=SURFACE)
        fig.suptitle(f"{title}   (preview: filters = All, Jan 2023 - latest)", x=0.01, ha="left",
                     fontsize=13, fontweight="bold", color=INK)
        gs = fig.add_gridspec(used, 24, hspace=3.2, wspace=1.4, left=0.03, right=0.97, top=1 - 0.95 / H, bottom=0.03)
        x = y = rh = 0
        for ptitle, ptype, sql, w, h, o in panels:
            if x + w > 24:
                x, y, rh = 0, y + rh, 0
            hh = 3 if ptype == "stat" else h
            cur.execute(fill(sql, cur))
            cols, rows = [d[0] for d in cur.description], cur.fetchall()
            ax = fig.add_subplot(gs[y:y + hh - 1, x:x + w])
            draw(ax, ptitle, ptype, cols, rows, o)
            x, rh = x + w, max(rh, hh)
        fig.savefig(OUT / f"{uid}.png", facecolor=SURFACE)
        plt.close(fig)
        print("saved", OUT / f"{uid}.png")


if __name__ == "__main__":
    render()
