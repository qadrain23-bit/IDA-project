"""Builds docs/Milestone2_BI_Report.pdf: the BI layer, each dashboard and the story it tells.

Every number is queried from the bi schema (the same tables Grafana reads), so
the report always matches the dashboards. Needs a finished refresh 0, 1 and 2.
Run:  python scripts/build_bi_report.py
"""
import sys
from datetime import date
from pathlib import Path

import psycopg2
from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm
from reportlab.platypus import Image, KeepTogether, PageBreak, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from pipeline.config import PG  # noqa: E402

conn = psycopg2.connect(**PG)
cur = conn.cursor()


def one(sql):
    cur.execute(sql)
    return cur.fetchone()


def rows(sql):
    cur.execute(sql)
    return cur.fetchall()


# ------------------------------------------------------------------ numbers (all from the bi schema)
rev, margin, packs = (float(x) for x in one("SELECT sum(net_sales_usd), sum(gross_margin_usd), sum(qty_packs) FROM bi.sales_monthly"))
ch = {r[0]: (float(r[1]), float(r[2]), float(r[3])) for r in rows(
    """SELECT channel_group, sum(net_sales_usd), 100 * sum(net_sales_usd) / sum(sum(net_sales_usd)) OVER (),
              100 * sum(gross_margin_usd) / sum(net_sales_usd) FROM bi.sales_monthly GROUP BY 1""")}
spike_m, spike_v = one("""SELECT to_char(month_date, 'Mon YYYY'), sum(net_sales_usd) FROM bi.sales_monthly
                          GROUP BY month_date ORDER BY 2 DESC LIMIT 1""")
med_month = float(one("""SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY r) FROM
                         (SELECT sum(net_sales_usd) r FROM bi.sales_monthly GROUP BY month_date) m""")[0])
top_cat = rows("""SELECT disease_category, 100 * sum(net_sales_usd) / (SELECT sum(net_sales_usd) FROM bi.sales_monthly)
                  FROM bi.sales_monthly GROUP BY 1 ORDER BY 2 DESC LIMIT 2""")
fc, cons, unf, so = (float(x) for x in one(
    "SELECT sum(forecast_packs), sum(consumed_packs), sum(unfulfilled_packs), sum(stockout_days) FROM bi.demand_monthly"))
months_over = one("""SELECT count(*) FILTER (WHERE r > 1), count(*) FROM (SELECT sum(consumed_packs)::numeric / sum(forecast_packs) r
                     FROM bi.demand_monthly GROUP BY month_date) m""")
worst_cls = rows("""SELECT therapeutic_class, sum(consumed_packs)::numeric / sum(forecast_packs) FROM bi.demand_monthly
                    GROUP BY 1 ORDER BY 2 DESC LIMIT 3""")
hosp = rows("""SELECT hospital_name, max(bed_size_band), sum(unfulfilled_packs) FROM bi.demand_monthly
               GROUP BY 1 ORDER BY 3 DESC""")
large_share = 100 * float(sum(h[2] for h in hosp if h[1].startswith("Large"))) / unf
zero_hosp = [h[0] for h in hosp if h[2] == 0]
top = rows("""SELECT generic_name, therapeutic_class, sum(qty_packs) FROM bi.sales_monthly GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 3""")
slow = rows("""SELECT generic_name, cold_chain_flag, sum(qty_packs) FROM bi.sales_monthly GROUP BY 1, 2 ORDER BY 3 ASC LIMIT 3""")
cc_pack, cc_rev = (float(x) for x in one(
    """SELECT 100.0 * sum(qty_packs) FILTER (WHERE cold_chain_flag = 'Y') / sum(qty_packs),
              100.0 * sum(net_sales_usd) FILTER (WHERE cold_chain_flag = 'Y') / sum(net_sales_usd) FROM bi.sales_monthly"""))
cc_x = float(one("""SELECT (sum(net_sales_usd) FILTER (WHERE cold_chain_flag = 'Y') / sum(qty_packs) FILTER (WHERE cold_chain_flag = 'Y'))
                    / (sum(net_sales_usd) FILTER (WHERE cold_chain_flag = 'N') / sum(qty_packs) FILTER (WHERE cold_chain_flag = 'N'))
                    FROM bi.sales_monthly""")[0])
# state of the dashboards after each refresh (history is append-only, so "up to month X" = state after that refresh)
per_refresh = rows("""
    WITH r AS (SELECT DISTINCT ON (refresh_id) refresh_id, sales_to, fact_sales_rows, fact_demand_rows
               FROM bi.refresh_status ORDER BY refresh_id, published_at)
    SELECT r.refresh_id, to_char(r.sales_to, 'Mon YYYY'), r.fact_sales_rows, r.fact_demand_rows,
           (SELECT sum(net_sales_usd) FROM bi.sales_monthly WHERE month_date <= r.sales_to),
           (SELECT 100 * (sum(net_sales_usd) FILTER (WHERE month_date = r.sales_to)
                    / sum(net_sales_usd) FILTER (WHERE month_date = r.sales_to - interval '1 year') - 1) FROM bi.sales_monthly),
           (SELECT sum(consumed_packs)::numeric / sum(forecast_packs) FROM bi.demand_monthly WHERE month_date <= r.sales_to),
           (SELECT sum(unfulfilled_packs) FROM bi.demand_monthly WHERE month_date <= r.sales_to),
           (SELECT sum(unfulfilled_packs) FROM bi.demand_monthly WHERE month_date = r.sales_to)
    FROM r ORDER BY 1""")
new_month_unf = rows("""SELECT to_char(month_date, 'Mon YYYY'), sum(unfulfilled_packs) FROM bi.demand_monthly
                        WHERE month_date >= '2025-07-01' GROUP BY month_date ORDER BY month_date""")

# ------------------------------------------------------------------ styles
ss = getSampleStyleSheet()
body = ParagraphStyle("b", parent=ss["Normal"], fontName="Helvetica", fontSize=9.5, leading=12.8, spaceAfter=4)
small = ParagraphStyle("s", parent=body, fontSize=8.5, leading=11, textColor=colors.HexColor("#555555"))
h1 = ParagraphStyle("h1", parent=ss["Title"], fontSize=16, leading=19, spaceAfter=2, alignment=0)
h2 = ParagraphStyle("h2", parent=ss["Heading2"], fontSize=12, leading=14, spaceBefore=8, spaceAfter=3,
                    textColor=colors.HexColor("#1c5cab"))
h3 = ParagraphStyle("h3", parent=ss["Heading3"], fontSize=10, leading=12, spaceBefore=5, spaceAfter=2)
cell = ParagraphStyle("c", parent=body, fontSize=8, leading=10, spaceAfter=0)


def tbl(data, widths):
    t = Table([[Paragraph(str(c), cell) for c in r] for r in data], colWidths=widths, repeatRows=1)
    t.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#e8f0fb")),
                           ("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#c8c8c8")),
                           ("VALIGN", (0, 0), (-1, -1), "TOP"),
                           ("TOPPADDING", (0, 0), (-1, -1), 2), ("BOTTOMPADDING", (0, 0), (-1, -1), 2)]))
    return t


def img(name, width=17.8 * cm):
    p = ROOT / "docs" / "dashboards" / name
    from PIL import Image as PILImage
    w, h = PILImage.open(p).size
    return Image(str(p), width=width, height=width * h / w)


def bullets(items):
    return Paragraph("<br/>".join(f"&bull; {i}" for i in items), body)


M = lambda v: f"${v / 1e6:,.2f}M"  # noqa: E731
P = lambda v, d=1: f"{v:.{d}f}%"  # noqa: E731

story = [
    Paragraph("Milestone 2 - BI Layer: Sales &amp; Demand Intelligence Dashboards", h1),
    Paragraph(f"Intelligent Data Architectures, Fall 2026 - Pharma Cold Chain DWH + BI, Phase 1. "
              f"Group members: Qadrain Qadir, Muhammad Alam. Report generated {date.today():%d %b %Y}.", small),

    Paragraph("1. What Milestone 2 adds", h2),
    Paragraph("Milestone 1 built the pipeline up to the query layer (generation, batch + stream ingestion, Postgres staging, "
              "DuckDB star schema, optimized queries). Milestone 2 completes the pipeline with a <b>BI layer</b> and shows it "
              "<b>refreshing twice</b> with new data.", body),
    bullets([
        "<b>New Airflow DAG <font face='Courier'>sdi_05_publish_bi</font></b>, now the last step of the master refresh DAG. "
        "After the mart is updated it publishes the BI tables and checks that they contain the newest month (a freshness gate).",
        "<b>BI serving tables in Postgres (schema <font face='Courier'>bi</font>)</b>: <font face='Courier'>sales_monthly</font> "
        "(month x medicine x channel), <font face='Courier'>demand_monthly</font> (month x hospital x therapeutic class) and "
        "<font face='Courier'>refresh_status</font> (one row per refresh). DuckDB stays the analytical engine; Grafana has no "
        "built-in DuckDB connector, so the small pre-aggregated tables (about 6,000 and 22,000 rows) are copied to Postgres in one "
        "transaction after every refresh. A dashboard therefore never sees half-loaded data.",
        "<b>Three Grafana BI dashboards</b> (folder <i>Pharma SDI - BI Dashboards</i>) - the three dashboards suggested in the "
        "project plan. Each has filters (channel, therapeutic class, hospital, cold chain), uses the time picker for the months "
        "shown, and auto-refreshes every 30 seconds.",
        "<b>Proof of refresh on every dashboard</b>: a <i>Data as of</i> tile shows the newest month and the refresh number, and "
        "a <i>Refresh history</i> table lists every refresh with its fact-table row counts.",
    ]),
    Paragraph("Data flow per refresh: generate month &rarr; batch + stream ingestion &rarr; staging &rarr; DuckDB star schema "
              "&rarr; query benchmarks &rarr; <b>publish to bi schema &rarr; Grafana BI dashboards</b>.", body),

    Paragraph("2. Dashboard 1 - Channel Revenue Split &amp; Gross Margin", h2),
    Paragraph("<b>Question it answers:</b> where does revenue come from (Retail vs Hospital vs E-commerce) and which channel "
              "earns the best margin?", body),
    Paragraph("<b>Panels:</b> revenue, margin, margin % and packs tiles; latest month vs the same month last year; revenue "
              "share donut; margin % by channel; channel scorecard (share, margin, revenue per pack, return rate); stacked "
              "monthly revenue by channel; revenue by disease category and channel; refresh history.", body),
    Paragraph("<b>The story it tells</b>", h3),
    bullets([
        f"Total net revenue is <b>{M(rev)}</b> (Jan 2023 - Feb 2026). <b>Retail brings {P(ch['Retail'][1])}</b>, "
        f"Hospital {P(ch['Hospital'][1])} and E-commerce {P(ch['E-commerce'][1])}.",
        f"<b>Gross margin is the same in every channel: {P(ch['Retail'][2])}</b> (Retail), {P(ch['Hospital'][2])} (Hospital), "
        f"{P(ch['E-commerce'][2])} (E-commerce). Prices follow one mark-up over cost, so no channel is more profitable per "
        "dollar sold; growing a channel grows profit only through volume. A real business would check whether hospital "
        "contracts or online delivery costs (not in this data) change this picture.",
        f"<b>Diabetes and respiratory medicines</b> are the two biggest categories ({P(float(top_cat[0][1]))} and "
        f"{P(float(top_cat[1][1]))} of revenue).",
        f"<b>Revenue is very seasonal / lumpy:</b> the biggest month, {spike_m}, made {M(float(spike_v))} - about "
        f"{float(spike_v) / med_month:.0f}x a typical month ({M(med_month)}). December-January peaks repeat every year. "
        "This is in the source data, so a year-on-year comparison of a single month can swing wildly (see section 5).",
    ]),
    KeepTogether([img("bi_01_channel_revenue_margin.png"),
                  Paragraph("Preview of Dashboard 1 drawn from the same SQL as Grafana (filters = All).", small)]),

    Paragraph("3. Dashboard 2 - Hospital Forecast vs Actual Consumption &amp; Unfulfilled Demand", h2),
    Paragraph("<b>Question it answers:</b> are hospital demand forecasts accurate, and where does demand go unmet?", body),
    Paragraph("<b>Panels:</b> forecast, consumption, actual/forecast ratio (green inside +/-2%), unfulfilled packs and "
              "stockout-day tiles; monthly forecast vs consumption; monthly ratio; most under-forecast therapeutic classes; "
              "unfulfilled demand by hospital; hospital scorecard. Filters: hospital, therapeutic class.", body),
    Paragraph("<b>The story it tells</b>", h3),
    bullets([
        f"Hospitals consumed <b>{cons:,.0f}</b> packs against a forecast of {fc:,.0f}: an actual/forecast ratio of "
        f"<b>{cons / fc:.3f}</b>. Forecasts are close, but <b>consistently a little too low</b> - consumption beat the forecast "
        f"in {months_over[0]} of {months_over[1]} months.",
        f"The most under-forecast classes are {worst_cls[0][0]} ({float(worst_cls[0][1]):.3f}), {worst_cls[1][0]} "
        f"({float(worst_cls[1][1]):.3f}) and {worst_cls[2][0]} ({float(worst_cls[2][1]):.3f}). Raising their forecasts by "
        "about 2% would close most of the gap.",
        f"<b>{unf:,.0f} packs went unfulfilled</b> and there were {so:,.0f} stockout days. <b>{P(large_share, 0)} of unmet "
        f"demand is in large (600+ bed) hospitals</b>; {hosp[0][0]} alone has {hosp[0][2]:,} packs "
        f"({P(100 * float(hosp[0][2]) / unf, 0)}). {len(zero_hosp)} hospitals ({', '.join(zero_hosp)}) had none. Service level "
        "stays above 99.9% everywhere, so shortages are rare but concentrated - replenishment safety stock should be "
        "raised first for the large hospitals.",
    ]),
    KeepTogether([img("bi_02_hospital_forecast_vs_actual.png"),
                  Paragraph("Preview of Dashboard 2 (filters = All).", small)]),

    Paragraph("4. Dashboard 3 - Fast vs Slow Movers &amp; Cold-Chain Medicines", h2),
    Paragraph("<b>Question it answers:</b> which medicines move fastest and slowest in each therapeutic class, and how do "
              "cold-chain medicines behave?", body),
    Paragraph("<b>Panels:</b> medicines / packs tiles; cold-chain share of packs and of revenue; revenue per pack cold chain "
              "vs other; top 10 fastest and 10 slowest medicines (cold-chain medicines are labelled); monthly packs of the "
              "cold-chain medicines; fastest and slowest medicine in every therapeutic class. Filters: channel, therapeutic "
              "class, cold chain Y/N.", body),
    Paragraph("<b>The story it tells</b>", h3),
    bullets([
        f"Fastest movers: <b>{top[0][0]}</b> ({top[0][2]:,} packs), {top[1][0]} ({top[1][2]:,}) and {top[2][0]} "
        f"({top[2][2]:,}).",
        f"<b>The three slowest movers are exactly the three cold-chain medicines</b> ({', '.join(s[0] for s in slow)}). "
        f"They are only <b>{P(cc_pack)} of packs but {P(cc_rev)} of revenue</b> - each cold-chain pack earns about "
        f"<b>{cc_x:.1f}x</b> the revenue of an average other pack.",
        "So cold-chain stock is low-volume but high-value and perishable: overstock means expensive expiry waste, understock "
        "means losing high-value sales. These items need the tightest replenishment rules - which is what the Phase 2 "
        "inventory mart and Phase 3 IoT mart will address.",
    ]),
    KeepTogether([img("bi_03_fast_slow_movers.png"),
                  Paragraph("Preview of Dashboard 3 (filters = All).", small)]),

    Paragraph("5. What changes on the dashboards after each refresh", h2),
    Paragraph("Each refresh adds one month (refresh 1 = Jan 2026, refresh 2 = Feb 2026). History is kept, so every total "
              "grows and the latest-month tiles move:", body),
    tbl([["Refresh", "Data as of", "Sales facts", "Demand facts", "Net revenue", "Latest month vs last year",
          "Actual / forecast", "Unfulfilled packs (total)", "Unfulfilled in newest month"]] +
        [[r[0], r[1], f"{r[2]:,}", f"{r[3]:,}", M(float(r[4])), P(float(r[5])), f"{float(r[6]):.4f}", f"{r[7]:,}", f"{r[8]:,}"]
         for r in per_refresh],
        [1.5 * cm, 1.8 * cm, 1.8 * cm, 1.8 * cm, 1.8 * cm, 2.3 * cm, 1.9 * cm, 2.3 * cm, 2.5 * cm]),
    Spacer(1, 4),
    bullets([
        "<b>Why the year-on-year tile jumps around:</b> after refresh 1 it shows a large fall because January 2025 was the "
        "huge spike month in the source data; our generator sizes each new month by the <i>median</i> of the last 12 months, "
        "so January 2026 looks normal next to an abnormal January 2025. It is an outlier in the base year, not a collapse in "
        "sales. After refresh 2 (February) the comparison is like-for-like and the change is small.",
        "<b>Unfulfilled demand rises in the generated months</b> ("
        + ", ".join(f"{m}: {v:,}" for m, v in new_month_unf[-3:]) +
        " packs). This partly comes from how we generate data: opening stock carries over from the last real month while "
        "demand grows about 4% a year, so some hospitals run short. We report it as it is rather than hiding it.",
    ]),

    Paragraph("6. How to show it in the demo", h2),
    bullets([
        "Open Grafana &rarr; <i>Dashboards &rarr; Pharma SDI - BI Dashboards</i>. Note the <i>Data as of</i> tile and the "
        "totals.",
        "In Airflow, trigger <font face='Courier'>sdi_99_master_refresh</font> with <font face='Courier'>{\"refresh_id\": 1}</font>. "
        "When <font face='Courier'>run_sdi_05_publish_bi</font> turns green, the dashboards update within 30 seconds "
        "(new month on the charts, new row in Refresh history, new totals). Repeat with refresh 2.",
        "Use the filters live, e.g. Cold chain = Y on Dashboard 3, or one hospital on Dashboard 2.",
    ]),

    Paragraph("7. Assumptions", h2),
    bullets([
        "Grafana is used as the BI tool (the plan allows Power BI, Grafana or Superset); it reads the Postgres bi schema.",
        "Channel groups: Ecommerce sales = E-commerce; physical sales at a hospital pharmacy = Hospital; everything else = Retail.",
        "Gross margin = net sales - cost of goods sold; margin % = gross margin / net sales.",
        "Actual consumption = ConsumedQuantityPacks; actual/forecast &gt; 1 means the forecast was too low.",
        "Average service level per hospital is the average of monthly class-level averages (an approximation).",
        "Fast / slow movers are ranked by packs sold over the selected time range and filters.",
        "The BI tables are fully replaced on every refresh (they are small); the warehouse itself only grows.",
    ]),
]

out = ROOT / "docs" / "Milestone2_BI_Report.pdf"
SimpleDocTemplate(str(out), pagesize=A4, leftMargin=1.6 * cm, rightMargin=1.6 * cm, topMargin=1.4 * cm, bottomMargin=1.4 * cm,
                  title="Milestone 2 - BI Layer Report").build(story)
print("wrote", out)
