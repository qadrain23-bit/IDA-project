"""Builds docs/Milestone.3.Report.pdf (max 5 pages): IER data warehouse + BI.

Numbers are read from the live warehouse (DuckDB mart + Postgres ops/bi), so the
report matches the dashboards of the run it was built from. Needs refresh 0, 1, 2.
Run:  python scripts/build_m3_report.py
"""
import sys
from pathlib import Path

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
from reportlab.lib.units import cm
from reportlab.platypus import Image, Paragraph, SimpleDocTemplate, Spacer, Table, TableStyle

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
from pipeline.db import duck_conn, pg_query_df  # noqa: E402
from pipeline import ier_transform as T  # noqa: E402

con = duck_conn(read_only=True)
one = lambda s: con.execute(s).fetchone()  # noqa: E731
pg = lambda s, p=None: pg_query_df(s, p)  # noqa: E731

# ------------------------------------------------------------------ numbers
n_fact, n_pos, n_lot = one("SELECT (SELECT count(*) FROM fact_inventory_snapshot), (SELECT count(*) FROM fact_replenishment_daily), (SELECT count(*) FROM dim_lot)")
n_zone, n_status = one("SELECT (SELECT count(*) FROM dim_storage_zone), (SELECT count(*) FROM dim_inventory_status)")
lead, transit, life = one("SELECT avg(order_to_receipt_days), avg(transit_days), avg(shelf_life_at_receipt_days) FROM dim_lot")
fefo_zone = dict(con.execute("""SELECT z.zone_type, 100 - 100.0 * sum(fefo_violation_derived) / sum(pick_event)
                                FROM fact_inventory_snapshot f JOIN dim_storage_zone z USING (zone_key) GROUP BY 1""").fetchall())
fefo_year = con.execute("""SELECT d.year_num, 100 - 100.0 * sum(fefo_violation_derived) / sum(pick_event)
                           FROM fact_inventory_snapshot f JOIN dim_date d ON d.date_key = f.snapshot_date_key GROUP BY 1 ORDER BY 1""").fetchall()
ext = pg("""SELECT refresh_id, rows_extracted, snapshot_from, snapshot_to, partitions FROM ops.ier_extract_log
            WHERE source_key = 'warehouse' ORDER BY extract_id""")
dq = pg("""SELECT refresh_id, count(*) FILTER (WHERE check_name NOT LIKE '%%(info)') hard,
                  count(*) FILTER (WHERE check_name NOT LIKE '%%(info)' AND passed) ok,
                  max(rows_failed) FILTER (WHERE check_name = 'lot_day_gaps (info)') gaps
           FROM ops.ier_dq_check GROUP BY 1 ORDER BY 1""")
rs = pg("SELECT DISTINCT ON (refresh_id) refresh_id, snapshot_to, packs_on_hand FROM bi.ier_refresh_status ORDER BY refresh_id, published_at DESC")
days = [str(d) for d in rs["snapshot_to"]]
STAT = ["Stockout", "Below safety stock", "Reorder now", "Healthy", "Overstock", "Inactive"]
status_by = {d: dict(pg("SELECT stock_status, count(*) n FROM bi.ier_stock_position WHERE snapshot_date=%(d)s GROUP BY 1", {"d": d}).values) for d in days}
exp_by = {d: dict(pg("""SELECT expiry_bucket, sum(value_wholesale_usd) v FROM bi.ier_expiry_daily WHERE snapshot_date=%(d)s
                        AND bucket_order BETWEEN 1 AND 4 GROUP BY 1""", {"d": d}).values) for d in days}
fefo_by = {d: tuple(pg("""SELECT sum(pick_events) p, sum(fefo_violations_recomputed) r, sum(fefo_violations_wms) w
                          FROM bi.ier_fefo_daily WHERE snapshot_date <= %(d)s""", {"d": d}).iloc[0]) for d in days}
fefo_wh = pg("""SELECT warehouse_name, 100 - 100.0 * sum(fefo_violations_recomputed) / sum(pick_events) rec,
                       100 - 100.0 * sum(fefo_violations_wms) / sum(pick_events) wms
                FROM bi.ier_fefo_daily GROUP BY 1 ORDER BY 2""")
stock_out_share = one("""SELECT 100.0 * count(*) FILTER (WHERE stock_status = 'Stockout') / count(*) FILTER (WHERE stock_status <> 'Inactive')
                         FROM fact_replenishment_daily""")[0]
packs = [int(x) for x in rs["packs_on_hand"]]
con.close()

# ------------------------------------------------------------------ styles
ss = getSampleStyleSheet()
NAVY = colors.HexColor("#1F3A5F")
H1 = ParagraphStyle("h1", parent=ss["Heading1"], fontName="Helvetica-Bold", fontSize=15, textColor=NAVY, spaceAfter=4)
H2 = ParagraphStyle("h2", parent=ss["Heading2"], fontName="Helvetica-Bold", fontSize=11.5, textColor=NAVY, spaceBefore=7, spaceAfter=3)
B = ParagraphStyle("b", parent=ss["BodyText"], fontName="Helvetica", fontSize=9.6, leading=12.6, spaceAfter=3)
BL = ParagraphStyle("bl", parent=B, leftIndent=10, bulletIndent=2, spaceAfter=1.5)
SM = ParagraphStyle("sm", parent=B, fontSize=8, leading=10, textColor=colors.HexColor("#555555"))
P = lambda t: Paragraph(t, B)  # noqa: E731


def bullets(items):
    return [Paragraph(t, BL, bulletText="•") for t in items]


def tbl(data, widths, head=True, size=8.2):
    t = Table([[Paragraph(str(c), ParagraphStyle("c", parent=B, fontSize=size, leading=size + 2, spaceAfter=0)) for c in r] for r in data],
              colWidths=widths, repeatRows=1)
    st = [("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#C8C8C8")), ("VALIGN", (0, 0), (-1, -1), "TOP"),
          ("TOPPADDING", (0, 0), (-1, -1), 2), ("BOTTOMPADDING", (0, 0), (-1, -1), 2)]
    if head:
        st += [("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#E8EEF5"))]
    t.setStyle(TableStyle(st))
    return t


def money(v):
    return f"${float(v or 0):,.0f}"


# ------------------------------------------------------------------ content
s = []
s.append(Paragraph("Milestone 3 Report - Inventory, Expiry &amp; Replenishment (IER)", H1))
s.append(Paragraph("Intelligent Data Architectures, Fall 2026 · Pharma Cold Chain DWH + BI · "
                   "Group: Qadrain Qadir, Muhammad Alam · Repository: github.com/qadrain23-bit/IDA-project", SM))
s.append(Spacer(1, 4))
s.append(P(f"We added a second data mart to our warehouse for Phase 2. It answers three questions: <b>where will we run out "
           f"or hold too much stock, which stock is about to expire and how much money is at risk, and do warehouses pick the "
           f"lot that expires first (FEFO)?</b> Sources are the manufacturing (02), delivery (03) and daily warehouse snapshot (04) "
           f"files plus the conformed medicine dimension from Milestone 1. After the initial load and two refreshes the mart holds "
           f"<b>{n_fact:,}</b> lot-day snapshot rows, <b>{n_pos:,}</b> warehouse x medicine x day positions and <b>{n_lot:,}</b> lots. "
           f"Airflow runs everything (3 new DAGs inside the master refresh) and Grafana shows 4 new dashboards."))

s.append(Paragraph("1. What we built (short)", H2))
s += bullets([
    "<b>ier_01_daily_snapshot</b> (scheduled @daily and called by the master refresh): takes only new staging rows (watermark per source) "
    "and writes them to parquet <b>partitioned by SnapshotDate</b> - one folder per day. Every extract is logged as PENDING.",
    f"<b>ier_02_transform_mart</b>: loads PENDING extracts into a star schema in DuckDB - dim_warehouse, dim_storage_zone ({n_zone} zones), "
    f"dim_lot (lot + production batch + inbound shipment), a junk dim_inventory_status ({n_status} combinations), plus the shared "
    "dim_date and SCD2 dim_medicine. Facts: <b>fact_inventory_snapshot</b> (periodic snapshot, lot x day) and "
    "<b>fact_replenishment_daily</b> (warehouse x medicine x day). Then it writes gold parquet by snapshot year/month and runs data-quality checks.",
    "<b>ier_03_publish_bi</b>: copies small BI tables to Postgres (Grafana has no DuckDB connector) with a freshness gate.",
    "<b>Dynamic metrics</b>: Days Remaining Shelf Life and % shelf life left per lot-day; value at risk = packs x wholesale price valid that day (SCD2 lookup); "
    "FEFO compliance %; demand rate (30-day average outflow), days of cover, safety stock, reorder point, max stock, a 0-100 Stockout Risk score and a stock status.",
])

s.append(Paragraph("2. Analysis of the data engineering dashboard (IER 0 - Pipeline &amp; Data Quality)", H2))
er = [["Refresh", "Snapshot rows extracted", "Snapshot days", "SnapshotDate partitions", "Hard DQ checks passed", "Lot-day gaps (info)"]]
for (_, e), (_, q) in zip(ext.iterrows(), dq.iterrows()):
    er.append([int(e.refresh_id), f"{int(e.rows_extracted):,}", f"{e.snapshot_from} to {e.snapshot_to}", int(e.partitions),
               f"{int(q.ok)} / {int(q.hard)}", int(q.gaps or 0)])
s.append(tbl(er, [1.4 * cm, 3.2 * cm, 4.6 * cm, 3.2 * cm, 3.2 * cm, 2.6 * cm]))
s.append(Spacer(1, 3))
s += bullets([
    "<b>Incremental loading works.</b> The initial load extracted the full history; each refresh extracted only one new month "
    "and wrote one partition per new day. The 'Pending extracts' tile returns to 0 after every refresh, so nothing is left half-loaded.",
    "<b>The stock data is internally consistent.</b> On every row closing = opening + received - shipped - damaged - expired (+ transfers, "
    "adjustments), available = closing - quarantine - reserved, opening = previous day's closing, and there are no negative stocks.",
    "<b>Gaps are explained, not hidden.</b> The lot-day gaps equal the malformed warehouse rows that the batch validation rejected "
    "(Milestone 1 injects bad rows on purpose). The dashboard shows them as an information check instead of failing the run.",
    f"<b>The WMS FEFO flag cannot be trusted alone.</b> The information check shows the WMS reports {int(fefo_by[days[-1]][2]):,} FEFO misses, "
    f"while our recomputed rule finds {int(fefo_by[days[-1]][1]):,}; this is the reason the FEFO dashboard shows both.",
])

s.append(Paragraph("3. The BI dashboards and their story", H2))
hdr = ["KPI (last day of each refresh)"] + [f"R{i}: {d}" for i, d in enumerate(days)]
kt = [hdr]
for st in ["Stockout", "Below safety stock", "Overstock", "Inactive"]:
    kt.append([f"Medicines in '{st}'"] + [int(status_by[d].get(st, 0)) for d in days])
kt.append(["Value expiring within 90 days"] + [money(sum(float(exp_by[d].get(b, 0) or 0) for b in ("0-30 days", "31-60 days", "61-90 days"))) for d in days])
kt.append(["Value expiring in 91-180 days"] + [money(exp_by[d].get("91-180 days", 0)) for d in days])
kt.append(["Packs on hand (all lots)"] + [f"{p:,}" for p in packs])
kt.append(["FEFO % recomputed (cumulative)"] + [f"{100 - 100 * float(fefo_by[d][1]) / float(fefo_by[d][0]):.2f}%" for d in days])
s.append(tbl(kt, [6.2 * cm] + [3.6 * cm] * len(days)))
s.append(Spacer(1, 3))
s.append(P(f"<b>IER 1 - Regional Warehouse Stockout vs Overstock Monitor.</b> Tiles count medicines per status on the latest day; a stacked bar "
           f"shows the mix per regional warehouse, a risk-score bar ranks warehouses, a daily line shows stockouts vs overstock over time, and two "
           f"action tables list what to reorder and what is in excess. <i>Story:</i> over all history {stock_out_share:.1f}% of active "
           f"warehouse-medicine days were stocked out, so availability is a real problem. Across the two refreshes stockouts fell from "
           f"{status_by[days[0]].get('Stockout', 0)} to {status_by[days[-1]].get('Stockout', 0)}, but overstock rose from "
           f"{status_by[days[0]].get('Overstock', 0)} to {status_by[days[-1]].get('Overstock', 0)} and stock on hand grew "
           f"{100 * (packs[-1] / packs[0] - 1):.0f}%. New shipments arrive at the historical rate while demand did not grow, "
           f"so the network is fixing stockouts by over-buying - the action is to tie shipments to the reorder point."))
s.append(P(f"<b>IER 2 - Near-Expiry Risk Matrix.</b> A warehouse x expiry-window table (0-30, 31-60, 61-90, 91-180 days) coloured by money at "
           f"risk, the same matrix by therapeutic class, a trend of value at risk and a lot list to act on. <i>Story:</i> near-expiry value is "
           f"small compared with total stock (under 1%), but it is concentrated in a few lots, so the lot table is the useful view. "
           f"At the end of refresh 0 about {money(exp_by[days[0]].get('0-30 days', 0))} expired within 30 days; after the refreshes those lots "
           f"were sold or written off and the 91-180 day value dropped from {money(exp_by[days[0]].get('91-180 days', 0))} to "
           f"{money(exp_by[days[-1]].get('91-180 days', 0))}. Lots arrive with about {life:.0f} days of shelf life, so expiry risk comes from slow "
           f"movers sitting in overstocked bins, which links back to IER 1."))
s.append(P(f"<b>IER 3 - FEFO Compliance Score per Warehouse.</b> Tiles for recomputed and WMS-reported FEFO %, a bar per warehouse with both scores, "
           f"cold room vs ambient bars, a weekly trend and a scorecard. <i>Story:</i> the WMS says every warehouse is about 96-97% compliant, but "
           f"recomputed from the stock itself the range is {fefo_wh.rec.min():.1f}% ({fefo_wh.warehouse_name.iloc[0]}) to {fefo_wh.rec.max():.1f}%. "
           f"Cold rooms are the weak spot: {fefo_zone.get('Cold room', 0):.1f}% vs {fefo_zone.get('Ambient', 0):.1f}% in ambient zones, and "
           f"cold-chain medicines are the most expensive to waste. Compliance fell from {fefo_year[0][1]:.1f}% ({fefo_year[0][0]}) to "
           f"{[y for y in fefo_year if y[0] == 2025][0][1]:.1f}% (2025); the refresh months score higher because the generator picks strictly by FEFO."))
img = ROOT / "docs" / "dashboards" / "ier_01_stockout_overstock.png"
if img.exists():
    s.append(Image(str(img), width=17.5 * cm, height=17.5 * cm * 1330 / 1870))
    s.append(Paragraph("Figure 1 - IER 1 dashboard after refresh 2 (preview drawn from the same SQL Grafana runs).", SM))

s.append(Paragraph("4. Implementation problems and how we solved them", H2))
probs = [
    ["Problem we hit", "What we did"],
    ["IER DWH: the refresh generator copied old warehouse rows to new dates, so opening stock did not match the previous day, lots never expired, and new shipments never became lots.",
     "Rewrote it to roll every open lot forward day by day: opening = yesterday's closing, demand = each pair's 90-day average, FEFO picking with the source's miss rate, expiry on the expiry date, and each new shipment line becomes a lot on its delivery day."],
    ["IER DWH: our first FEFO rule (an earlier-expiring lot existed) flagged 13,686 picks that the WMS called compliant.",
     "Most were legal: the earlier lot was used up the same day and the picker moved to the next lot. We changed the rule to 'an earlier-expiring lot still had available, unexpired stock at the end of the day' and kept the WMS flag as a second measure."],
    ["IER DWH: when every lot of a medicine was gone, the warehouse simply stopped sending rows, so stockouts were invisible.",
     f"Built fact_replenishment_daily from a calendar of every warehouse x medicine x day, filling missing days with zero stock. Pairs with no lot for {T.DELIST_AFTER_DAYS} days are dropped, and zero stock with zero demand is 'Inactive', not a stockout."],
    ["IER DWH: the 'opening = previous closing' check failed after refresh 1.",
     "The failures were days missing because their rows were rejected at ingestion. The check now compares consecutive days only, and gaps are reported separately."],
    ["IER DWH: partitioning by SnapshotDate creates 1,000+ tiny folders; in Milestone 1 small partitions made scans 40x slower on Windows.",
     "Daily partitions only in the bronze extract layer, where the transform opens just the new days (partition pruning). The analytical gold copy is by year/month and the DuckDB fact is sorted by date."],
    ["IER DWH: the IER transform needs dim_medicine, which the SDI transform builds; a re-run could also load data twice.",
     "The master DAG runs the SDI transform first and the IER transform stops with a clear error if dim_medicine is empty. Extracts are PENDING until loaded, so re-runs never double-load."],
    ["IER BI: closing stock is semi-additive - summing it over days in Grafana gives nonsense.",
     "Status and expiry tiles use only the newest day inside the chosen time range; trends count medicines per day instead of summing stock."],
    ["IER BI: Grafana cannot query DuckDB, and the tables are large (365 days x pairs).",
     "Reused the Milestone 2 pattern: publish pre-aggregated bi.ier_* tables to Postgres in one transaction, keeping 365 days of positions."],
]
s.append(tbl(probs, [7.8 * cm, 10 * cm], size=7.8))

s.append(Paragraph("5. Our problem-solving approach", H2))
s.append(P("<b>For the DWH:</b>"))
s += bullets([
    "<b>Profile before designing.</b> We checked the warehouse file first: one row per lot per day, the flow identities hold on all 112,184 rows, "
    "NearExpiryFlag means 180 days or less, StockoutFlag means zero closing. This told us the grain and which numbers we could trust.",
    "<b>Start from the business question, then pick the grain.</b> Expiry and FEFO need the lot x day grain; stockout and overstock need warehouse x medicine x day. "
    "So we built two facts instead of forcing one.",
    "<b>Reuse conformed dimensions</b> (dim_date, SCD2 dim_medicine) so the value at risk uses the price valid on that day, and IER can be joined to the SDI sales mart.",
    "<b>Make every step re-runnable</b> (watermarks, PENDING/LOADED extracts, delete-and-rebuild of the replenishment dates) and <b>prove correctness with checks</b> that run inside the DAG.",
    "<b>Write assumptions as named constants</b> (30-day demand window, 60-day review period, 60-day delist rule) so they are easy to explain and change.",
])
s.append(P("<b>For the BI:</b>"))
s += bullets([
    "One dashboard per question from the plan, each with headline tiles, a 'where' view (per warehouse), a 'when' view (trend) and a 'what to do' table.",
    "Fixed colours per status and expiry window across all panels, so red always means stockout or under 30 days.",
    "We tested every panel's SQL against the database with the Grafana macros filled in (45 queries, 0 errors), and the Excel files re-compute "
    "days of cover, reorder point and status with formulas - all newest-day rows matched the warehouse values.",
])
s.append(Paragraph("Assumptions", H2))
s.append(P(f"Demand rate = average packs shipped per day over the last {T.OUTFLOW_WINDOW_DAYS} days. Lead time = average days from manufacturing order to "
           f"warehouse receipt (about {lead:.0f} days; transit alone is about {transit:.1f} days). Safety stock = demand rate x SafetyStockDays from the master file. "
           f"Reorder point = demand rate x (lead time + safety days). Overstock = above reorder point + {T.REVIEW_PERIOD_DAYS} days of demand. Value at risk uses "
           "wholesale price. The FEFO window is one day and one warehouse. Refresh data (Jan and Feb 2026) is synthetic, produced by our generator from the "
           "patterns of the source files."))

out = ROOT / "docs" / "Milestone.3.Report.pdf"
SimpleDocTemplate(str(out), pagesize=A4, leftMargin=1.6 * cm, rightMargin=1.6 * cm, topMargin=1.3 * cm, bottomMargin=1.3 * cm,
                  title="Milestone.3.Report", author="Qadrain Qadir, Muhammad Alam").build(s)
print(out)
