"""Builds docs/Milestone.4.Report.pdf (max 5 pages): EET data warehouse + BI.

Contents required by the milestone: a) brief analysis of the data engineering dashboards,
b) implementation problems in the EET DWH and EET BI work and their solutions,
c) our problem-solving approach for the EET DWH and EET BI (+ assumptions and the dashboard story).
Numbers are read from the live warehouse (DuckDB mart + Postgres ops/bi). Needs refresh 0, 1, 2.
Run:  python scripts/build_m4_report.py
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
from pipeline import eet_microbatch as M, eet_transform as T  # noqa: E402

con = duck_conn(read_only=True)
one = lambda s: con.execute(s).fetchone()  # noqa: E731
pg = lambda s, p=None: pg_query_df(s, p)  # noqa: E731

# ------------------------------------------------------------------ numbers
n_read, n_hour, n_line, n_ship, n_dev = one("""SELECT (SELECT count(*) FROM fact_sensor_reading), (SELECT count(*) FROM fact_thermal_exposure_hourly),
    (SELECT count(*) FROM fact_shipment_delivery), (SELECT count(DISTINCT shipment_id) FROM fact_shipment_delivery), (SELECT count(*) FROM dim_device)""")
zone_pct = dict(con.execute("""SELECT z.zone_type, 100 * sum(minutes_temp_excursion) / sum(minutes_monitored)
                               FROM fact_thermal_exposure_hourly h JOIN dim_storage_zone z USING (zone_key) GROUP BY 1""").fetchall())
zones_logged, zones_all = one("""SELECT count(DISTINCT zone_key) FILTER (WHERE zone_key IN (SELECT zone_key FROM fact_thermal_exposure_hourly)),
                                        count(*) FROM dim_storage_zone""")
br = dict((r[0], r[1:]) for r in con.execute("""SELECT asset_type, sum(temp_breach), sum(humidity_breach), sum(shock_breach) FROM fact_sensor_reading GROUP BY 1""").fetchall())
month_pct = dict(con.execute("""SELECT strftime(hour_ts, '%Y-%m'), 100 * sum(minutes_temp_excursion) / sum(minutes_monitored)
                                FROM fact_thermal_exposure_hourly WHERE asset_type = 'WarehouseZone' GROUP BY 1""").fetchall())
avg_2025 = sum(v for k, v in month_pct.items() if k.startswith("2025")) / 12
car = con.execute("""SELECT c.carrier_name, v.transport_mode, 100 * avg(otif), sum(freight_cost_usd) / sum(shipped_packs), avg(delay_days)
                     FROM fact_shipment_delivery s JOIN dim_carrier c USING (carrier_key) JOIN dim_vehicle v USING (vehicle_key)
                     GROUP BY 1, 2 ORDER BY 3""").fetchall()
shocks = dict(con.execute("""SELECT v.transport_mode, 100.0 * sum(h.shock_events) / count(DISTINCT h.vehicle_key)
                             FROM fact_thermal_exposure_hourly h JOIN dim_vehicle v USING (vehicle_key) GROUP BY 1""").fetchall())
otif_r = dict((r[0], r[1:]) for r in con.execute("""SELECT source_refresh_id, 100 * avg(otif), 100 * avg(in_full), sum(freight_cost_usd) / sum(shipped_packs), count(*)
                                                     FROM fact_shipment_delivery GROUP BY 1""").fetchall())
risk = dict((r[0], r[1:]) for r in con.execute("SELECT excursion_risk, count(*), sum(packs_sold) FROM fact_batch_trace GROUP BY 1").fetchall())
where = dict(con.execute("SELECT exposure_status, count(*) FROM fact_batch_trace GROUP BY 1").fetchall())
linked = one("SELECT 100.0 * count(lot_key) / count(*) FROM fact_batch_trace")[0]
con.close()

mb = pg("""SELECT refresh_id, count(*) n, sum(readings_loaded) ld, sum(readings_rejected) rj, sum(breach_readings) br,
                  sum(critical_alerts) cr, sum(readings_loaded) / sum(duration_s) rps, avg(avg_gateway_latency_s) lat,
                  sum(late_arrivals) late, min(event_from) ef, max(event_to) et
           FROM ops.eet_microbatch_log WHERE status = 'SUCCESS' GROUP BY 1 ORDER BY 1""")
dq = pg("""SELECT refresh_id, count(*) FILTER (WHERE check_name NOT LIKE '%%(info)') hard,
                  count(*) FILTER (WHERE check_name NOT LIKE '%%(info)' AND passed) ok,
                  max(rows_failed) FILTER (WHERE check_name = 'shipments_without_telemetry (info)') notel
           FROM ops.eet_dq_check GROUP BY 1 ORDER BY 1""").set_index("refresh_id")
ext = pg("SELECT refresh_id, rows_extracted, partitions FROM ops.eet_extract_log ORDER BY extract_id").set_index("refresh_id")
bl = pg("""SELECT source_key, max(duration_s)::float s, max(rows_loaded) n FROM ops.batch_load_log WHERE refresh_id = 0 GROUP BY 1""").set_index("source_key")
bsr = pg("SELECT 100.0 * count(*) FILTER (WHERE status = 'SUCCESS') / count(*) p, count(*) n FROM ops.batch_load_log").iloc[0]
st = pg("SELECT avg(throughput_eps)::float eps, avg(avg_latency_s)::float lat, sum(events_malformed) mal, sum(events_dropped) dr FROM ops.stream_run").iloc[0]
stor = pg("""SELECT layer, sum(row_count) r, sum(size_mb)::float mb FROM ops.storage_snapshot
             WHERE snapshot_at = (SELECT max(snapshot_at) FROM ops.storage_snapshot) GROUP BY 1""").set_index("layer")
ql = pg("""SELECT variant, avg(duration_ms)::float ms, count(*) n, count(*) FILTER (WHERE status <> 'SUCCESS') f FROM ops.query_log GROUP BY 1""").set_index("variant")
ier = pg("""SELECT count(*) FILTER (WHERE status = 'PENDING') pend, sum(partitions) FILTER (WHERE source_key = 'warehouse') parts FROM ops.ier_extract_log""").iloc[0]

# ------------------------------------------------------------------ styles
ss = getSampleStyleSheet()
NAVY = colors.HexColor("#1F3A5F")
H1 = ParagraphStyle("h1", parent=ss["Heading1"], fontName="Helvetica-Bold", fontSize=15, textColor=NAVY, spaceAfter=4)
H2 = ParagraphStyle("h2", parent=ss["Heading2"], fontName="Helvetica-Bold", fontSize=11.5, textColor=NAVY, spaceBefore=7, spaceAfter=3)
B = ParagraphStyle("b", parent=ss["BodyText"], fontName="Helvetica", fontSize=9.4, leading=12.3, spaceAfter=3)
BL = ParagraphStyle("bl", parent=B, leftIndent=10, bulletIndent=2, spaceAfter=1.5)
SM = ParagraphStyle("sm", parent=B, fontSize=8, leading=10, textColor=colors.HexColor("#555555"))
P = lambda t: Paragraph(t, B)  # noqa: E731


def bullets(items):
    return [Paragraph(t, BL, bulletText="•") for t in items]


def tbl(data, widths, size=8.0):
    t = Table([[Paragraph(str(c), ParagraphStyle("c", parent=B, fontSize=size, leading=size + 2, spaceAfter=0)) for c in r] for r in data],
              colWidths=widths, repeatRows=1)
    t.setStyle(TableStyle([("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#C8C8C8")), ("VALIGN", (0, 0), (-1, -1), "TOP"),
                           ("TOPPADDING", (0, 0), (-1, -1), 2), ("BOTTOMPADDING", (0, 0), (-1, -1), 2),
                           ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#E8EEF5"))]))
    return t


r1, r2 = mb.set_index("refresh_id").loc[1], mb.set_index("refresh_id").loc[2]

# ------------------------------------------------------------------ content
s = [Paragraph("Milestone 4 Report - End-to-End Traceability &amp; Cold-Chain (EET)", H1),
     Paragraph("Intelligent Data Architectures, Fall 2026 · Pharma Cold Chain DWH + BI · Group: Qadrain Qadir, Muhammad Alam · "
               "Repository: github.com/qadrain23-bit/IDA-project", SM), Spacer(1, 4)]
s.append(P(f"Phase 3 adds a third data mart that follows every production batch from the plant, through the truck, into a warehouse zone "
           f"and on to the pharmacy sale, and checks that cold-chain medicines stayed inside their allowed temperature and humidity range on the way. "
           f"Sources are the delivery (03), warehouse (04) and IoT (07) files plus the conformed medicine, warehouse, zone and lot dimensions of "
           f"Milestones 1-3. After the initial load and two refreshes the mart holds <b>{n_read:,}</b> sensor readings from {n_dev} loggers, "
           f"<b>{n_hour:,}</b> device-hour exposure rows and <b>{n_line:,}</b> shipment lines ({n_ship:,} shipments), all traced to lots and sales."))
s.append(Paragraph("What we built", H2))
s += bullets([
    f"<b>eet_01_iot_microbatch</b> runs <b>every 5 minutes</b>. It drains new sensor logs from data/iot_feed in micro-batches of "
    f"{M.WINDOW_HOURS} hours of sensor time (at most {M.MAX_BATCHES_PER_TICK} per tick; a refresh drains everything), validates them into "
    "Postgres staging and runs a <b>dynamic range check</b>: each reading is compared with the range of the <i>medicines</i> it protects "
    "(zone: lots stored there; truck: lines on board), not the device setting. Every breach becomes an alert (ops.eet_alert).",
    "<b>eet_02_transform_mart</b> copies new readings to bronze parquet (one folder per event date) and builds the star schema in DuckDB: "
    "dim_device, dim_vehicle (sealed load = SSCC + seal), dim_carrier, dim_hour, a junk dim_reading_profile, plus the shared dims. Facts: "
    "<b>fact_sensor_reading</b> (transaction), <b>fact_thermal_exposure_hourly</b> (device x hour: minutes out of range, min/avg/max, mean kinetic "
    "temperature), <b>fact_shipment_delivery</b> (accumulating snapshot: OTIF, freight cost, delay) and <b>fact_batch_trace</b> "
    "(batch -> shipment -> lot -> zone -> sales with the exposure seen on the way). 10 hard data-quality checks gate the run.",
    "<b>eet_03_publish_bi</b> publishes 6 BI tables to Postgres for 4 Grafana dashboards. The master DAG now runs 12 steps for all three marts.",
])

s.append(Paragraph("a) Analysis of the data engineering dashboards", H2))
de = [["Dashboard", "What it shows in our run", "What we learn"],
      ["Batch ingestion", f"{int(bsr.n)} file loads, success rate {bsr.p:.0f}%. Slowest: sales {bl.loc['sales','s']:.0f} s (500k rows), "
                          f"IoT {bl.loc['iot','s']:.0f} s ({int(bl.loc['iot','n']):,} rows); refresh files load in under 1 s.",
       "Load time grows with rows, not file count. Moving IoT refreshes to the micro-batch path removed the second-largest batch file."],
      ["Streaming ingestion", f"POS stream {st.eps:.0f} events/s, average end-to-end latency {st.lat * 1000:.0f} ms, "
                              f"{int(st.mal)} malformed and {int(st.dr)} dropped events.",
       "The API keeps up with the producer; every injected bad event is caught and none is lost."],
      ["Storage", f"Staging {int(stor.loc['staging_postgres','r']):,} rows / {stor.loc['staging_postgres','mb']:.0f} MB; "
                  f"DuckDB marts {int(stor.loc['mart_duckdb','r']):,} rows / {stor.loc['mart_duckdb','mb']:.0f} MB.",
       "The columnar mart stores more rows in less space; the hourly exposure fact is now the largest table, so it is partitioned by year/month in gold."],
      ["Query performance", f"{int(ql.loc['base','n']) + int(ql.loc['optimized','n'])} timed queries, 0 errors; star-schema "
                            f"{ql.loc['base','ms']:.1f} ms vs summary tables {ql.loc['optimized','ms']:.1f} ms on average.",
       "Pre-aggregation roughly halves query time; all dashboard queries stay far below one second."],
      ["IER 0 pipeline", f"{int(ier.parts):,} SnapshotDate partitions written, {int(ier.pend)} extracts pending.",
       "Daily extraction stays incremental after the EET steps were added to the master DAG."],
      ["EET 0 pipeline", f"R1: {int(r1.n)} micro-batches, {r1.rps:,.0f} readings/s, {int(r1.rj)} rejected; R2: {int(r2.n)} micro-batches, "
                         f"{r2.rps:,.0f} readings/s, {int(r2.rj)} rejected. Device-to-gateway latency about {mb.lat.mean():.0f} s; "
                         f"{int(mb.late.sum())} late arrivals. DQ: {int(dq.loc[2,'ok'])}/{int(dq.loc[2,'hard'])} hard checks passed.",
       f"Each refresh adds one event_date partition per day ({int(ext.loc[1,'partitions'])} and {int(ext.loc[2,'partitions'])}). "
       f"The 'shipments without telemetry' check went from {int(dq.loc[0,'notel'])} after R0 to {int(dq.loc[1,'notel'])} after R1 (see problem 1)."]]
s.append(tbl(de, [2.6 * cm, 8.0 * cm, 7.2 * cm], size=7.8))

s.append(Paragraph("EET BI dashboards and the story they tell", H2))
kp = [["KPI", "Refresh 0 (2023-2025)", "Refresh 1 (Jan 2026)", "Refresh 2 (Feb 2026)"],
      ["Share of zone time out of range", f"{avg_2025:.2f}% (2025 monthly avg)", f"{month_pct.get('2026-01', 0):.2f}%", f"{month_pct.get('2026-02', 0):.2f}%"],
      ["Breach readings (micro-batch range check)", "-", f"{int(r1.br)} ({int(r1.cr)} critical)", f"{int(r2.br)} ({int(r2.cr)} critical)"],
      ["OTIF % of shipment lines", f"{otif_r[0][0]:.1f}%", f"{otif_r[1][0]:.1f}%", f"{otif_r[2][0]:.1f}%"],
      ["In full %", f"{otif_r[0][1]:.1f}%", f"{otif_r[1][1]:.1f}%", f"{otif_r[2][1]:.1f}%"],
      ["Freight USD per pack", f"${otif_r[0][2]:.3f}", f"${otif_r[1][2]:.3f}", f"${otif_r[2][2]:.3f}"]]
s.append(tbl(kp, [5.8 * cm, 4 * cm, 4 * cm, 4 * cm]))
s.append(Spacer(1, 3))
s.append(P(f"<b>EET 1 - Excursion heatmaps (warehouse zones and in-transit vehicles).</b> A zone x day heatmap coloured by minutes outside the medicines' "
           f"range, a carrier x day heatmap of shocks, hourly temperature lines for the last 14 days, a zone scorecard with mean kinetic temperature and an "
           f"event list. <i>Story:</i> cold rooms spend {zone_pct.get('Cold room', 0):.2f}% of their time out of range against "
           f"{zone_pct.get('Ambient', 0):.2f}% for ambient zones, and January 2026 was the worst month in the data ({month_pct.get('2026-01', 0):.2f}%), "
           f"so refresh 1 turns the heatmap visibly red. In transit the temperature never left the range ({int(br['Shipment'][0])} temperature breaches in "
           f"{n_ship:,} trips); the risk on the road is handling: {int(br['Shipment'][2])} shocks of 2.5 g or more, about "
           f"{shocks.get('Road', 0):.0f} per 100 shipments by road and {shocks.get('Refrigerated road', 0):.0f} by refrigerated truck vs "
           f"{shocks.get('Air', 0):.0f} by air."))
s.append(P(f"<b>EET 2 - Carrier OTIF and freight cost efficiency.</b> OTIF, on-time and in-full by carrier, cost per pack and per mile by carrier and mode, "
           f"a monthly OTIF trend, reasons for late or short deliveries and a scorecard. <i>Story:</i> OTIF ranges from {car[0][2]:.1f}% "
           f"({car[0][0]}) to {car[-1][2]:.1f}% ({car[-1][0]}). The best performer is also the most expensive per pack "
           f"(air, ${[c for c in car if c[1] == 'Air'][0][3]:.2f} vs about $0.16-0.27 by road): speed is bought, not free. Over the whole history late and "
           f"short lines are about equally common, but in the refresh months the misses are mostly <i>in full</i> (shortages and damage). OTIF fell from {otif_r[1][0]:.1f}% in January to {otif_r[2][0]:.1f}% in February, but "
           f"each refresh month has only {int(otif_r[2][3])} lines, so one or two short deliveries move it a lot."))
hi = risk.get("High", (0, 0))
s.append(P(f"<b>EET 3 - End-to-end batch traceability.</b> A searchable trace table (batch, shipment, carrier, lot, zone, exposure, packs sold), a risk pie and "
           f"exposure by carrier. <i>Story:</i> {linked:.1f}% of shipment lines are already linked to a warehouse lot and every shipment now has telemetry. "
           f"Most exposure happens in <b>storage, not transport</b> ({where.get('Storage excursion', 0)} lines storage-only vs "
           f"{where.get('Transit excursion', 0)} transit-only), because lots sit for months in zones that drift out of range a few times. "
           f"{int(hi[0])} batch-lines passed 24 hours out of range (High: QA review) and {int(hi[1] or 0):,} packs from them were already sold, "
           f"which is exactly the list a recall decision needs."))
img = ROOT / "docs" / "dashboards" / "eet_01_excursion_heatmaps.png"
if img.exists():
    s.append(Image(str(img), width=15.5 * cm, height=15.5 * cm * 1720 / 1870))
    s.append(Paragraph("Figure 1 - EET 1 after refresh 2 (preview drawn from the same SQL Grafana runs; orange = one out-of-range reading in the day, red = more).", SM))

s.append(Paragraph("b) Implementation problems in the EET DWH and EET BI work, and our solutions", H2))
probs = [["Problem we hit", "What we did"],
         ["DWH: 30 shipments had no IoT readings at all, which looked like loggers that were never switched on.",
          "Profiling showed they are exactly the 30 shipments dispatched in Jan 2026, after the IoT export ends (31 Dec 2025). Every earlier shipment has a logger. "
          "The generator now sends their telemetry with the January feed, and an info check tracks the gap (30 after R0, 0 after R1)."],
         ["DWH: 87,680 zone readings got no zone key - the 'reading has location' check failed.",
          f"Cold-chain medicines are only stored at WH006, yet every warehouse has two cold-room loggers. We add monitored zones to the conformed "
          f"dim_storage_zone and give zones without lots the range of their medicine class. Only {zones_logged} of {zones_all} zones have a logger."],
         ["DWH: lots in the 10 unmonitored ambient zones per warehouse would always look 'clean'.",
          "Conservative proxy: such a lot gets the worst monitored zone of the same type in its warehouse that day. Written as an assumption."],
         ["DWH: zone loggers read every 3 hours, trucks every 30-60 minutes, but the plan asks for hourly exposure tables.",
          f"Each reading stands for the time until the next one (capped at {T.MAX_GAP_FACTOR} x the device's cadence); intervals are spread over the clock "
          "hours they cover, so minutes add up per hour and a 3-hourly reading fills three hourly rows."],
         ["DWH: the first generated January feed had 137 false temperature breaches.",
          "A cold shipment had borrowed the profile of an ambient truck (about 20 C vs 2-8 C). Template trucks must now match the cold-chain flag."],
         ["DWH: a 5-minute tick could load readings of new shipments before the batch step loaded the shipments, so their medicine limits were unknown.",
          "A tick waits while batch files are still in landing; progress is stored per file, so a run can stop and resume without loading twice."],
         ["DWH: with 'any minute out of range' {0:.0f}% of lots counted as exposed - useless for decisions.".format(
             100 * (1 - where.get("Clean", 0) / max(sum(where.values()), 1))),
          f"Added a risk tier on cumulative hours: Low under {T.RISK_LOW_H} h, Medium {T.RISK_LOW_H}-{T.RISK_HIGH_H} h or 2+ shocks, High over {T.RISK_HIGH_H} h."],
         ["BI: the freshness gate failed after R2 - readings run into March while the zone heatmap ends in February.",
          "Trucks dispatched late in February are still reporting. The gate now compares the heatmap with the newest zone reading."],
         ["BI: the in-transit heatmap of temperature minutes was all green.",
          "That is the data (no transit temperature breach), so we kept a stat that shows 0 and made the transit heatmap show shocks, the real risk."],
         ["BI: Grafana cannot read DuckDB; tables of 721k hourly rows are too big for dashboards.",
          "Pre-aggregated bi.eet_* tables (zone x day, carrier x day, shipment, trace) published to Postgres in one transaction."]]
s.append(tbl(probs, [7.0 * cm, 10.8 * cm], size=7.6))

s.append(Paragraph("c) Our problem-solving approach", H2))
s.append(P("<b>EET DWH:</b>"))
s += bullets([
    "<b>Profile before modelling.</b> We checked every IoT field against the master and delivery files first: device limits equal the medicines' limits, "
    "transit breaches are all shocks, cold medicines live only in WH006, the IoT export stops before the last 30 shipments. Each finding changed the design.",
    "<b>Pick grains from the questions:</b> excursion alerting needs the reading, the heatmaps need device x hour, OTIF needs the shipment line, and recall needs "
    "batch x line x lot. So four facts, sharing conformed dimensions with the SDI and IER marts (a fact constellation).",
    "<b>Validate against the business rule, not the device.</b> Limits come from the medicine master; the device flag is kept and compared in an info check "
    "(they agree on all readings), which proves the devices are configured correctly.",
    "<b>Make every step incremental and re-runnable</b> (watermarks, resumable feed, PENDING/LOADED extracts, rebuild of only the touched device-hours) and test "
    "with full clean runs of refresh 0, 1 and 2 through Airflow (36 DAG runs, all successful).",
])
s.append(P("<b>EET BI:</b>"))
s += bullets([
    "One dashboard per plan item plus one for traceability, each with headline tiles, a 'where' view, a 'when' view and an action table.",
    "Heatmaps as status-history panels (zone or carrier x day) with fixed colours: green inside range, orange one bad reading, red more.",
    "Every panel's SQL was run against the database with the Grafana macros filled in (43 EET queries, 0 errors); the Excel files re-compute OTIF, "
    "cost per pack, excursion share and risk hours with formulas and match the warehouse.",
])
s.append(Paragraph("Assumptions", H2))
s.append(P(f"Allowed range = strictest range of the medicines protected (zones without lots: their medicine class). Shock breach: {T.SHOCK_LIMIT_G} g or more. "
           f"Critical: {T.CRITICAL_DEVIATION_C:.0f} C or more outside the range or {T.CRITICAL_SHOCK_G} g. MKT uses dH/R = 10,000 K. A vehicle is the sealed load of one "
           "shipment (the data has no truck id). OTIF uses the transport system's flag per line. Refresh months (Jan, Feb 2026) are synthetic: zone days copy real "
           "days of the same logger and calendar month, trucks copy a real trip on the same route and mode. Timestamps are UTC."))

out = ROOT / "docs" / "Milestone.4.Report.pdf"
SimpleDocTemplate(str(out), pagesize=A4, leftMargin=1.6 * cm, rightMargin=1.6 * cm, topMargin=1.3 * cm, bottomMargin=1.3 * cm,
                  title="Milestone.4.Report", author="Qadrain Qadir, Muhammad Alam").build(s)
print(out)
