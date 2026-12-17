# Pharma Cold Chain DWH + BI Pipeline — Phase 1 (SDI) + Phase 2 (IER) + Phase 3 (EET)

Intelligent Data Architectures, Fall 2026 · Milestone 1 (pipeline up to the query layer) + Milestone 2 (BI layer and refreshing) + Milestone 3 (Inventory, Expiry & Replenishment mart and BI) + Milestone 4 (End-to-End Traceability & cold-chain mart and BI)

An automated data-engineering pipeline, run by **Apache Airflow**, that:

1. **generates** new monthly data for all 7 source files (oversampling layer)
2. **ingests** it: batch files through a Python file-watcher, and point-of-sale sales as a **live event stream** through a FastAPI ingestion API
3. **validates and stores** it in a **Postgres** staging area (ODS)
4. **transforms** it into a **DuckDB star schema** (SCD Type 2, junk and role-playing dimensions, two fact types)
5. **optimizes and benchmarks** the analytical queries (summary tables, indexes, partitions)
6. records **monitoring metrics** for every step, shown on **4 Grafana monitoring dashboards**
7. **publishes BI tables** after every refresh and shows them on **3 Grafana BI dashboards** (Milestone 2)
8. builds a second mart, **Inventory, Expiry & Replenishment (IER)**, from a daily snapshot extraction partitioned by SnapshotDate, and shows it on **4 Grafana IER dashboards** (Milestone 3)
9. streams IoT sensor logs through a **5-minute micro-batch DAG** with range validation against each medicine's limits and excursion alerts, builds a third mart, **End-to-End Traceability & cold chain (EET)**, with hourly thermal exposure, shipment OTIF and batch traceability, and shows it on **4 Grafana EET dashboards** (Milestone 4)

New data is always **added** to the warehouse. History is never wiped.

```mermaid
flowchart LR
    G[Generator DAG 00<br/>new month for 7 files] -->|6 batch files| L[(data/landing)]
    G -->|POS sales| S[(data/stream_in)]
    L -->|file-watcher sensor| B[Batch ingestion DAG 01<br/>validate + COPY]
    S --> P[Stream producer DAG 02<br/>micro-batches] -->|HTTP| API[FastAPI ingestion API<br/>validate each event]
    B --> PG[(Postgres staging<br/>stg_* + rejected_rows)]
    API --> PG
    PG -->|incremental, watermark| T[Transform DAG 03<br/>SCD2, junk dims, facts]
    T --> D[(DuckDB SDI mart<br/>star schema + summary tables<br/>+ parquet partitions)]
    D --> Q[Query layer DAG 04<br/>benchmark base vs optimized]
    Q --> BIP[BI publish DAG 05<br/>freshness check]
    BIP --> BI[(Postgres bi schema)]
    BI --> GB[Grafana BI dashboards:<br/>channels, hospital demand, movers]
    B & API & T & Q -->|metrics| OPS[(Postgres ops schema)]
    OPS --> GF[Grafana monitoring: batch, stream,<br/>storage, query dashboards]
```

## What is in the repo

| Path | What it is |
|---|---|
| `dags/` | 7 Airflow DAGs: `sdi_00_generate_data`, `sdi_01_batch_ingestion`, `sdi_02_stream_ingestion`, `sdi_03_transform_mart`, `sdi_04_query_layer`, `sdi_05_publish_bi`, plus `sdi_99_master_refresh`, which runs them in order |
| `src/pipeline/` | All pipeline logic as a Python package (the DAGs only call it) |
| `src/pipeline/sql/` | DDL: ops (monitoring) schema, staging schema, star schema, summary tables, bi (BI serving) schema |
| `grafana/` | Datasource + 4 monitoring dashboards (`dashboards/monitoring`) + 3 BI dashboards (`dashboards/bi`), provisioned automatically (`build_dashboards.py`, `build_bi_dashboards.py` build the JSON) |
| `dags/ier_01..03` | Milestone 3 DAGs: `ier_01_daily_snapshot` (@daily extraction), `ier_02_transform_mart`, `ier_03_publish_bi` (all also run inside the master refresh) |
| `src/pipeline/ier_*.py` | IER extraction, transformation and BI publishing; DDL in `sql/40_ier_mart_ddl.sql` and `sql/31_ier_bi_ddl.sql` |
| `grafana/dashboards/ier` | 4 IER dashboards (built by `grafana/build_ier_dashboards.py`) |
| `docs/Milestone.3.Report.pdf` | Milestone 3 report: data engineering dashboard analysis, problems and solutions, approach, assumptions |
| `docs/Milestone.3.IER.DWH.Excel.xlsx` / `docs/Milestone.3.IER.BI.Excel.xlsx` | Milestone 3 Excel files: star schema, dictionary, rules, partitions, refresh log, DQ checks / dashboard catalog, KPIs per refresh, expiry matrix, FEFO scorecard |
| `dags/eet_01..03` | Milestone 4 DAGs: `eet_01_iot_microbatch` (every 5 minutes), `eet_02_transform_mart`, `eet_03_publish_bi` (all also run inside the master refresh) |
| `src/pipeline/eet_*.py` | EET micro-batch ingestion + alerts, transformation and BI publishing; DDL in `sql/50_eet_mart_ddl.sql` and `sql/32_eet_bi_ddl.sql` |
| `grafana/dashboards/eet` | 4 EET dashboards (built by `grafana/build_eet_dashboards.py`); previews in `docs/dashboards/eet_*.png` |
| `docs/Milestone.4.Report.pdf` | Milestone 4 report: data engineering dashboard analysis, EET problems and solutions, approach, dashboard story, assumptions |
| `docs/Milestone.4.EET.DWH.Excel.xlsx` / `docs/Milestone.4.EET.BI.Excel.xlsx` | Milestone 4 Excel files: star schema, dictionary, rules, refresh log, micro-batches, DQ, limits / dashboard catalog, KPIs per refresh, zone heatmap, carrier scorecard, batch trace |
| `docs/Milestone4_Setup_and_Demo_Guide.md` | Milestone 4 run steps and the 5-minute demo video plan |
| `docs/Milestone3_Setup_and_Demo_Guide.md` | Setup on a new computer and the 5-minute demo video plan |
| `docs/Milestone2_BI_Report.pdf` | Milestone 2 report: the BI layer, each BI dashboard and the story it tells, what changes per refresh, assumptions |
| `docs/dashboards/bi_0*.png` | Previews of the 3 BI dashboards, drawn from the same SQL Grafana runs |
| `docs/Data_Generation_Report.pdf` | 2-page report: data generation logic and statistics |
| `docs/Phase1_SDI_Data_Mart.xlsx` | Phase 1 Excel file: bus matrix, data dictionary, source-to-target mapping, validation rules, refresh log, KPI results, query performance |
| `docs/laptop_run_results.json` | All monitoring figures from the real laptop run (used by the PDF and Excel) |
| `docs/dashboards/01_batch_ingestion_laptop_run.png` | Screenshot of the live batch dashboard from the laptop run |
| `docs/dashboards/0*_*.png` (others) | Layout previews drawn on our Linux development machine, **not** laptop results |
| `docker-compose.yml` | Postgres 16, Airflow 2.11 (webserver + scheduler), ingestion API, Grafana 11 |

## How to run it

**Needs:** Docker Desktop (about 4 GB RAM free).

1. **Add the data.** The source CSVs are too big for GitHub (the sales file is 218 MB), so they are git-ignored. Copy the 7 files into `data/source/` with their original names (`01_master_data.csv` … `07_iot_streaming_data.csv`).
2. **Start everything** (Linux only: first run `echo "AIRFLOW_UID=$(id -u)" > .env`):
   ```bash
   docker compose up -d --build
   ```
   - Airflow: http://localhost:8080 (admin / admin)
   - Grafana: http://localhost:3000 (admin / admin). Folders "Pharma IER - Phase 2" (Milestone 3), "Pharma SDI - BI Dashboards" (Milestone 2) and "Pharma SDI - Phase 1" (monitoring)
   - Ingestion API docs: http://localhost:8000/docs
3. **Initial load.** In Airflow, trigger **`sdi_99_master_refresh`** with config `{"refresh_id": 0}`. This loads the full 2023–2025 history (about 2–3 minutes).
4. **Refresh 1.** Trigger it again with `{"refresh_id": 1}`. This generates January 2026, streams the new sales, and updates the mart and the dashboards.
5. **Refresh 2.** Trigger it again with `{"refresh_id": 2}` (February 2026).

Keep the Grafana dashboards open during steps 4–5. They auto-refresh (monitoring every 10 s, BI every 30 s), so the numbers change live in the demo. On the BI dashboards, the **Data as of** tile and the **Refresh history** table show which refresh the data comes from.

**Already ran refreshes 0–2 before Milestone 2?** Pull the latest code, run `docker compose up -d` (restarts Grafana with the new BI folder), then trigger the DAG **`sdi_05_publish_bi`** once with `{"refresh_id": 2}`. For a clean demo, start over with `docker compose down -v` and run refreshes 0, 1 and 2 again.

Optional: `docker compose --profile watcher up -d file-watcher` starts a 24/7 watchdog daemon. It triggers the ingestion DAGs as soon as a file lands, including files uploaded through `POST /ingest/file?name=<file>.csv` (raw CSV as the request body).

## Layers

### 1. Data oversampling (`generator.py`, DAG 00)
Each refresh adds one calendar month for all 7 files. Rows per refresh = **median monthly volume of the last 12 months**. Sampled real rows are time-shifted into the new month, and dependent fields (prices, margins, stock balances) are recomputed. Master data is re-sent with 4 changes per refresh to exercise SCD Type 2. About 0.2–0.4% of rows are deliberately broken to test validation. Full reasoning is in `docs/Data_Generation_Report.pdf`.

### 2. Ingestion (DAG 01 batch, DAG 02 stream, `api.py`)
- **Batch:** `wait_for_files` is a Python file-watcher sensor. It only fires once a file has stopped growing. Master data loads first (sales validation checks MedicineIDs against it), then the other files load in parallel via dynamic task mapping.
- **Stream:** new POS sales are sent as micro-batches of 50 events at a fixed rate to `POST /stream/sales`. The API validates every event in a try/except counter and commits the good ones.
- **Validation:** non-null keys, valid dates, numeric types, price > 0, quantity > 0, known SKU, and no negative quantities. Bad rows go to `staging.rejected_rows` with the reason.
- **Metrics:** load duration, rows processed, and success rate (batch); throughput, end-to-end latency, and malformed/dropped counts (stream).

### 3. Storage & staging (Postgres)
`staging.stg_*` holds one typed table per source file. Every row carries `_load_id`, `_source_file` and `_ingested_at` (lineage). The storage snapshot records row counts, MB per table (`pg_total_relation_size`, plus `os.path.getsize` for the DuckDB file) and date coverage.

### 4. Transformation & dimensional modeling (DAG 03, DuckDB)
| Table | Type | Notes |
|---|---|---|
| `fact_sales` | transaction fact | 1 row per sale; degenerate dims: transaction, prescription, lot and batch IDs |
| `fact_hospital_demand` | periodic snapshot | 1 row per hospital × medicine × month; stock columns are semi-additive |
| `dim_date` | conformed, **role-playing** | sale date, delivery date, expiry date, demand month |
| `dim_medicine` | conformed, **SCD Type 2** | price/cost/safety-stock/status changes create new versions; facts look up the version valid on the sale date |
| `dim_pharmacy`, `dim_hospital` | SCD Type 1 | unknown member key `-1` |
| `dim_sales_profile` | **junk dimension** | 10 low-cardinality flags (channel, payer, payment, promo, return …) in one key |
| `dim_demand_status` | junk dimension | request status + formulary status |

Loads are **incremental**, using a watermark per source in `ops.etl_watermark`, and **idempotent** (`INSERT OR IGNORE`), so re-running a DAG never duplicates rows. A quality gate fails the run if there are orphan facts or two "current" versions of one medicine.

### 5. Query layer & optimization (DAG 04)
9 dashboard queries, each in two versions: **base** (star-schema joins) and **optimized**. The optimizations are summary tables `agg_sales_monthly` / `agg_demand_monthly` (DuckDB has no materialized views, so these play that role), a date-sorted fact (zone maps), ART indexes, and year/month parquet partitions. Both versions are checked to return identical results. Each runs 5× per refresh, and every run is logged to `ops.query_log` (time, rows, success/failure).

## The 4 monitoring dashboards (what they tell)
Numbers below are from our real run on the team laptop (Windows + Docker Desktop, 26 Nov 2026). The full figures are in `docs/laptop_run_results.json`, and a screenshot of the live batch dashboard is in `docs/dashboards/01_batch_ingestion_laptop_run.png`.

1. **Batch Ingestion:** success rate, rows loaded and rejected, load time per file, and rejected rows by reason. The 500,000-row sales file is clearly the slowest at **63 s**, followed by IoT (31 s) and warehouse (15 s). The success rate shows **86.4% (19 of 22 loads)**. The 3 failures are real: the hospital file failed 3 times in the initial load because of a pandas-version bug, then loaded fine after the fix. This shows the success-rate KPI catching an actual problem.
2. **Streaming Ingestion:** throughput per second for each refresh run: **324 events/s** (refresh 1) and **372 events/s** (refresh 2). Average end-to-end delay was **0.07–0.08 s** per event (p95 about 0.11 s). 28 malformed events were caught in each refresh, and **0 events were dropped**.
3. **Storage:** after refresh 2, staging holds **974,852 rows (480 MB)** and the DuckDB mart **577,746 rows (71 MB)**. Sales is 53% of staging rows. There's also row growth per refresh, and a date-coverage check showing 2023–2025 fully present plus Jan and Feb 2026.
4. **Query Performance:** 360 query runs, **0% error rate**. Summary tables made 8 of the 9 widget queries faster, by **1.2–5.1×** (e.g. KPI cards 17.0 → 3.4 ms, monthly revenue trend 13.9 → 3.2 ms). The exception is the parquet **partition scan**: it was **40× slower** (5 → 205 ms), because reading parquet files from a Windows folder mounted into Docker is slow. On our Linux test machine it was only about 1.6× slower. At this data size, the native DuckDB table beats partitioned parquet.

## Results of the laptop run (initial load + 2 refreshes)
| | Rows loaded | Rows rejected | `fact_sales` | `fact_hospital_demand` | `dim_medicine` rows |
|---|---|---|---|---|---|
| Refresh 0 (2023–2025) | 934,448 | 0 | 500,000 | 27,216 | 63 |
| Refresh 1 (Jan 2026) | 20,244 batch + 7,086 stream | 55 | 507,086 | 27,970 | 67 |
| Refresh 2 (Feb 2026) | 20,160 batch + 7,053 stream | 54 | 514,139 | 28,724 | 71 |

- **109 deliberately broken rows** were injected (55 + 54), and validation rejected exactly those 109.
- `dim_medicine` grows by 4 rows per refresh. These are the SCD Type 2 versions created by the price and safety-stock changes; sales in each month link to the price valid on the sale date.

## Milestone 2: the BI layer
After the mart is refreshed, DAG `sdi_05_publish_bi` copies three small tables from DuckDB into the Postgres schema `bi`: `sales_monthly` (month × medicine × channel), `demand_monthly` (month × hospital × therapeutic class) and `refresh_status` (one row per refresh). It then checks that they contain the newest month. Grafana reads them, because it has no built-in DuckDB connector. The copy happens in one transaction, so a dashboard never sees half-loaded data.

| Dashboard | Question | What it shows (Jan 2023 – Feb 2026) |
|---|---|---|
| **BI 1 · Channel Revenue & Gross Margin** | Where does revenue come from, and which channel earns most? | Retail brings 60.2% of the $6.13M revenue, Hospital 22.9%, E-commerce 16.9%. Gross margin is the **same 23.4% in every channel**, so profit grows only with volume. Revenue is lumpy: Jan 2025 alone was about 11× a normal month. |
| **BI 2 · Hospital Forecast vs Actual & Unfulfilled Demand** | Are forecasts right, and where is demand unmet? | Consumption beat the forecast in 29 of 38 months (ratio 1.011): forecasts are slightly too low. 97% of the 3,211 unfulfilled packs are in large hospitals; Pacific University Hospital alone has 41%. |
| **BI 3 · Fast vs Slow Movers & Cold-Chain Medicines** | Which medicines move fastest and slowest, by therapeutic class? | The 3 slowest movers are the 3 cold-chain medicines (insulins, semaglutide): 2.2% of packs but 15.6% of revenue, so each cold-chain pack earns about 8.2× an average pack. |

All three have filters (channel, therapeutic class, hospital, cold chain) and use the time picker. The full stories, the "what changes after each refresh" table and the assumptions are in `docs/Milestone2_BI_Report.pdf`.

## Milestone 3: Inventory, Expiry & Replenishment (IER)
Sources: `02_manufacturing_data`, `03_manufacturer_delivery_data`, `04_warehouse_data` and the conformed `dim_medicine`.

```mermaid
flowchart LR
    PG[(Postgres staging<br/>stg_warehouse, stg_delivery,<br/>stg_manufacturing)] -->|watermark| E[ier_01_daily_snapshot<br/>@daily]
    E --> X[(bronze parquet<br/>snapshot_date=YYYY-MM-DD/)]
    E --> LOG[(ops.ier_extract_log<br/>PENDING)]
    X --> T[ier_02_transform_mart<br/>dims, 2 facts, DQ checks]
    T --> D[(DuckDB IER mart<br/>+ gold parquet by year/month)]
    D --> P[ier_03_publish_bi] --> BI[(bi.ier_*)] --> G[Grafana IER 0-3]
```

- **Star schema:** `dim_warehouse`, `dim_storage_zone`, `dim_lot` (lot + production batch + inbound shipment), junk `dim_inventory_status`, shared `dim_date` and SCD2 `dim_medicine`. Facts: `fact_inventory_snapshot` (lot × day, periodic snapshot) and `fact_replenishment_daily` (warehouse × medicine × day).
- **Metrics:** Days Remaining Shelf Life, % shelf life left, expiry bucket, value at risk (SCD2 price of the day), FEFO compliance % (WMS flag and our recomputed rule), 30-day demand rate, days of cover, safety stock, reorder point, max stock, Stockout Risk score (0–100), stock status.
- **Data quality:** 7 checks run in `ier_02` (balance identities, no negative stock, opening = previous closing, no duplicates, every new row loaded) and fail the DAG if broken; 2 information checks report gaps and the FEFO flag disagreement.

| Dashboard | What it shows |
|---|---|
| **IER 0 · Pipeline & Data Quality** | Data engineering view: rows and SnapshotDate partitions per extract, pending extracts, run times, daily snapshot volume, DQ results |
| **IER 1 · Regional Warehouse Stockout vs Overstock Monitor** | Medicines per stock status (latest day), mix and risk score per regional warehouse, daily trend, reorder and overstock action lists |
| **IER 2 · Near-Expiry Risk Matrix** | Value at risk in 0–30 / 31–60 / 61–90 (and 91–180) days by warehouse and therapeutic class, trend, lot list |
| **IER 3 · FEFO Compliance Score per Warehouse** | Recomputed vs WMS-reported FEFO %, per warehouse, cold room vs ambient, weekly trend, scorecard |

Main findings (refresh 0 → 2): stockouts fell from 24 to 6 medicines but overstock rose from 54 to 79 and stock on hand grew 34%; the WMS reports about 96.5% FEFO compliance while the stock movements show 87.8%, and only about 64% in cold rooms. Details are in `docs/Milestone.3.Report.pdf`.

## Milestone 4: End-to-End Traceability & Cold-Chain Performance (EET)
Sources: `03_manufacturer_delivery_data`, `04_warehouse_data`, `07_iot_streaming_data` and the conformed `dim_medicine`, `dim_warehouse`, `dim_storage_zone`, `dim_lot`.

```mermaid
flowchart LR
    G[Generator<br/>IoT logs for the new month] --> F[(data/iot_feed)]
    F -->|every 5 min, 6 h windows| MB[eet_01_iot_microbatch<br/>validate + range check vs<br/>medicine limits]
    MB --> PG[(staging.stg_iot)]
    MB --> AL[(ops.eet_alert<br/>excursion alerts)]
    PG -->|watermark| T[eet_02_transform_mart]
    T --> X[(bronze parquet<br/>event_date=YYYY-MM-DD/)]
    X --> D[(DuckDB EET mart<br/>4 facts + gold parquet)]
    D --> P[eet_03_publish_bi] --> BI[(bi.eet_*)] --> GR[Grafana EET 0-3]
```

- **Micro-batch DAG:** `eet_01_iot_microbatch` runs every 5 minutes and loads at most 12 windows of 6 hours of sensor time per tick; inside a refresh it drains the whole feed. Progress is stored per file, so a run can stop and resume. A tick waits while batch files are still in landing.
- **Dynamic range validation:** each reading is checked against the strictest range of the medicines it protects (zone → lots stored there; shipment → lines on board), not the device setting. Shipments also breach on shock ≥ 2.5 g. Breaches go to `ops.eet_alert` (Critical if ≥ 3 °C out or shock ≥ 3.5 g).
- **Star schema:** `dim_device`, `dim_vehicle` (sealed load: SSCC + seal), `dim_carrier`, `dim_hour`, junk `dim_reading_profile` + the shared dims. Facts: `fact_sensor_reading` (transaction), `fact_thermal_exposure_hourly` (device × hour: minutes out of range, min/avg/max, mean kinetic temperature), `fact_shipment_delivery` (accumulating snapshot: OTIF, freight cost, delay) and `fact_batch_trace` (batch → shipment → lot → zone → sales, exposure and risk tier).
- **Data quality:** 10 hard checks in `eet_02` (one row per reading and per device-hour, every reading has a location and medicine limits, minutes within the hour, OTIF = on time × in full, received + damaged + short = shipped, every line traced, every new reading loaded) + 3 information checks (device flag vs our rule, shipments without telemetry, TMS excursion flag vs telemetry).

| Dashboard | What it shows |
|---|---|
| **EET 0 · Cold-Chain Pipeline & Data Quality** | Data engineering view: micro-batches, readings/s, gateway latency, rejected readings, run time per refresh, feed files, event_date partitions, DQ results, live alerts |
| **EET 1 · Excursion Heatmaps (zones & in transit)** | Zone × day heatmap of minutes out of range, carrier × day heatmap of shocks, hourly temperature, zone scorecard with MKT, excursion events |
| **EET 2 · Carrier OTIF & Freight Cost Efficiency** | OTIF / on time / in full by carrier, USD per pack and per mile, monthly OTIF, late/short reasons, carrier scorecard |
| **EET 3 · End-to-End Batch Traceability** | Searchable batch → shipment → lot → sales table, risk tiers, packs sold from high-risk lots, exposure by carrier |

Main findings (refresh 0 → 2): cold rooms are out of range 0.47% of the time vs 0.28% for ambient zones, and January 2026 was the worst month (0.67%); in transit the temperature never left the range, the risk is shocks (about 43 per 100 road shipments vs 18 by air); air is the most reliable carrier (OTIF 91%) but about 2–3.5× more expensive per pack; OTIF fell from 85% (Jan) to 78% (Feb); most exposure happens in storage, and 103 batch-lines passed 24 hours out of range. Details are in `docs/Milestone.4.Report.pdf`.

## Assumptions
- Channel groups: `Ecommerce` → E-commerce; physical sale at a `Hospital Pharmacy` → Hospital; everything else → Retail.
- "Implement an API for ingestion" is read as a REST ingestion service (FastAPI) that receives files and events.
- Phase 1 streaming uses POS sales, because the IoT stream belongs to Phase 3. Latency = DB commit time − time the producer created the event.
- Postgres size comes from `pg_total_relation_size()`, because Postgres runs in another container where `os.path.getsize()` can't see its files. The DuckDB per-table MB is the file size split by row share.
- The content of the "Excel file Phase 1" is not defined in the brief; `docs/Phase1_SDI_Data_Mart.xlsx` is our interpretation.
- Files 02, 03 and 04 are modeled in the IER mart (Milestone 3); files 03, 04 and 07 (IoT) in the EET mart (Milestone 4).
- EET: the source has no truck id, so a "vehicle" is the sealed load of one shipment (SSCC + seal). A reading stands for the time until the device's next reading (capped at 2× its cadence). Lots in zones without their own logger take the worst monitored zone of the same type in that warehouse. Risk tiers: Low < 6 h, Medium 6–24 h or 2+ shocks, High > 24 h out of range. Constants are at the top of `src/pipeline/eet_transform.py` and `eet_microbatch.py`.
- The source IoT export ends on 31 Dec 2025, so the 30 source shipments dispatched in January 2026 get their logger data with the January feed (refresh 1).
- IER thresholds (30-day demand window, max stock = reorder point + 60 days, 60-day delist rule) are constants at the top of `src/pipeline/ier_transform.py`.

## Re-building the docs
```bash
python grafana/build_dashboards.py              # monitoring dashboard JSON
python grafana/build_bi_dashboards.py           # BI dashboard JSON
python scripts/render_bi_previews.py            # BI dashboard previews (needs refreshes 0-2 published)
python scripts/build_bi_report.py               # Milestone 2 BI report PDF (reads the bi schema)
python grafana/build_ier_dashboards.py          # IER dashboard JSON (Milestone 3)
python scripts/render_ier_previews.py           # IER dashboard previews (needs refreshes 0-2)
python scripts/build_m3_excels.py               # Milestone.3 DWH and BI Excel files (reads the live warehouse)
python scripts/build_m3_report.py               # Milestone.3.Report.pdf (reads the live warehouse)
python grafana/build_eet_dashboards.py          # EET dashboard JSON (Milestone 4)
python scripts/render_eet_previews.py           # EET dashboard previews (needs refreshes 0-2)
python scripts/build_m4_excels.py               # Milestone.4 DWH and BI Excel files (reads the live warehouse)
python scripts/build_m4_report.py               # Milestone.4.Report.pdf (reads the live warehouse)
python scripts/render_dashboard_previews.py     # layout previews from the local ops tables (development only)
python scripts/build_generation_report.py       # PDF report (reads docs/laptop_run_results.json)
python scripts/build_phase1_excel.py            # Excel file (reads docs/laptop_run_results.json)
```
