# Milestone 4 (EET): getting it running and the 5-minute demo video

Milestone 4 adds the End-to-End Traceability & cold-chain mart (Phase 3) on top of Milestones 1-3. The setup is the same as before (see `Milestone3_Setup_and_Demo_Guide.md`, section A); only the new parts are below.

## A. Update your copy

```powershell
cd D:\IDA-project
git pull
docker compose up -d --build
```

No new Docker images or Python packages are needed. Grafana picks up the new folder **Pharma EET - Phase 3** by itself.

**Start from an empty warehouse** so the demo shows refresh 0, 1 and 2 in order (this deletes the database, not your files):

```powershell
docker compose down -v
Get-ChildItem data\landing, data\archive, data\generated, data\stream_in, data\iot_feed, data\warehouse -Exclude .gitkeep | Remove-Item -Recurse -Force
docker compose up -d
```

## B. Before recording: the initial load

1. Airflow (http://localhost:8080) → `sdi_99_master_refresh` → **Trigger DAG w/ config** → `{"refresh_id": 0}`.
2. Wait until all **12 steps** are green (several minutes: 500,000 sales and 293,425 IoT readings).
3. Grafana → folder **Pharma EET - Phase 3**. EET dashboards should say **Data as of 31 Dec 2025 (refresh 0)**.

You will also see `eet_01_iot_microbatch` running **every 5 minutes** in Airflow. When the feed is empty a run takes a second and does nothing; that is expected.

## C. The 5-minute video (DWH + BI, refreshed twice)

Pause the recorder while a refresh runs. Open these tabs first: Airflow DAG list, the `sdi_99_master_refresh` graph, Grafana EET 0, EET 1, EET 2, EET 3.

| Time | Show | Say (simple points) |
|---|---|---|
| 0:00–0:40 | Airflow DAG list: `eet_01`, `eet_02`, `eet_03`; point at the 5-minute schedule of `eet_01` | Phase 3 traces every batch from plant to truck to warehouse zone to sale and checks the cold chain. `eet_01` is the micro-batch DAG: every 5 minutes it loads new sensor readings and checks each one against the allowed range of the **medicines** it protects. `eet_02` builds the star schema with hourly exposure tables. `eet_03` publishes to Grafana. |
| 0:40–1:10 | **EET 1** and **EET 3** as they are (refresh 0) | History up to 31 Dec 2025. Note: the heatmap ends in December; EET 3 shows 30 shipments with **no transit telemetry** (they left in January, after the IoT export ends). |
| 1:10–1:40 | Trigger the master with `{"refresh_id": 1}`, pause, then show the green graph and `eet_01` → log | **Refresh 1 = January 2026.** In the `eet_01` log: 124 micro-batches, 64 breaches, 24 critical alerts (lines starting `CRITICAL excursion`). |
| 1:40–2:40 | **EET 0** (micro-batch bars, readings/s, rejected readings, DQ 100%, alert table), then **EET 1** | The DWH was refreshed: Data as of moves to January, the heatmap gets a new month and January is the worst month for cold rooms. In transit the temperature stayed in range; the risk is shocks. |
| 2:40–3:00 | Trigger `{"refresh_id": 2}` (pause while it runs) | **Refresh 2 = February 2026.** |
| 3:00–4:20 | **EET 0** (121 micro-batches), **EET 1** (February added), **EET 2** (OTIF by carrier, cost per pack, monthly OTIF), **EET 3** (type a batch or shipment id in the text box) | Story: cold rooms are out of range more often than ambient zones; air is the most reliable carrier but about 2-3.5x more expensive per pack; OTIF fell from 85% in January to 78% in February, mostly short or damaged lines. Traceability: most exposure happens in storage, not on the truck; High-risk lots (> 24 h out of range) and the packs already sold from them are the recall list. The "no telemetry" gap is now 0. |
| 4:20–5:00 | `docs/Milestone.4.Report.pdf` and the two Excel files | The DWH Excel has the schema, rules, refresh log, every micro-batch and the DQ checks. The BI Excel has the KPIs per refresh, the zone heatmap, the carrier scorecard and the full trace list, with formulas. |

The numbers come from our test run; your run uses the same data and seeds, so they should match. If one differs, say the number on your screen.

**Video file name:** `Milestone.4.EET.DWH.BI.Video.mp4`. If it is over 100 MB, upload it (YouTube unlisted or Google Drive) and put the link in the README instead of committing it.

## D. Rebuild the report, Excel files and previews from your own run (optional)

After refresh 2, inside the Airflow container:

```powershell
docker compose exec airflow-scheduler pip install --user openpyxl matplotlib reportlab
docker compose exec airflow-scheduler python /opt/pipeline/scripts/render_eet_previews.py
docker compose exec airflow-scheduler python /opt/pipeline/scripts/build_m4_excels.py
docker compose exec airflow-scheduler python /opt/pipeline/scripts/build_m4_report.py
```

Then commit the changed files in `docs/`.
