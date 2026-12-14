# Milestone 3: setup on a new computer and the demo video

## A. One-time setup (Windows)

1. **Install Git** from https://git-scm.com (keep the default options).
2. **Install Docker Desktop** from https://www.docker.com/products/docker-desktop (keep "Use WSL 2"). Restart the computer when asked.
3. **Keep Docker off the C: drive** if C: is small. In Docker Desktop, go to **Settings → Resources → Advanced → Disk image location**, pick a folder such as `D:\DockerData`, then click **Apply & restart**.
4. **Make image downloads reliable.** In **Settings → Docker Engine**, add these two lines inside the `{ }`, then click **Apply & restart**:
   ```json
   "registry-mirrors": ["https://mirror.gcr.io"],
   "dns": ["8.8.8.8", "1.1.1.1"]
   ```
5. **Get the code.** Open PowerShell and run:
   ```powershell
   cd D:\
   git clone https://github.com/qadrain23-bit/IDA-project.git
   cd IDA-project
   ```
   If you got a `.bundle` file instead of a pushed repo, run `git pull "<path to>\milestone3.bundle" main` after cloning, then `git push origin main`.
6. **Add the data.** Copy the 7 CSV files (`01_master_data.csv` … `07_iot_streaming_data.csv`) into `D:\IDA-project\data\source\`. Use the original file names.
7. **Start everything.** This takes 20–60 minutes the first time:
   ```powershell
   docker compose up -d --build
   docker compose ps
   ```
   All services should show **running** or **healthy**.
   - Airflow: http://localhost:8080
   - Grafana: http://localhost:3000

   The sign-in details are in the README.

## B. Load the data before you record (initial load)

1. In Airflow, open **`sdi_99_master_refresh`** and click **▶ Trigger DAG w/ config**.
2. Paste `{"refresh_id": 0}` and click **Trigger**.
3. Wait until all 9 steps are green. The 500,000 sales rows make this take several minutes.
4. In Grafana, open the folder **Pharma IER - Phase 2**. The dashboards should say **Data as of 31 Dec 2025 (refresh 0)**.

Do not record this step; it is slow.

## C. The 5-minute video (DWH + BI, refreshed twice)

Pause your recorder while a refresh is running, so the waiting is not in the video. Open these tabs before you start:

- Airflow: the `sdi_99_master_refresh` graph
- Grafana: IER 0, IER 1, IER 2 and IER 3

| Time | Show | Say (simple points) |
|---|---|---|
| 0:00–0:40 | README diagram, Airflow DAG list (`ier_01`, `ier_02`, `ier_03`) | Phase 2 answers three questions: stockout vs overstock, expiry risk, and FEFO. The data comes from files 02, 03 and 04. `ier_01` runs every day and saves new snapshots in one folder per SnapshotDate. `ier_02` builds the star schema. `ier_03` publishes to Grafana. |
| 0:40–1:10 | Grafana **IER 1** and **IER 0** as they are now (refresh 0) | Note the current numbers: 24 stockouts, 54 overstock, data as of 31 Dec 2025. |
| 1:10–1:40 | Airflow: trigger the master with `{"refresh_id": 1}`, show the steps going green, open `ier_02_transform_mart` → log | **Refresh 1** adds January 2026. Point at the log line with `new_snapshot_rows` and `dq_failed: []`. |
| 1:40–2:40 | **IER 0** (new extract: 3,938 rows, 31 partitions, DQ checks 100%), then **IER 1** | **The DWH was refreshed** and the dashboard changed: Data as of 31 Jan 2026, overstock 54 → 69. Show the action list. |
| 2:40–3:00 | Trigger the master with `{"refresh_id": 2}` (pause the recording while it runs) | **Refresh 2** adds February 2026. |
| 3:00–4:20 | IER 0 (extract 3, 28 partitions), **IER 1** (stockouts 6, overstock 79), **IER 2** (matrix, lot list), **IER 3** (WMS 96.6% vs recomputed 87.8%, cold room about 64%) | Tell the story: stockouts went down but overstock went up. Near-expiry value is small but sits in a few lots. The WMS FEFO flag hides real FEFO misses, mostly in cold rooms. |
| 4:20–5:00 | The two Excel files and the report | Excel: the DWH file has the schema, partitions, refresh log and DQ checks. The BI file has KPIs per refresh. The report explains the problems we solved. |

The numbers in the table come from our test run. Your run uses the same data and seeds, so the numbers should match. If they don't, read your own numbers off the dashboards instead.

**Video file name:** `Milestone.3.IER.DWH.BI.Video.mp4`.

- **Under 100 MB:** put it in `docs/` and commit it.
- **Over 100 MB:** GitHub rejects files this big. Upload it to Google Drive or YouTube (unlisted) and add the link to the README.

## D. Optional: rebuild the Excel files and report from your own run

The files in `docs/` were built from our test run. To rebuild them from your own run after refresh 2:

```powershell
docker compose exec airflow-scheduler pip install --user openpyxl matplotlib reportlab
docker compose exec airflow-scheduler python /opt/pipeline/scripts/render_ier_previews.py
docker compose exec airflow-scheduler python /opt/pipeline/scripts/build_m3_excels.py
docker compose exec airflow-scheduler python /opt/pipeline/scripts/build_m3_report.py
```

Then commit the changed files in `docs/`.
