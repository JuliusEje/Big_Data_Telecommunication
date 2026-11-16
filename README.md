# Big Data Telecommunication - OpenCellID coverage estimator

Estimates GSM / UMTS / LTE coverage for a place (latitude, longitude) from the public
[OpenCellID](https://www.opencellid.org) cell-tower database.

```
OpenCellID API --(1)--> HDFS raw --(2)--> HDFS final --(3)--> MongoDB --(4)--> Express API --> React UI
 full dump + diffs      CSV by radio       merged, clean       enhanced         /api/coverage    form
                                           Parquet by radio    end-user DB
                        Hive external tables (ddl/*.sql) sit on top of raw and final
Orchestrated by Apache Airflow (2 DAGs).  Everything runs in Docker Compose.
```

## 1. Data source

| | |
|---|---|
| Provider | OpenCellID, `https://opencellid.org/ocid/downloads?token=<API_KEY>&type=<full\|diff>&file=<name>` |
| Full dump | `cell_towers.csv.gz` (~120 MB gz, ~430 MB CSV, ~5.5 M rows) |
| Daily diff | `OCID-diff-cell-export-YYYY-MM-DD-T000000.csv.gz` (changed/new cells of that day) |
| Approach | one **full load** once (baseline), then one **diff per day**; both are kept in the raw layer |
| Limits | the API limits downloads per key per day, so the downloader skips files that already exist |

CSV structure (same for full dump and diffs):

`radio,mcc,net,area,cell,unit,lon,lat,range,samples,changeable,created,updated,averageSignal`

| column | meaning |
|---|---|
| radio | GSM, UMTS, LTE, (CDMA, NR) |
| mcc / net | country code / network (operator) code |
| area, cell | location area code, cell id. Together with radio/mcc/net they identify a tower |
| unit | PSC / PCI |
| lon, lat | tower position (WGS84) |
| range | approximate coverage radius in metres |
| samples | number of measurements behind the position |
| changeable | 1 = position estimated from samples, 0 = fixed position |
| created, updated | Unix timestamps |
| averageSignal | average signal strength (mostly 0) |

## 2. Data model (layers)

| Layer | Location | Format | Content |
|---|---|---|---|
| **Raw** | `hdfs:///user/hadoop/opencellid/raw/radio=<R>/batch=<full-DATE\|diff-DATE>/` | CSV, all strings | exactly what OpenCellID delivered; one folder per radio and load batch (history is kept) |
| **Final** | `hdfs:///user/hadoop/opencellid/final/radio=<R>/` | Parquet, typed | full dump + all diffs merged; one row per cell; cleaned; reduced columns |
| **End-user DB** | MongoDB `telecom.cell_towers` | documents | final data + GeoJSON point + dates, `2dsphere` index |
| **Frontend** | React + Tailwind | | form (lat/lon) -> `GET /api/coverage` -> GSM / UMTS / LTE quality |

Hive tables over HDFS (DDL: **one file per table, file name = table name**):

| Table | DDL |
|---|---|
| `telecom.cell_towers_raw` (partitioned by radio, batch) | [`ddl/cell_towers_raw.sql`](ddl/cell_towers_raw.sql) |
| `telecom.cell_towers_final` (partitioned by radio) | [`ddl/cell_towers_final.sql`](ddl/cell_towers_final.sql) |
| MongoDB collection `cell_towers` (indexes) | [`ddl/mongo/cell_towers.js`](ddl/mongo/cell_towers.js) |

## 3. Airflow DAGs and tasks

Both DAGs have the same pipeline; they only differ in the first step.

| DAG | Schedule | Purpose |
|---|---|---|
| `opencellid_full_load` | manual | initial load / fresh baseline from `cell_towers.csv.gz` |
| `opencellid_daily_diff` | daily 06:00 UTC (enable the toggle in the UI) | add the day's diff |

| Task | Tool | Purpose and business rules |
|---|---|---|
| `download_full` / `download_diff` | `ingest/download_opencellid.py` | Download from the OpenCellID API and unpack. Skips files that already exist (idempotent, saves API quota). Fails (-> Airflow retry, 2x every 10 min) if the diff is not published yet. The API key comes from the Airflow Variable `OPENCELLID_API_KEY`. |
| `raw_ingest` | PySpark `spark/jobs/raw_ingest.py` | Write the CSV unchanged to the **raw** layer, partitioned by `radio` and `batch`. Only rows without a usable radio are dropped. Re-running a batch overwrites only that batch. |
| `raw_to_final` | PySpark `spark/jobs/raw_to_final.py` | **Merge** full dump + all diffs, **clean**, **de-duplicate**, **reduce**, **optimize** (see rules below) and write Parquet to the **final** layer. |
| `hive_tables` | PyHive `ingest/apply_ddl.py` + `ddl/*.sql` | Create/refresh the Hive tables, `MSCK REPAIR TABLE` to register new partitions, print row counts per radio. |
| `final_to_mongo` | PySpark `spark/jobs/final_to_mongo.py` | **Enhance** (GeoJSON `location`, `createdAt`/`updatedAt` dates, deterministic `_id`) and **upsert** into MongoDB. Idempotent. |

Rules applied in `raw_to_final`:

1. Cell key = `(radio, mcc, net, area, cell)`. The **newest** record wins (highest `updated`, then newest batch), so a diff overrides the full dump.
2. Drop rows with a missing key or unusable coordinates (lat outside -90..90, lon outside -180..180, or exactly 0/0).
3. Cast to proper types; missing `range`/`samples` become 0.
4. Drop `changeable` and `averagesignal` (not needed for coverage).
5. Parquet, partitioned by radio, sorted by key inside the files.

## 4. Coverage rule (backend)

`GET /api/coverage?lat=<lat>&lon=<lon>`: for each of GSM / UMTS / LTE count the towers whose
coverage radius (`range`, metres) contains the point (MongoDB `$geoNear`, search radius 35 km).

| towers covering the point | label |
|---|---|
| >= 4 | very good |
| 2 - 3 | good |
| 1 | poor |
| 0 | none |

Thresholds live in `quality()` in `backend/src/routes/coverage.js`.

## 5. Run it

```bash
cp .env.example .env            # set OPENCELLID_API_KEY, MONGO_ROOT_PASSWORD
docker compose up --build
```

| URL | |
|---|---|
| http://localhost:5173 | frontend |
| http://localhost:8080 | Airflow (user `admin`, password: `docker compose exec ingest cat /airflow_state/standalone_admin_password.txt`) |
| http://localhost:9870 | HDFS web UI (browse `/user/hadoop/opencellid`) |
| http://localhost:3000/api/health | backend |

1. In Airflow trigger `opencellid_full_load` once, then enable `opencellid_daily_diff`.
2. Open the frontend and press **Check Cell Coverage!**.

Project layout:

```
ddl/        Hive DDLs (one file per table) + MongoDB indexes
ingest/     Airflow image: downloader, DDL runner, DAGs
spark/jobs/ PySpark jobs (raw_ingest, raw_to_final, final_to_mongo)
backend/    Node.js + Express + Mongoose API
frontend/   Vite + React + Tailwind UI
hadoop/     HDFS config;  hive/  HiveServer2 image
```

## 6. Notes / limits

* Development setup: single-node HDFS, HiveServer2 with an embedded Derby metastore and no authentication, Airflow `standalone` (SQLite), Spark in local mode inside the Airflow container.
* `final_to_mongo` currently upserts the whole final layer on every run (minutes for ~5.5 M cells). An incremental variant can filter on `updated`.
* Cells deleted at OpenCellID are not removed (diffs only contain additions/changes).
