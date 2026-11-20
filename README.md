# Dokumentation – OpenCellID: Abschätzung der GSM/UMTS/LTE-Abdeckung

Big Data – Practical Exam, Wintersemester 2026/2027, DHBW
Thema: *Use OpenCellID Data To Estimate GSM/UMTS/LTE Coverage*

---

## 1. Ziel und Überblick

Für einen beliebigen Ort (Breitengrad, Längengrad) wird abgeschätzt, wie gut die Mobilfunkabdeckung
für **GSM**, **UMTS** und **LTE** ist. Datengrundlage ist die öffentliche Zelldatenbank von
[OpenCellID](https://www.opencellid.org).

Der gesamte Datenfluss ist in **Apache Airflow** implementiert und läuft automatisch (täglicher DAG).
Alle Komponenten laufen in Docker Compose.

```
                     (1) download            (2) raw_ingest          (3) raw_to_final          (4) final_to_mongo
 OpenCellID API  ───────────────►  /data  ─────────────────►  HDFS RAW  ─────────────────►  HDFS FINAL  ─────────────────►  MongoDB  ──►  Express-API  ──►  React-Frontend
 Full-Dump + Diffs   Python-Skript  (CSV)   HiveQL (PyHive)   CSV, partitioniert   PySpark    Parquet, partitioniert  PySpark   telecom.       /api/coverage    Formular Lat/Lon
                                                              nach radio + batch              nach radio                        cell_towers
                                                     └──────── Hive External Tables (ddl/*.sql) liegen über RAW und FINAL ────────┘
```

| Komponente | Technologie | Container |
|---|---|---|
| Orchestrierung | Apache Airflow 2.10 (`standalone`) | `airflow` |
| Verteiltes Dateisystem | HDFS (Hadoop 3.4.1, 1 NameNode + 2 DataNodes, Replikationsfaktor 2) | `namenode`, `datanode`, `datanode2` |
| SQL auf HDFS | Apache Hive 4.0 (HiveServer2, Tez Local Mode) | `hive` |
| Transformation | PySpark 3.5 (Local Mode im Airflow-Container) | `airflow` |
| Endnutzer-Datenbank | MongoDB 7.0 | `mongo` |
| Backend | Node.js 22 + Express + Mongoose | `backend` |
| Frontend | React 19 + Vite + Tailwind CSS | `frontend` |

---

## 2. Datenquelle

### 2.1 API

| | |
|---|---|
| Anbieter | OpenCellID (Unwired Labs), crowd-sourced Zelldatenbank |
| Endpunkt | `https://opencellid.org/ocid/downloads?token=<API_KEY>&type=<full\|diff>&file=<dateiname>` |
| Full-Dump | `cell_towers.csv.gz` – alle Zellen weltweit (~120 MB gz, ~430 MB CSV, ~5,5 Mio. Zeilen) |
| Tägliches Diff | `OCID-diff-cell-export-YYYY-MM-DD-T000000.csv.gz` – neue/geänderte Zellen eines Tages (~2 MB gz) |
| Authentifizierung | API-Key, in Airflow als Variable `OPENCELLID_API_KEY` (aus `.env`, nie im Code) |
| Limits | Downloads pro Key und Tag begrenzt (HTTP 429) → Downloader lädt bereits vorhandene Dateien nicht erneut |

### 2.2 Datenstruktur

Full-Dump und Diffs haben dieselbe CSV-Struktur (mit Kopfzeile):

```
radio,mcc,net,area,cell,unit,lon,lat,range,samples,changeable,created,updated,averageSignal
UMTS,262,2,801,86355,0,13.285512,52.522202,1000,7,1,1282569574,1300155341,0
```

| Spalte | Bedeutung |
|---|---|
| `radio` | Funktechnologie: GSM, UMTS, LTE, NR (5G), CDMA |
| `mcc` | Mobile Country Code (z. B. 262 = Deutschland) |
| `net` | Mobile Network Code (Netzbetreiber, z. B. 2 = Vodafone) |
| `area` | Location Area Code (LAC) bzw. Tracking Area Code (TAC) |
| `cell` | Cell ID |
| `unit` | PSC (UMTS) bzw. PCI (LTE) |
| `lon`, `lat` | geschätzte Position der Zelle (WGS84) |
| `range` | geschätzter Abdeckungsradius in Metern |
| `samples` | Anzahl der Messungen, aus denen die Position berechnet wurde |
| `changeable` | 1 = Position aus Messungen berechnet, 0 = feste Position |
| `created`, `updated` | Unix-Zeitstempel (Sekunden) der Erstellung bzw. letzten Änderung |
| `averageSignal` | durchschnittliche Signalstärke (meist 0, also nicht verwendbar) |

Eine Zelle ist eindeutig durch **(radio, mcc, net, area, cell)** identifiziert.

### 2.3 Vorgehen bei der Datenbeschaffung

Ein einziger DAG `opencellid` übernimmt beides automatisch:

1. **Initial Load (automatisch):** Enthält der RAW-Layer noch keinen Full-Dump (`batch=full-*`), z. B. beim
   allerersten Lauf, lädt der DAG zuerst `cell_towers.csv.gz` als Baseline.
2. **Delta Load (täglich):** Jeder Lauf lädt das Diff des Vortags (`{{ ds }}`) und mergt es in den Datenbestand.
3. **Neue Baseline (optional):** Mit dem Parameter `full_reload = true` („Trigger DAG w/ config“) wird
   ein aktueller Full-Dump neu heruntergeladen, auch wenn schon einer vorhanden ist.
4. Alle gelieferten Dateien bleiben im RAW-Layer erhalten (eigene Partition `batch=` pro Lieferung),
   d. h. der FINAL-Layer kann jederzeit vollständig aus RAW neu berechnet werden.

---

## 3. Datenmodell (Layer)

| Layer | Ort | Format | Inhalt |
|---|---|---|---|
| **Landing** | `./data` (Host) = `/data` (Container) | CSV / CSV.gz | heruntergeladene Originaldateien |
| **Stage** | `hdfs:///user/hadoop/opencellid/stage/` | CSV | temporär: genau eine Datei, die gerade geladen wird; wird danach geleert |
| **RAW** | `hdfs:///user/hadoop/opencellid/raw/radio=<R>/batch=<full-DATUM\|diff-DATUM>/` | CSV, alle Spalten STRING | Daten exakt wie geliefert, **partitioniert nach radio** (Vorgabe) und Lieferung |
| **FINAL** | `hdfs:///user/hadoop/opencellid/final/radio=<R>/` | Parquet, typisiert | Full-Dump + alle Diffs gemergt, bereinigt, dedupliziert, reduziert; eine Zeile pro Zelle |
| **Endnutzer-DB** | MongoDB `telecom.cell_towers` | BSON-Dokumente | FINAL-Daten + GeoJSON-Punkt + Datumsfelder, `2dsphere`-Index |
| **Frontend** | `http://localhost:5173` | React | Eingabe Lat/Lon → Ergebnis GSM / UMTS / LTE |

### 3.1 DDLs (eine Datei pro Tabelle, Dateiname = Tabellenname)

| Tabelle | Datei | Typ |
|---|---|---|
| `telecom.cell_towers_stage` | [`ddl/cell_towers_stage.sql`](ddl/cell_towers_stage.sql) | Hive External Table, TEXTFILE, `skip.header.line.count=1` |
| `telecom.cell_towers_raw` | [`ddl/cell_towers_raw.sql`](ddl/cell_towers_raw.sql) | Hive External Table, TEXTFILE, `PARTITIONED BY (radio, batch)` |
| `telecom.cell_towers_final` | [`ddl/cell_towers_final.sql`](ddl/cell_towers_final.sql) | Hive External Table, PARQUET, `PARTITIONED BY (radio)` |
| MongoDB `cell_towers` | [`ddl/mongo/cell_towers.schema.json`](ddl/mongo/cell_towers.schema.json) | `$jsonSchema`-Validator (strict) |

MongoDB-Indizes (bei jedem Lauf in `spark/jobs/final_to_mongo.py` auf der Staging-Collection gebaut):
`{ location: "2dsphere" }` für die Umkreissuche und `{ mcc: 1, net: 1 }` für Betreiberfilter.

### 3.2 Schema FINAL vs. RAW (Reduktion)

| RAW (STRING) | FINAL | Begründung |
|---|---|---|
| radio | radio (Partition) | |
| mcc, net, area | INT | |
| cell | BIGINT | LTE-Cell-IDs > 2³¹ |
| unit | INT | |
| lon, lat | DOUBLE | |
| range, samples | INT (fehlend → 0) | |
| created, updated | BIGINT | |
| changeable | **entfernt** | für Abdeckung nicht relevant |
| averagesignal | **entfernt** | fast immer 0 |

---

## 4. ETL-Workflow in Airflow

### 4.1 DAGs

| DAG | Datei | Schedule | Spark-Jobs | Parameter |
|---|---|---|---|---|
| `opencellid` | [`airflow/dags/airflow_dag_opencellid.py`](airflow/dags/airflow_dag_opencellid.py) | täglich 06:00 UTC (`0 6 * * *`) | PySpark ([`spark/jobs`](spark/jobs)) | `full_reload` (boolean, Standard `false`) |
| `opencellid_java` | [`airflow/dags/airflow_dag_opencellid_java.py`](airflow/dags/airflow_dag_opencellid_java.py) | manuell (`schedule=None`) | Java ([`spark/java`](spark/java)) | `full_reload` (boolean, Standard `false`) |

Beide DAGs werden von derselben Funktion `build_dag()` in
[`airflow/dags/opencellid_pipeline.py`](airflow/dags/opencellid_pipeline.py) erzeugt. Sie haben also exakt
dieselben Tasks und Regeln und unterscheiden sich nur im Befehl der beiden Spark-Schritte `raw_to_final`
und `final_to_mongo` (siehe Abschnitt 11). Der Java-DAG läuft nur manuell, weil beide DAGs dieselbe
Stage-Tabelle, denselben FINAL-Layer und dieselbe MongoDB-Collection nutzen und nie gleichzeitig laufen dürfen.
Auslösen mit einem Datum, dessen Diff schon veröffentlicht ist, z. B.
`airflow dags trigger opencellid_java -e 2026-11-18T12:00:00`.

```
                                ┌─► download_full ─► raw_ingest_full ─┐   (nur ohne Baseline oder bei full_reload)
hive_ddl ─► check_baseline ─────┤                                     ├─► download_diff ─► raw_ingest_diff ─► raw_to_final ─► hive_final_partitions ─► final_to_mongo
                                └─────────────────────────────────────┘   (Normalfall: nur Delta)
```

`check_baseline` ist ein Branch: Der nicht gewählte Zweig wird übersprungen (*skipped*), `download_diff`
läuft in beiden Fällen (`trigger_rule = none_failed_min_one_success`).

![Airflow-DAG opencellid](docs/airflow_dag.png)
*Täglicher Lauf (Delta Load): Im RAW-Layer liegt bereits ein Full-Dump, daher wählt `check_baseline` den
Diff-Zweig und `download_full` / `raw_ingest_full` werden übersprungen (rosa = skipped).*

Verpasste Tage werden nachgeholt (`catchup=True`), immer nur ein Lauf gleichzeitig (`max_active_runs=1`).
Fehlerbehandlung: 2 Retries im Abstand von 10 Minuten (das Diff wird evtl. verspätet veröffentlicht),
`download_full` ohne Retry (jeder Versuch zählt zum API-Tageslimit), `execution_timeout` 2 h pro Task,
`dagrun_timeout` 4 h.

### 4.2 Tasks, Zweck und Business Rules

#### Task 1 – `hive_ddl`

| | |
|---|---|
| Operator | `BashOperator` |
| Skript | [`airflow/apply_ddl.py`](airflow/apply_ddl.py) (PyHive → HiveServer2) |

Business Rules:
- Legt die Datenbank `telecom` und alle Tabellen aus `ddl/*.sql` an (`CREATE ... IF NOT EXISTS` → idempotent).
- Für partitionierte Tabellen wird `MSCK REPAIR TABLE` ausgeführt, damit neue HDFS-Ordner als Partitionen registriert werden.
- Gibt zur Kontrolle die Zeilenanzahl pro Radio aus `cell_towers_final` aus.

#### Task 2 – `check_baseline`

| | |
|---|---|
| Operator | `@task.branch` (Python, PyHive) |
| Eingabe | `SHOW PARTITIONS telecom.cell_towers_raw`, Parameter `full_reload` |
| Ausgabe | nächster Task: `download_full` oder `download_diff` |

Business Rules:
- `full_reload = true` → `download_full` (neue Baseline erzwungen).
- Keine RAW-Partition `batch=full-*` vorhanden → `download_full` (Initial Load, z. B. erster Lauf oder leeres HDFS).
- Sonst → `download_diff` (normaler täglicher Delta Load); der Full-Zweig wird übersprungen.

#### Task 3 – `download_full` / `download_diff`

| | |
|---|---|
| Operator | `BashOperator` |
| Skript | [`airflow/download_opencellid.py`](airflow/download_opencellid.py) (`--mode full [--force]` bzw. `--mode diff --date {{ ds }}`) |
| Eingabe | OpenCellID-API |
| Ausgabe | `/data/cell_towers.csv(.gz)` bzw. `/data/diff/OCID-diff-cell-export-<ds>-T000000.csv(.gz)` |

Business Rules:
- **Idempotent:** existiert die Datei schon, wird nicht erneut heruntergeladen (schont das API-Tageslimit).
  Ausnahme: bei `full_reload` wird `--force` übergeben, dann werden Full-Dump und entpackte CSV neu geholt.
  Schlägt der erneute Download fehl, bleibt die alte Datei unverändert (Download in `.part`-Datei).
- Download erst in eine `.part`-Datei, danach atomares Umbenennen → keine halben Dateien bei Abbruch.
- Die Antwort muss mit der gzip-Signatur (`1f 8b`) beginnen, sonst ist es eine Fehlermeldung der API → Task schlägt fehl.
- HTTP 404 / leere Antwort → Diff noch nicht veröffentlicht → Task schlägt fehl → Airflow-Retry.
- HTTP 401/403 (Key ungültig / Kontingent erschöpft) und 429 (Rate Limit) werden mit klarer Meldung abgebrochen.
- Entpacken per Streaming (`.csv.gz` → `.csv`), damit auch große Dateien wenig RAM brauchen.
- API-Key kommt ausschließlich aus der Airflow-Variable `OPENCELLID_API_KEY`.

#### Task 4 – `raw_ingest_full` / `raw_ingest_diff`

| | |
|---|---|
| Operator | `BashOperator` |
| Skript | [`airflow/run_sql.py`](airflow/run_sql.py) führt [`sql/raw_ingest.sql`](sql/raw_ingest.sql) aus (HiveQL über PyHive) |
| Parameter | `input` = Pfad der CSV, `batch` = `full-<Downloaddatum>` bzw. `diff-<ds>` |
| Ausgabe | `telecom.cell_towers_raw`, Partition `radio=<R>/batch=<batch>` |

Ablauf:
1. `LOAD DATA LOCAL INPATH ... OVERWRITE INTO TABLE cell_towers_stage` – kopiert die CSV ins HDFS (Stage).
2. `INSERT OVERWRITE TABLE cell_towers_raw PARTITION (radio, batch) SELECT ...` – dynamische Partitionierung nach Radio.
3. `TRUNCATE TABLE cell_towers_stage` – Stage wieder leeren.

Business Rules:
- Daten bleiben **unverändert** (alle Spalten STRING). Einzige Änderung: `radio` wird in Großbuchstaben geschrieben.
- Zeilen ohne gültiges `radio` (Regex `^[A-Za-z0-9_]{1,10}$`) werden verworfen, da sie keiner Partition zugeordnet werden können.
- Kopfzeile wird über `skip.header.line.count=1` übersprungen.
- **Idempotent:** ein erneuter Lauf desselben Batches überschreibt nur dessen Partitionen, andere Batches bleiben erhalten (Historie).
- Der Batch-Name des Full-Dumps ist das **tatsächliche Downloaddatum** (Änderungszeit von
  `cell_towers.csv.gz`), nicht das Laufdatum. So trägt ein wiederverwendeter, älterer Dump nie ein
  falsches, neueres Datum, und die Tie-Break-Regel in `raw_to_final` (neuere Lieferung gewinnt) bleibt korrekt.
- `run_sql.py` lässt als Parameterwerte nur `[A-Za-z0-9_./:=-]` zu → keine SQL-Injection über Parameter.

#### Task 5 – `raw_to_final`

| | |
|---|---|
| Operator | `BashOperator` → `spark-submit --master local[2]` |
| Skript | [`spark/jobs/raw_to_final.py`](spark/jobs/raw_to_final.py) (PySpark) |
| Eingabe | gesamter RAW-Layer (Full-Dump + alle Diffs) |
| Ausgabe | `hdfs:///user/hadoop/opencellid/final/radio=<R>/*.parquet` |

Business Rules:
1. **Merge:** Full-Dump und alle Diffs werden gemeinsam gelesen; `radio` und `batch` kommen aus den Ordnernamen.
2. **Typisierung:** Cast nach INT / BIGINT / DOUBLE; fehlende, nicht numerische oder **negative**
   `range`/`samples` werden zu 0 (= unbekannt), da ein negativer Radius bzw. eine negative Messanzahl physikalisch unmöglich ist.
3. **Bereinigung:** Zeilen werden verworfen, wenn
   - `radio` nicht GSM, UMTS, LTE, NR oder CDMA ist,
   - `mcc` nicht im Bereich 0..999 liegt,
   - ein Schlüsselfeld (`net`, `area`, `cell`) fehlt oder nicht numerisch ist,
   - `lat` außerhalb von −90..90 oder `lon` außerhalb von −180..180 liegt,
   - die Koordinate genau 0/0 ist („Null Island“ = fehlende Position).
4. **Deduplizierung:** Schlüssel = (radio, mcc, net, area, cell). Per Window-Funktion (`row_number`) gewinnt
   der Datensatz mit dem **neuesten `updated`**. Bei Gleichstand gewinnt die **neuere Lieferung** (Datum im
   Batch-Namen); am selben Datum gewinnt das Diff, weil es die Änderungen dieses Tages enthält, während der
   am selben Tag geladene Full-Dump ein früherer Stand ist. Damit überschreibt ein neueres Diff den
   Full-Dump und ein späteres Diff ein früheres.
5. **Reduktion:** `changeable` und `averagesignal` werden entfernt.
6. **Optimierung:** Speicherung als **Parquet** (spaltenorientiert, komprimiert), **partitioniert nach radio**,
   innerhalb der Dateien sortiert nach (mcc, net, area, cell).
7. Der FINAL-Layer wird bei jedem Lauf vollständig neu geschrieben (`mode("overwrite")`) → idempotent.
8. Log-Ausgabe: Anzahl RAW-Zeilen, FINAL-Zeilen und entfernte Zeilen (Duplikate + ungültige).

#### Task 6 – `hive_final_partitions`

| | |
|---|---|
| Skript | [`airflow/apply_ddl.py`](airflow/apply_ddl.py) (wie Task 1) |

Zweck: Nach dem Neuschreiben des FINAL-Layers werden die Partitionen per `MSCK REPAIR TABLE` in Hive
registriert, sodass `telecom.cell_towers_final` sofort abfragbar ist. Die ausgegebene Zeilenanzahl pro
Radio dient als Plausibilitätskontrolle.

#### Task 7 – `final_to_mongo`

| | |
|---|---|
| Operator | `BashOperator` → `spark-submit --master local[4]` (4 parallele MongoDB-Verbindungen) |
| Skript | [`spark/jobs/final_to_mongo.py`](spark/jobs/final_to_mongo.py) (PySpark + PyMongo) |
| Eingabe | FINAL-Layer (Parquet) |
| Ausgabe | MongoDB `telecom.cell_towers` |

Business Rules (Enhance + Export):
- **Anreicherung für spätere Abfragen:**
  - `location` = GeoJSON-Punkt `{type: "Point", coordinates: [lon, lat]}` → ermöglicht die Umkreissuche über den `2dsphere`-Index,
  - `createdAt` / `updatedAt` = echte Datumswerte (UTC) zusätzlich zu den Unix-Zeitstempeln,
  - deterministische `_id` = `radio-mcc-net-area-cell`.
- **Collection-Swap („Batch View Swap“):**
  1. Alle FINAL-Zeilen werden per `insert_many` (Batches à 5000, eine Verbindung pro Spark-Partition) in eine
     leere Collection `cell_towers_staging` geschrieben, noch ohne Indizes.
  2. Kontrolle: Die Staging-Collection muss genau so viele Dokumente enthalten wie FINAL Zeilen hat.
  3. Die Indizes (`2dsphere` auf `location`, `{mcc, net}`) werden einmal über den vollständigen Bestand gebaut.
  4. `renameCollection` mit `dropTarget` tauscht `cell_towers_staging` **atomar** gegen `cell_towers`; die alte
     Collection wird dabei gelöscht.

  Vorteile: Das Backend sieht immer entweder den kompletten alten oder den kompletten neuen Stand, nie eine
  Mischung. Zellen, die nicht mehr im FINAL-Layer stehen (z. B. durch eine neue Bereinigungsregel), sind
  automatisch weg, d. h. MongoDB spiegelt FINAL exakt wider und ist genauso selbstkorrigierend. Schlägt
  ein Schritt vor dem Tausch fehl, bleibt die Live-Collection unverändert. Wiederholte Läufe liefern dasselbe
  Ergebnis (idempotent).
- Die Staging-Collection wird mit dem `$jsonSchema`-Validator aus `ddl/mongo/cell_towers.schema.json` angelegt
  (`validationLevel=strict`, `validationAction=error`), der beim Umbenennen erhalten bleibt → fehlerhafte
  Dokumente lassen den Task fehlschlagen statt falsche Daten zu speichern.
  Die Bereinigungsregeln in `raw_to_final` entsprechen genau diesem Schema: Spark bereinigt die Daten,
  MongoDB ist die letzte Kontrollinstanz. Schlägt der Validator trotzdem an, liegt ein Fehler im ETL vor.
- Läuft im Moment des Tauschs gerade eine Backend-Abfrage auf der alten Collection, bricht MongoDB sie mit
  `QueryPlanKilled` ab. Das Backend wiederholt die Abfrage dann einmal auf der neuen Collection
  (`backend/src/lib/swapRetry.js`), der Nutzer merkt davon nichts.

**Laufzeit (gemessen, 5.548.232 Dokumente):**

| Variante | Laufzeit |
|---|---|
| vorher: Upsert (`ReplaceOne`) in die bestehende Collection + Mark-and-Sweep, 2 Kerne | 134 s bzw. 465 s (stark schwankend: MongoDB muss jedes Dokument suchen, ersetzen und alle Indizes pflegen) |
| Collection-Swap, 2 Kerne | 71 s |
| Collection-Swap, 4 Kerne (eingesetzt) | 53 s bzw. 56 s |

Davon entfallen ca. 28 s auf das Lesen von FINAL und den Aufbau der Dokumente in Spark und ca. 12–15 s auf
den Indexaufbau. Mehr als 4 Kerne bringen kaum noch etwas und treiben MongoDB nahe an sein Speicherlimit
von 2,5 GB.

**Trade-offs des Collection-Swaps:**

1. **Die Collection darf nur gelesen werden.** Beim Tausch wird `cell_towers` komplett aus dem FINAL-Layer
   neu aufgebaut. Alles, was zwischendurch auf anderem Weg in die Collection geschrieben wurde, z. B. von
   Nutzern über Frontend → Backend → MongoDB, wäre beim nächsten Lauf ohne Warnung verloren. Deshalb bietet
   das Backend für `cell_towers` nur lesende Endpunkte (`GET`) an. Sollen Nutzer später Daten erfassen
   (z. B. eigene Empfangsmessungen), gehören diese in eine **eigene Collection**, die nicht getauscht wird,
   oder sie werden als zusätzliche Quelle in den RAW-Layer übernommen und laufen dann regulär durch die Pipeline.
2. **Nur für eine begrenzte Datenmenge geeignet.** Jeder Lauf baut den kompletten Bestand neu auf, auch wenn
   sich nur ~1,5 % geändert haben (ca. 86.000 von 5,5 Mio. Zellen pro Diff). Die Laufzeit wächst ungefähr
   linear mit der Datenmenge, und während des Tauschs liegen die Daten doppelt vor (Speicherplatz und
   Arbeitsspeicher von MongoDB). Bei 5,5 Mio. Zellen (ca. 55 s) ist das kein Problem. Der Ansatz stößt an seine
   Grenze, wenn der Neuaufbau einen großen Teil des Zeitfensters zwischen zwei Läufen braucht oder kein Platz
   für eine zweite Kopie vorhanden ist.
3. **Alternative bei großen Datenmengen: inkrementeller Load mit gelegentlichem Komplett-Neuaufbau.**
   - `raw_to_final` merkt sich pro Zelle, aus welcher Lieferung (`batch`) der gültige Datensatz stammt.
   - `final_to_mongo` schreibt per Upsert **nur die Zellen der aktuellen Lieferung** (Delta statt Gesamtbestand).
   - Gelöschte bzw. ungültig gewordene Zellen werden explizit entfernt: Spark vergleicht den neuen mit dem
     vorherigen FINAL-Stand (Anti-Join auf den Schlüssel) und löscht die fehlenden `_id`s in MongoDB.
   - Weil ein reiner Delta-Load nicht selbstkorrigierend ist (geänderte Regeln wirken nicht auf alte Daten),
     läuft zusätzlich **gelegentlich**, z. B. wöchentlich oder nach einer Regeländerung, der Komplett-Neuaufbau
     per Collection-Swap.

   Nachteil: deutlich mehr Logik und Zustand (vorheriger FINAL-Stand), und MongoDB kann zwischen zwei
   Komplett-Läufen vom FINAL-Layer abweichen, wenn ein Delta-Lauf fehlschlägt. Bei der aktuellen Datenmenge
   überwiegt daher der einfache Komplett-Neuaufbau.

---

## 5. Backend (Express-API)

Code: [`backend/src`](backend/src)

| Endpunkt | Zweck |
|---|---|
| `GET /api/health` | Health-Check inkl. MongoDB-Ping |
| `GET /api/coverage?lat=&lon=[&mcc=&net=]` | Abdeckungsabschätzung für einen Punkt (optional pro Betreiber) |
| `GET /api/cells?mcc=&net=&page=&limit=` | Zellen blättern |
| `GET /api/cells/bbox?minLon=&minLat=&maxLon=&maxLat=` | Zellen in einem Rechteck |
| `GET /api/cells/stats` | Anzahl Zellen pro Land (MCC) |

### 5.1 Abdeckungsregel (`/api/coverage`)

Code: [`backend/src/lib/scoring.js`](backend/src/lib/scoring.js) (Regel) und
[`backend/src/routes/coverage.js`](backend/src/routes/coverage.js) (Abfrage).

1. **Eingabe prüfen:** `lat` ∈ [−90, 90], `lon` ∈ [−180, 180], sonst HTTP 400. `mcc`/`net` nur als Ganzzahl
   (Schutz gegen NoSQL-Injection).
2. **Kandidaten suchen:** MongoDB-Aggregation mit `$geoNear` über den `2dsphere`-Index, Suchradius 100 km
   (die größte `range` in den Daten liegt bei ~98 km). Der Filter auf GSM/UMTS/LTE (und optional Betreiber)
   läuft direkt in `$geoNear`. Danach bleiben nur Zellen übrig, deren Reichweite den Punkt erreicht:
   `Entfernung < max(range, 100 m)`.
3. **Jede erreichende Zelle wird gewichtet (0..1):**

   `Gewicht = Nähe × Konfidenz × Aktualität`

   | Faktor | Formel | Bedeutung |
   |---|---|---|
   | Nähe | `1 − (Entfernung / range)²` | 1 direkt am Mast, 0,75 bei halber Reichweite, 0 am Rand |
   | Konfidenz | `min(1, log10(samples + 1) / log10(50))` | 1 Messung → 0,18; 10 → 0,61; ab 50 → 1 |
   | Aktualität | 1,0 bis 1 Jahr alt, dann linear bis 0,5 nach 4 Jahren | alte Zell-IDs sind oft umgeplant oder abgeschaltet |

4. **Pro Technologie** (GSM, UMTS, LTE getrennt) werden die Gewichte zu **effektiven Zellen** summiert
   und auf die Bewertung abgebildet:

   | Bedingung | Ergebnis |
   |---|---|
   | ≥ 4 effektive Zellen | very good |
   | ≥ 2 effektive Zellen | good |
   | mindestens eine Zelle erreicht den Punkt | poor |
   | keine Zelle erreicht den Punkt | none |

**Begründung:** Eine einzelne Zelle hat begrenzte Kapazität und bietet keine Ausfallsicherheit. Bei vielen
Nutzern (z. B. einem Konzert) reicht selbst ein Mast direkt nebenan nicht aus, deshalb ergibt eine Zelle
höchstens „poor“. Gleichzeitig zählt nicht jede Zelle gleich viel: Eine Zelle am Rand ihrer Reichweite,
mit wenigen Messungen oder mit veralteten Daten zählt nur anteilig. Vier solcher schwachen Zellen ergeben
also kein „very good“.

**Grenzen:** `range` und Position sind bei OpenCellID Schätzungen aus Crowd-Sourcing-Messungen, keine
Funkplanung. Sektoren eines Masts (meist 3) sind eigene Zellen mit eigener Kapazität und zählen einzeln,
auch wenn in der Regel nur ein Sektor in Richtung des Punkts strahlt. Daten zur Auslastung gibt es nicht.
Das Ergebnis ist daher eine Abschätzung.

Alle Stellschrauben (Schwellwerte, Gewichte) stehen als Konstanten am Anfang von `scoring.js`.
Unit-Tests: `npm test` im Backend (9 Tests, siehe Abschnitt 10).

Beispielantwort:

```json
{
  "lat": 52.254409790039, "lon": 13.436965942383,
  "result": {
    "GSM":  { "quality": "very good", "cells": 49, "effective_cells": 20.08 },
    "UMTS": { "quality": "poor",      "cells": 2,  "effective_cells": 1.44 },
    "LTE":  { "quality": "very good", "cells": 81, "effective_cells": 31.36 }
  }
}
```

## 6. Frontend

Code: [`frontend/src/App.jsx`](frontend/src/App.jsx) (React + Tailwind, Vite-Dev-Server mit Proxy `/api` → Backend).

- Eingabefelder **Latitude** und **Longitude** und Button **Check Cell Coverage!** (wie im Mockup der Aufgabe).
- Ruft `GET /api/coverage` auf, liest also aus der Endnutzer-Datenbank.
- Zeigt GSM / UMTS / LTE farbig an (grün = very good, gelb = good, rot = poor, grau = none) und die
  Antwortzeit. Beim Überfahren einer Bewertung mit der Maus wird die Anzahl der (effektiven) Zellen angezeigt.

![Frontend](docs/frontend.png)
*Abfrage direkt an der DHBW Stuttgart (48.784063, 9.161949): GSM und LTE „very good“, UMTS „poor“. Der Punkt lässt
sich auch per Klick auf die Karte wählen.*

---

## 7. Starten und Vorführen

```bash
cp .env.example .env            # OPENCELLID_API_KEY und MONGO_ROOT_PASSWORD setzen
docker compose up --build
```

| URL | Dienst |
|---|---|
| http://localhost:8080 | Airflow (User `admin`, Passwort: `docker compose exec airflow cat /airflow_state/standalone_admin_password.txt`) |
| http://localhost:9870 | HDFS-Web-UI (`/user/hadoop/opencellid` durchsuchen; unter *Datanodes* beide DataNodes, bei jeder Datei *Replication 2*) |
| http://localhost:10002 | HiveServer2-Web-UI |
| http://localhost:3000/api/health | Backend |
| http://localhost:5173 | Frontend |

Ablauf der Präsentation:
1. In Airflow den DAG `opencellid` auslösen. Beim ersten Lauf lädt er automatisch zuerst den Full-Dump,
   danach nur noch das Diff (für eine frische Baseline: „Trigger DAG w/ config“ mit `{"full_reload": true}`).
2. Während der Ausführung: Datenquelle, Layer und Tasks anhand dieser Dokumentation erklären;
   in der HDFS-UI die Partitionen `raw/radio=*/batch=*` und `final/radio=*` zeigen.
3. Danach im Frontend eine Koordinate eingeben und **Check Cell Coverage!** drücken.

Kontrollabfragen in Hive (beeline):

```sql
SELECT radio, batch, COUNT(*) FROM telecom.cell_towers_raw GROUP BY radio, batch;
SELECT radio, COUNT(*) FROM telecom.cell_towers_final GROUP BY radio;
```

## 8. Projektstruktur (alle abzugebenden Dateien)

```
airflow/dags/opencellid_pipeline.py           gemeinsame Task-Kette beider DAGs (build_dag)
airflow/dags/airflow_dag_opencellid.py        DAG (Initial Load automatisch + täglicher Delta Load), PySpark
airflow/dags/airflow_dag_opencellid_java.py   gleicher DAG mit den Java-Spark-Jobs (manuell)
airflow/download_opencellid.py                Download-Skript (OpenCellID-API)
airflow/run_sql.py                            führt HiveQL-Dateien über PyHive aus
airflow/apply_ddl.py                          legt Hive-Tabellen an, MSCK REPAIR
sql/raw_ingest.sql                           HiveQL: Stage -> RAW
spark/jobs/raw_to_final.py                   PySpark: RAW -> FINAL
spark/jobs/final_to_mongo.py                 PySpark: FINAL -> MongoDB
spark/java/                                  Java-Port beider Spark-Jobs (Maven, RawToFinal + FinalToMongo, JUnit)
ddl/cell_towers_stage.sql                    DDL Stage-Tabelle
ddl/cell_towers_raw.sql                      DDL RAW-Tabelle
ddl/cell_towers_final.sql                    DDL FINAL-Tabelle
ddl/mongo/cell_towers.schema.json            MongoDB-Schema (Validator)
tests/                                       pytest: raw_to_final, Download-Skript, DAG
backend/                                     Express-API
frontend/                                    React-Frontend
docs/                                        Screenshots (Airflow-DAG, Frontend)
docker-compose.yml, */Dockerfile, hive/*.xml, hadoop/hadoop.env   Infrastruktur
```

## 9. Replikation (HDFS)

HDFS läuft mit **zwei DataNodes** und **Replikationsfaktor 2**: Jeder Block liegt auf beiden DataNodes,
d. h. ein DataNode kann ausfallen, ohne dass Daten verloren gehen.

Wichtig: Den Replikationsfaktor legt in HDFS der **schreibende Client** fest, nicht der NameNode. Deshalb ist
`dfs.replication=2` an drei Stellen gesetzt:

| Wer schreibt | Was | Einstellung |
|---|---|---|
| HDFS-Container | Standard für alle HDFS-Befehle | `hadoop/hadoop.env` |
| Hive (HiveServer2) | RAW-Layer (`raw_ingest`) | `hive/hive-site.xml` (in `core-site.xml` würde es von `hdfs-default.xml` = 3 überschrieben) |
| Spark | FINAL-Layer (`raw_to_final`) | `--conf spark.hadoop.dfs.replication=2` in beiden DAGs |

Kontrolle: `docker compose exec namenode hdfs fsck /user/hadoop/opencellid` → *Average block replication: 2.0*,
*Under-replicated blocks: 0*. Bereits vorhandene Dateien wurden einmalig mit
`hdfs dfs -setrep -R -w 2 /user/hadoop/opencellid` umgestellt.

## 10. Tests

| Bereich | Datei | Geprüft |
|---|---|---|
| FINAL-Layer | [`tests/test_raw_to_final.py`](tests/test_raw_to_final.py) | Typisierung, alle Bereinigungsregeln (inkl. Grenzwerte), `range`/`samples` → 0, Deduplizierung inkl. aller Tie-Breaks (neuestes `updated`, neueres Lieferdatum, Diff vor Full-Dump am selben Tag) |
| Download | [`tests/test_download_opencellid.py`](tests/test_download_opencellid.py) | vorhandene Datei wird nicht erneut geladen, `--force` lädt und entpackt neu, nicht veröffentlichtes Diff lässt den Task fehlschlagen |
| FINAL-Layer (Java) | [`spark/java/src/test/.../RawToFinalTest.java`](spark/java/src/test/java/de/dhbw/opencellid/RawToFinalTest.java) | dieselben Fälle wie `test_raw_to_final.py` für `RawToFinal.buildFinal` (JUnit 5, läuft bei jedem Image-Build in `mvn package`) |
| DAGs | [`tests/test_dag.py`](tests/test_dag.py) | für **beide** DAGs: DAG-Ordner lädt fehlerfrei, PySpark- bzw. Java-Befehl mit gleichen Ressourcen, Task-Kette, Branch-Entscheidung von `check_baseline` (erster Lauf, nur Diffs, Normalfall, `full_reload`), `--force` nur bei `full_reload`, Batch-Name = Downloaddatum |
| Abdeckungsregel | [`backend/src/lib/scoring.test.js`](backend/src/lib/scoring.test.js) | alle Faktoren und Schwellwerte der Bewertung |

```bash
docker compose exec airflow python -m pytest /opt/airflow/tests   # 46 Tests (PySpark im Local Mode)
docker compose build airflow                                       # baut das Java-Jar, 12 JUnit-Tests
docker compose exec backend npm test                              # 9 Tests
```

## 11. Java-Variante

Die beiden Spark-Schritte gibt es zusätzlich als Java-Port ([`spark/java`](spark/java), Maven,
`de.dhbw.opencellid.RawToFinal` und `FinalToMongo`). Die Business Rules sind identisch: `RawToFinal.buildFinal`
entspricht `build_final` in `raw_to_final.py` und wird mit denselben Testfällen geprüft (JUnit bzw. pytest).
Das Jar wird beim Bauen des `airflow`-Images in einer eigenen Maven-Stage erzeugt (`airflow/Dockerfile`, Stage
`jar`). Spark selbst kommt zur Laufzeit aus der PySpark-Installation (gleiche Version 3.5.3), im Jar steckt nur
der MongoDB-Treiber.

## 12. Performance-Vergleich: PySpark vs. Java

**Fragestellung:** Ist eine Spark-Pipeline in Java schneller als in Python? Um das am eigenen Workflow zu
prüfen, gibt es den Java-Port aus Abschnitt 11. Beide DAGs werden aus derselben Task-Kette erzeugt und
unterscheiden sich nur in den Spark-Jobs `raw_to_final` und `final_to_mongo`.

### Messaufbau

- **Aufbau:** Je 3 Läufe pro DAG, abwechselnd (Python, Java, Python, …), alle für dasselbe Diff 2026-11-18
  auf demselben Datenbestand (Full-Dump 2026-11-09 + 3 Diffs).
- **Datenmenge:** 5.814.905 RAW-Zeilen → 5.548.232 FINAL-Zeilen bzw. MongoDB-Dokumente.
- **Ressourcen:** Beide Varianten haben die gleichen Ressourcen: `local[2]` für `raw_to_final`, `local[4]` für
  `final_to_mongo`, 1 GB Driver-Speicher, Docker Desktop.
- **Ergebnis-Check:** Beide Varianten liefern identische Zeilen- und Dokumentanzahlen.

Gemessen am 2026-11-19, Task-Dauern laut Airflow in Sekunden (Mittelwert, in Klammern die Einzelwerte):

| Task | PySpark | Java | Differenz |
|---|---|---|---|
| `raw_to_final` | 18,5 (18,4 / 18,5 / 18,5) | 17,4 (16,9 / 17,6 / 17,6) | −1,1 s (−6 %) |
| `final_to_mongo` | 51,1 (50,8 / 50,3 / 52,2) | 43,9 (42,7 / 43,7 / 45,3) | −7,2 s (−14 %) |
| übrige Tasks (Hive, Download, Branch) | ≈ 9,5 | ≈ 9,5 | gleicher Code |
| **gesamter DAG-Lauf** | **88,8** (87,5 / 88,9 / 90,1) | **79,7** (77,2 / 80,2 / 81,8) | **−9,1 s (−10 %)** |

### Auswertung

- **`raw_to_final`:** Der Job nutzt ausschließlich die DataFrame-API. PySpark erzeugt daraus denselben
  Ausführungsplan, der in der JVM läuft wie bei Java; Python steuert den Job nur. Die gut 1 s Unterschied ist
  im Wesentlichen der Start des Python-Drivers und der Py4J-Brücke.
- **`final_to_mongo`:** Hier entsteht der Hauptunterschied. In PySpark läuft `foreachPartition` mit eigenem
  Python-Code: Jede Zeile wird aus der JVM in einen Python-Worker serialisiert, dort als `dict` aufgebaut und
  von PyMongo nach BSON kodiert. In Java bleibt alles in der JVM. Allein die Schreib-Stage dauert in Java
  etwa 24 s (Shuffle ≈ 4,7 s + Inserts ≈ 19,2 s), in Python etwa 26 s. Der Rest der Differenz entfällt auf den
  Python-Driver und `count()`. Der größte Teil des Tasks ist in beiden Varianten gleich: MongoDB selbst
  (Inserts, Indexaufbau ca. 12–15 s).
- **Fazit:** Java ist schneller, aber nur dort deutlich, wo eigener Code Zeile für Zeile läuft. Solange
  ein Job nur die DataFrame-API nutzt, rechnen beide Varianten in der JVM und sind praktisch gleich schnell.
- **Entscheidung:** Der tägliche DAG `opencellid` bleibt bei PySpark. Java ist pro Lauf rund 9 s (10 %)
  schneller, das spielt bei einem täglichen Lauf von 1,5 min aber keine Rolle. Dafür ist der Python-Code
  kürzer, braucht keinen Build-Schritt (Maven, Jar im Image) und lässt sich ohne Kompilieren testen und
  ändern. Lohnen würde sich Java erst, wenn zeilenweiser Code (UDFs, `foreachPartition`) einen großen Teil
  der Laufzeit ausmacht, etwa bei deutlich größeren Datenmengen.
- **Grenzen der Messung:** Es sind nur 3 Läufe je Variante auf einem Rechner (Docker Desktop, Spark im
  Local Mode). Die Streuung liegt bei etwa ±2 s und damit deutlich unter der gemessenen Differenz. Auf einem
  echten Cluster können die absoluten Werte anders ausfallen.

## 13. Grenzen und mögliche Erweiterungen

- Entwicklungs-Setup: alles auf einem Rechner (beide DataNodes teilen sich dieselbe Festplatte), Hive mit eingebettetem Derby-Metastore ohne
  Authentifizierung, Airflow `standalone` mit SQLite, Spark im Local Mode.
- `raw_to_final` und `final_to_mongo` verarbeiten bei jedem Lauf bewusst den kompletten Bestand
  (~5,5 Mio. Zellen, ca. 23 s bzw. 55 s), obwohl ein Diff nur ~86.000 Zeilen hat. Vorteil: Wie eine
  „Batch View“ wird alles aus dem unveränderlichen RAW-Layer neu berechnet, sodass Korrekturen an den
  Regeln automatisch auch auf alte Daten wirken. Ein rein inkrementeller Load wäre schneller, würde aber
  nicht mehr gültige Zellen in MongoDB zurücklassen.
- Der Collection-Swap setzt voraus, dass `cell_towers` nur gelesen wird, und eignet sich nur, solange der
  Komplett-Neuaufbau schnell genug ist. Trade-offs und Alternative (inkrementeller Load): siehe Task 7.
- Bei OpenCellID gelöschte Zellen werden nicht entfernt, weil die Diffs nur Neuzugänge/Änderungen enthalten
  und solche Zellen daher auch im FINAL-Layer bleiben.
- `catchup=True` + `max_active_runs=1`: War die Umgebung mehrere Tage aus, legt der Scheduler beim
  Neustart für jeden verpassten Tag einen eigenen Lauf an und arbeitet sie nacheinander ab (nie parallel,
  da alle Läufe dieselbe Stage-Tabelle und denselben FINAL-Layer nutzen). Catchup füllt nur Lücken *nach*
  dem letzten geplanten Lauf; ältere Lücken: `airflow dags backfill -s <von> -e <bis> opencellid`.
  Ältere Diffs sind bei OpenCellID evtl. nicht mehr verfügbar und jeder Download zählt zum Tageslimit des API-Keys.
- `range` ist eine Schätzung aus Crowd-Sourcing-Messungen, keine echte Funkplanung. Das Ergebnis ist daher
  eine Abschätzung, keine garantierte Netzqualität.

## 14. Offenlegung des KI-Einsatzes

Der Autor erkennt die Verwendung von künstlicher Intelligenz in Form von Large Language Models beim Erstellen
dieses Projekts an. Der Einsatz umfasst die technische Diskussion über Implementierungsmöglichkeiten sowie die
Generierung des Codes für die gemeinsam besprochenen Lösungen. Eine kritische Reflexion und Überarbeitung des
KI-Outputs wurde durchgehend sichergestellt.

| KI | Einsatzzweck |
| --- | --- |
| **Modell** | |
| Claude Opus 5.5 | - Technische Diskussion von Implementierungsmöglichkeiten <br> - Codegenerierung |
| **Harness** | |
| Claude Code (CLI) | - Technische Diskussion <br> - Codegenerierung |
