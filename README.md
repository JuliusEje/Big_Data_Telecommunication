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

![Workflow: OpenCellID bis Frontend](docs/workflow.png)

| Komponente | Technologie | Container |
|---|---|---|
| Orchestrierung | Apache Airflow 2.10 | `airflow` |
| Verteiltes Dateisystem | HDFS (Hadoop 3.4.1, 1 NameNode + 2 DataNodes, Replikationsfaktor 2) | `namenode`, `datanode`, `datanode2` |
| SQL auf HDFS | Apache Hive 4.0 | `hive` |
| Transformation | PySpark 3.5 | `airflow` |
| Endnutzer-Datenbank | MongoDB 7.0 | `mongo` |
| Backend | Node.js 22 + Express + Mongoose | `backend` |
| Frontend | React 19 + Vite + Tailwind CSS | `frontend` |

---

## 2. Datenquelle

### 2.1 API

| | |
|---|---|
| Anbieter | OpenCellID |
| Endpunkt | `https://opencellid.org/ocid/downloads?token=<API_KEY>&type=<full\|diff>&file=<dateiname>` |
| Full-Dump | `cell_towers.csv.gz` – alle Zellen weltweit (~120 MB gz, ~430 MB CSV, ~5,5 Mio. Zeilen) |
| Tägliches Diff | `OCID-diff-cell-export-YYYY-MM-DD-T000000.csv.gz` – neue/geänderte Zellen eines Tages (~2 MB gz) |
| Authentifizierung | API-Key |
| Limits | Downloads pro Key und Tag begrenzt (HTTP 429) → bereits vorhandene Dateien werden nicht erneut geladen |

### 2.2 Datenstruktur

Full-Dump und Diffs haben dieselbe CSV-Struktur (mit Kopfzeile, laut OpenCellID-Doku „Database format“):

```
radio,mcc,net,area,cell,unit,lon,lat,range,samples,changeable,created,updated,averageSignal
UMTS,262,2,801,86355,0,13.285512,52.522202,1000,7,1,1282569574,1300155341,0
```

| Spalte | Bedeutung |
|---|---|
| `radio` | Funktechnologie (GSM, UMTS, LTE, NR, CDMA) |
| `mcc`, `net` | Länder- und Netzbetreiber-Code (262 = Deutschland) |
| `area`, `cell` | Location/Tracking Area Code und Cell-ID |
| `unit` | PSC (UMTS) bzw. PCI (LTE) |
| `lon`, `lat` | geschätzte Position der Zelle |
| `range` | geschätzte Reichweite in Metern |
| `samples` | Anzahl der Messungen, die der Zelle zugeordnet wurden |
| `created`, `updated` | Unix-Zeitstempel: Zelle erstmals bzw. zuletzt gesehen |
| `changeable`, `averageSignal` | veraltet (laut Doku immer 1 bzw. 0) |

Eine Zelle ist eindeutig durch **(radio, mcc, net, area, cell)** identifiziert.

### 2.3 Vorgehen bei der Datenbeschaffung

Ein einziger DAG `opencellid` ([`airflow_dag_opencellid.py`](airflow/dags/airflow_dag_opencellid.py), Task-Kette in
[`opencellid_pipeline.py`](airflow/dags/opencellid_pipeline.py)) läuft täglich um 06:00 UTC und übernimmt alles automatisch:

1. **Initial Load:** Enthält der RAW-Layer noch keinen Full-Dump (`batch=full-*`), z. B. beim ersten Lauf,
   lädt der DAG zuerst `cell_towers.csv.gz` als Baseline.
2. **Delta Load (täglich):** Jeder Lauf lädt das Diff des Vortags (`{{ ds }}`) und mergt es in den Datenbestand.
3. **Neue Baseline (optional):** Mit `full_reload = true` („Trigger DAG w/ config“) wird ein aktueller
   Full-Dump geholt, auch wenn schon einer vorhanden ist.

Alle Lieferungen bleiben im RAW-Layer erhalten (eigene Partition `batch=` pro Lieferung), der FINAL-Layer kann
daher jederzeit vollständig aus RAW neu berechnet werden.

![Airflow-DAG opencellid](docs/airflow_dag.png)
*Täglicher Lauf (Delta Load): Im RAW-Layer liegt bereits ein Full-Dump, daher wählt `check_baseline` den
Diff-Zweig und `download_full` / `raw_ingest_full` werden übersprungen (rosa = skipped).*

`check_baseline` ist ein Branch, `download_diff` läuft in beiden Fällen (`trigger_rule = none_failed_min_one_success`).
Verpasste Tage werden nachgeholt (`catchup=True`), immer nur ein Lauf gleichzeitig (`max_active_runs=1`).
Bei Fehlern gibt es 2 Retries im Abstand von 10 Minuten (das Diff wird evtl. verspätet veröffentlicht);
`download_full` hat keinen Retry, weil jeder Versuch zum API-Tageslimit zählt.

---

## 3. Datenmodell (Layer)

| Layer | Ort | Format | Inhalt |
|---|---|---|---|
| **Landing** | `./data` (Host) = `/data` (Container) | CSV / CSV.gz | heruntergeladene Originaldateien |
| **Stage** | `hdfs:///user/hadoop/opencellid/stage/` | CSV | temporär: die gerade geladene Datei, danach geleert |
| **RAW** | `hdfs:///user/hadoop/opencellid/raw/radio=<R>/batch=<full-DATUM\|diff-DATUM>/` | CSV, alle Spalten STRING | Daten exakt wie geliefert, **partitioniert nach radio** (Vorgabe) und Lieferung |
| **FINAL** | `hdfs:///user/hadoop/opencellid/final/radio=<R>/` | Parquet, typisiert | Full-Dump + alle Diffs gemergt, bereinigt, dedupliziert, reduziert; eine Zeile pro Zelle |
| **Endnutzer-DB** | MongoDB `telecom.cell_towers` | BSON-Dokumente | FINAL-Daten + GeoJSON-Punkt + Datumsfelder, `2dsphere`-Index |
| **Frontend** | `http://localhost:5173` | React | Eingabe Lat/Lon → Ergebnis GSM / UMTS / LTE |

### 3.1 DDLs

Alle DDLs liegen im Ordner [`ddl/`](ddl), eine Datei pro Tabelle, Dateiname = Tabellenname:
`cell_towers_stage.sql`, `cell_towers_raw.sql`, `cell_towers_final.sql` (Hive External Tables) sowie
`mongo/cell_towers.schema.json` (MongoDB-`$jsonSchema`-Validator).

### 3.2 Replikation (HDFS)

HDFS läuft mit **zwei DataNodes** und **Replikationsfaktor 2**: Jeder Block liegt auf beiden, ein DataNode kann
ausfallen, ohne dass Daten verloren gehen. Den Faktor legt der **schreibende Client** fest, deshalb ist
`dfs.replication=2` an drei Stellen gesetzt:

| Wer schreibt | Was | Einstellung |
|---|---|---|
| HDFS-Container | Standard für alle HDFS-Befehle | `hadoop/hadoop.env` |
| Hive | RAW-Layer | `hive/hive-site.xml` (in `core-site.xml` würde es von `hdfs-default.xml` = 3 überschrieben) |
| Spark | FINAL-Layer | `--conf spark.hadoop.dfs.replication=2` im DAG |

Kontrolle: `docker compose exec namenode hdfs fsck /user/hadoop/opencellid` → *Average block replication: 2.0*.

---

## 4. ETL-Workflow: Tasks

Alle Tasks sind `BashOperator`, nur `check_baseline` ist ein Python-Branch (`@task.branch`).

| Task | Zweck | Eingabe → Ausgabe | Skript |
|---|---|---|---|
| `hive_ddl` | Legt Datenbank, Tabellen und Partitionen an (idempotent) | `ddl/*.sql` → Hive-Tabellen | [`apply_ddl.py`](airflow/apply_ddl.py) |
| `check_baseline` | Entscheidet, ob ein Full-Dump nötig ist | RAW-Partitionen + `full_reload` → `download_full` oder `download_diff` | [`opencellid_pipeline.py`](airflow/dags/opencellid_pipeline.py) |
| `download_full` / `download_diff` | Lädt Full-Dump bzw. Diff des Tages und entpackt ihn | OpenCellID-API → `/data/cell_towers.csv`, `/data/diff/*.csv` | [`download_opencellid.py`](airflow/download_opencellid.py) |
| `raw_ingest_full` / `raw_ingest_diff` | Schreibt die CSV unverändert in RAW | CSV → `cell_towers_raw` (`radio=<R>/batch=<B>`) | [`run_sql.py`](airflow/run_sql.py) + [`raw_ingest.sql`](sql/raw_ingest.sql) |
| `raw_to_final` | Merged, bereinigt und dedupliziert alle Lieferungen | gesamtes RAW → FINAL (Parquet) | [`raw_to_final.py`](spark/jobs/raw_to_final.py) |
| `hive_final_partitions` | Registriert die FINAL-Partitionen in Hive | FINAL → `cell_towers_final` abfragbar | [`apply_ddl.py`](airflow/apply_ddl.py) |
| `final_to_mongo` | Reichert die Daten an und lädt sie in die Endnutzer-DB | FINAL → MongoDB `telecom.cell_towers` | [`final_to_mongo.py`](spark/jobs/final_to_mongo.py) |

### Business Rules

- **Download:** idempotent (vorhandene Datei wird nicht erneut geladen, bei `full_reload` mit `--force`); Download in `.part`-Datei
  mit atomarem Umbenennen; Antwort muss gzip sein, sonst Fehler; HTTP 404 = Diff noch nicht veröffentlicht → Task schlägt fehl → Retry.
- **raw_ingest:** Daten bleiben unverändert (alle Spalten STRING, nur `radio` in Großbuchstaben); Zeilen ohne gültiges `radio` werden
  verworfen; ein erneuter Lauf überschreibt nur den eigenen Batch. Der Batch-Name des Full-Dumps ist das **tatsächliche Downloaddatum**,
  nicht das Laufdatum, damit die Tie-Break-Regel von `raw_to_final` auch bei einem wiederverwendeten, älteren Dump stimmt.
- **raw_to_final:**
  1. *Merge:* Full-Dump und alle Diffs werden gemeinsam gelesen.
  2. *Typisierung:* INT / BIGINT / DOUBLE (`cell` als BIGINT, LTE-IDs > 2³¹); fehlende oder negative `range`/`samples` → 0 (unbekannt).
  3. *Bereinigung:* verworfen werden unbekanntes `radio`, `mcc` ∉ 0..999, fehlende Schlüsselfelder, ungültige Koordinaten und exakt 0/0.
  4. *Deduplizierung:* je Zelle gewinnt das neueste `updated`; bei Gleichstand die neuere Lieferung, am selben Tag das Diff
     (es enthält die Änderungen des Tages, der Full-Dump ist ein früherer Stand).
  5. *Reduktion:* `changeable` und `averagesignal` entfallen (konstant, siehe 2.2).
  6. *Optimierung:* Parquet, partitioniert nach `radio`, sortiert nach Schlüssel; FINAL wird bei jedem Lauf komplett neu geschrieben (idempotent).
- **final_to_mongo:**
  - *Anreicherung:* GeoJSON-`location` (→ `2dsphere`-Index für die Umkreissuche), `createdAt`/`updatedAt` als Datumswerte,
    deterministische `_id` = `radio-mcc-net-area-cell`, zusätzlich Index auf `{mcc, net}`.
  - *Collection-Swap:* (1) alle Zeilen per `insert_many` in eine leere Collection `cell_towers_staging` mit striktem Validator,
    (2) Dokumentanzahl = FINAL-Zeilen prüfen, (3) Indizes einmal bauen, (4) `renameCollection` tauscht atomar gegen `cell_towers`.
  - *Vorteile:* Das Backend sieht nie einen Mischstand; MongoDB spiegelt FINAL exakt (ungültig gewordene Zellen verschwinden);
    schlägt ein Schritt vor dem Tausch fehl, bleibt die Live-Collection unverändert; wiederholte Läufe liefern dasselbe Ergebnis.
  - *Validator:* `ddl/mongo/cell_towers.schema.json` entspricht den Bereinigungsregeln, MongoDB ist die letzte Kontrollinstanz.
  - *Abfrage während des Tauschs:* MongoDB bricht sie mit `QueryPlanKilled` ab, das Backend wiederholt sie einmal ([`swapRetry.js`](backend/src/lib/swapRetry.js)).

### Trade-offs des Collection-Swaps

1. **Nur lesender Zugriff:** Jeder Tausch baut `cell_towers` aus FINAL neu auf; anderweitig geschriebene Daten gingen verloren.
   Das Backend bietet deshalb nur `GET`-Endpunkte. Nutzerdaten (z. B. eigene Messungen) gehören in eine eigene Collection
   oder als zusätzliche Quelle in den RAW-Layer.
2. **Begrenzte Datenmenge:** Jeder Lauf baut den kompletten Bestand neu auf (5,5 Mio. Zellen), obwohl ein Diff nur ~86.000 (~1,5 %)
   enthält; die Laufzeit wächst linear, und während des Tauschs liegen die Daten doppelt vor. Bei ca. 55 s unkritisch, eine Grenze
   ist erreicht, wenn der Neuaufbau einen großen Teil des Zeitfensters zwischen zwei Läufen braucht oder der Platz für eine zweite Kopie fehlt.
3. **Alternative für große Datenmengen:** inkrementeller Load. Upsert nur der Zellen der aktuellen Lieferung (`raw_to_final` merkt sich
   den `batch`), ungültig gewordene Zellen werden per Anti-Join gegen den vorherigen FINAL-Stand entfernt. Weil ein Delta-Load nicht
   selbstkorrigierend ist (geänderte Regeln wirken nicht auf alte Daten), braucht es zusätzlich gelegentlich einen Komplett-Neuaufbau per Swap.
   Nachteil: mehr Logik und Zustand, und MongoDB kann nach einem fehlgeschlagenen Delta-Lauf vom FINAL-Layer abweichen.
   Bei der aktuellen Datenmenge überwiegt der einfache Komplett-Neuaufbau.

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

Code: [`scoring.js`](backend/src/lib/scoring.js) (Regel) und [`coverage.js`](backend/src/routes/coverage.js) (Abfrage).

1. **Kandidaten:** `$geoNear` über den `2dsphere`-Index, Radius 100 km (die größte `range` liegt bei ~98 km), nur GSM/UMTS/LTE.
   Behalten werden Zellen, deren Reichweite den Punkt erreicht: `Entfernung < max(range, 100 m)`. Eingaben werden geprüft
   (sonst HTTP 400), `mcc`/`net` nur als Ganzzahl (Schutz vor NoSQL-Injection).
2. **Gewicht je Zelle (0..1):** `Gewicht = Nähe × Konfidenz × Aktualität`

   | Faktor | Formel | Bedeutung |
   |---|---|---|
   | Nähe | `1 − (Entfernung / range)²` | 1 direkt am Mast, 0,75 bei halber Reichweite, 0 am Rand |
   | Konfidenz | `min(1, log10(samples + 1) / log10(50))` | 1 Messung → 0,18; 10 → 0,61; ab 50 → 1 |
   | Aktualität | 1,0 bis 1 Jahr seit `updated`, dann linear bis 0,5 nach 4 Jahren | Annahme: lange nicht gesehene Zellen sind eher umgeplant oder abgeschaltet |

3. **Bewertung je Technologie:** Die Gewichte werden zu **effektiven Zellen** summiert.

   | Bedingung | Ergebnis |
   |---|---|
   | ≥ 4 effektive Zellen | very good |
   | ≥ 2 effektive Zellen | good |
   | mindestens eine Zelle erreicht den Punkt | poor |
   | keine Zelle erreicht den Punkt | none |

**Begründung:** Eine einzelne Zelle hat begrenzte Kapazität und keine Ausfallsicherheit (z. B. bei einem Konzert), deshalb
ergibt sie höchstens „poor“. Zellen am Rand ihrer Reichweite, mit wenigen Messungen oder alten Daten zählen nur anteilig,
vier solche schwachen Zellen ergeben also kein „very good“.

---

## 6. Frontend

Code: [`frontend/src/App.jsx`](frontend/src/App.jsx) (React + Tailwind, Vite-Dev-Server mit Proxy `/api` → Backend).

- Eingabefelder **Latitude** und **Longitude** und Button **Check Cell Coverage!** (wie im Mockup der Aufgabe), Punkt auch per Klick auf die Karte wählbar.
- Ruft `GET /api/coverage` auf, liest also aus der Endnutzer-Datenbank.
- Zeigt GSM / UMTS / LTE farbig an (grün = very good, gelb = good, rot = poor, grau = none); beim Überfahren mit der Maus erscheint die Anzahl der (effektiven) Zellen.

![Frontend](docs/frontend.png)
*Abfrage direkt an der DHBW Stuttgart (48.784063, 9.161949): GSM und LTE „very good“, UMTS „poor“.*

---

## 7. Laufzeitmessungen

Alle Messungen auf einem Rechner (Docker Desktop, Spark im Local Mode), Task-Dauern laut Airflow, 5.548.232 Dokumente in MongoDB.

### 7.1 MongoDB-Load: Upsert vs. Collection-Swap

| Variante | Laufzeit |
|---|---|
| Upsert (`ReplaceOne`) in die bestehende Collection + Mark-and-Sweep, 2 Kerne | 134 s bzw. 465 s (stark schwankend: jedes Dokument muss gesucht, ersetzt und alle Indizes gepflegt werden) |
| Collection-Swap, 2 Kerne | 71 s |
| Collection-Swap, 4 Kerne (eingesetzt) | 53 s bzw. 56 s |

Davon ca. 28 s Lesen von FINAL und Aufbau der Dokumente in Spark, ca. 12–15 s Indexaufbau. Mehr als 4 Kerne bringen kaum noch etwas
und treiben MongoDB nahe an sein Speicherlimit von 2,5 GB.

### 7.2 Benchmark: PySpark vs. Java

**Fragestellung:** Ist eine Spark-Pipeline in Java schneller als in Python? Dafür gibt es einen Java-Port beider Spark-Jobs
([`spark/java`](spark/java), Maven; `RawToFinal` und `FinalToMongo`) mit denselben Business Rules und denselben Testfällen
(JUnit, 12 Tests beim Image-Build). Das Jar entsteht in einer eigenen Maven-Stage des `airflow`-Images, Spark selbst kommt aus der
PySpark-Installation (3.5.3), im Jar steckt nur der MongoDB-Treiber. Der DAG `opencellid_java` wird aus derselben Task-Kette erzeugt und
unterscheidet sich nur in den beiden Spark-Befehlen. Er läuft nur manuell, weil beide DAGs Stage-Tabelle, FINAL-Layer und MongoDB-Collection
teilen und nie gleichzeitig laufen dürfen.

**Messaufbau:** je 3 Läufe pro DAG, abwechselnd, alle für dasselbe Diff 2026-11-18 (gemessen am 2026-11-19) auf demselben Bestand
(Full-Dump 2026-11-09 + 3 Diffs, 5.814.905 RAW → 5.548.232 FINAL-Zeilen). Gleiche Ressourcen: `local[2]` für `raw_to_final`,
`local[4]` für `final_to_mongo`, 1 GB Driver-Speicher. Beide Varianten liefern identische Zeilen- und Dokumentanzahlen.

| Task (Sekunden, Mittelwert, Einzelwerte) | PySpark | Java | Differenz |
|---|---|---|---|
| `raw_to_final` | 18,5 (18,4 / 18,5 / 18,5) | 17,4 (16,9 / 17,6 / 17,6) | −1,1 s (−6 %) |
| `final_to_mongo` | 51,1 (50,8 / 50,3 / 52,2) | 43,9 (42,7 / 43,7 / 45,3) | −7,2 s (−14 %) |
| übrige Tasks (Hive, Download, Branch) | ≈ 9,5 | ≈ 9,5 | gleicher Code |
| **gesamter DAG-Lauf** | **88,8** (87,5 / 88,9 / 90,1) | **79,7** (77,2 / 80,2 / 81,8) | **−9,1 s (−10 %)** |

**Auswertung:**

- **`raw_to_final`:** Der Job nutzt nur die DataFrame-API. PySpark erzeugt daraus denselben Ausführungsplan, der in der JVM läuft wie bei Java;
  Python steuert nur. Die gut 1 s Unterschied sind im Wesentlichen der Start des Python-Drivers und der Py4J-Brücke.
- **`final_to_mongo`:** Hier entsteht der Hauptunterschied. In PySpark läuft `foreachPartition` mit eigenem Python-Code: Jede Zeile wird
  aus der JVM in einen Python-Worker serialisiert, dort als `dict` aufgebaut und von PyMongo nach BSON kodiert. In Java bleibt alles in der JVM
  (Schreib-Stage ca. 24 s statt 26 s, der Rest entfällt auf Python-Driver und `count()`). Den größten Teil des Tasks macht in beiden Varianten
  MongoDB selbst aus (Inserts, Indexaufbau).
- **Fazit:** Java ist schneller, aber nur dort deutlich, wo eigener Code Zeile für Zeile läuft. Solange ein Job nur die DataFrame-API
  nutzt, rechnen beide Varianten in der JVM und sind praktisch gleich schnell.
- **Entscheidung:** Der tägliche DAG bleibt bei PySpark. Java spart ca. 9 s (10 %) bei einem Lauf von 1,5 min; dafür ist der Python-Code
  kürzer, braucht keinen Build-Schritt (Maven, Jar im Image) und ist ohne Kompilieren änderbar. Java lohnt sich erst, wenn zeilenweiser
  Code (UDFs, `foreachPartition`) einen großen Teil der Laufzeit ausmacht, etwa bei deutlich größeren Datenmengen.
- **Grenzen:** Nur 3 Läufe je Variante auf einem Rechner; die Streuung (±2 s) liegt aber deutlich unter der gemessenen Differenz.
  Auf einem echten Cluster können die absoluten Werte anders ausfallen.

---

## 8. Tests

| Bereich | Datei | Geprüft |
|---|---|---|
| FINAL-Layer | [`tests/test_raw_to_final.py`](tests/test_raw_to_final.py) | Typisierung, alle Bereinigungsregeln (inkl. Grenzwerte), `range`/`samples` → 0, Deduplizierung inkl. aller Tie-Breaks |
| Download | [`tests/test_download_opencellid.py`](tests/test_download_opencellid.py) | vorhandene Datei wird nicht erneut geladen, `--force` lädt neu, nicht veröffentlichtes Diff lässt den Task fehlschlagen |
| DAG | [`tests/test_dag.py`](tests/test_dag.py) | DAG lädt fehlerfrei, Task-Kette, Branch-Entscheidung von `check_baseline` (erster Lauf, nur Diffs, Normalfall, `full_reload`), `--force` nur bei `full_reload`, Batch-Name = Downloaddatum |
| Abdeckungsregel | [`backend/src/lib/scoring.test.js`](backend/src/lib/scoring.test.js) | alle Faktoren und Schwellwerte der Bewertung |

```bash
docker compose exec airflow python -m pytest /opt/airflow/tests   # 46 Tests (PySpark im Local Mode)
docker compose exec backend npm test                              # 9 Tests
```

---

## 9. Starten und Vorführen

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

Ablauf: In Airflow den DAG `opencellid` auslösen (beim ersten Lauf lädt er automatisch zuerst den Full-Dump, für eine frische Baseline:
„Trigger DAG w/ config“ mit `{"full_reload": true}`), währenddessen Datenquelle und Tasks erklären, danach im Frontend eine Koordinate eingeben.

Kontrollabfragen in Hive (beeline):

```sql
SELECT radio, batch, COUNT(*) FROM telecom.cell_towers_raw GROUP BY radio, batch;
SELECT radio, COUNT(*) FROM telecom.cell_towers_final GROUP BY radio;
```

---

## 10. Projektstruktur (alle abzugebenden Dateien)

```
airflow/dags/opencellid_pipeline.py           gemeinsame Task-Kette der DAGs (build_dag)
airflow/dags/airflow_dag_opencellid.py        DAG (Initial Load automatisch + täglicher Delta Load), PySpark
airflow/dags/airflow_dag_opencellid_java.py   DAG für den Benchmark mit den Java-Spark-Jobs (manuell)
airflow/download_opencellid.py                Download-Skript (OpenCellID-API)
airflow/run_sql.py                            führt HiveQL-Dateien über PyHive aus
airflow/apply_ddl.py                          legt Hive-Tabellen an, MSCK REPAIR
sql/raw_ingest.sql                            HiveQL: Stage -> RAW
spark/jobs/raw_to_final.py                    PySpark: RAW -> FINAL
spark/jobs/final_to_mongo.py                  PySpark: FINAL -> MongoDB
spark/java/                                   Java-Port der Spark-Jobs für den Benchmark (Maven, JUnit)
ddl/                                          DDLs: Hive-Tabellen (stage, raw, final) und MongoDB-Validator
tests/                                        pytest: raw_to_final, Download-Skript, DAG
backend/                                      Express-API
frontend/                                     React-Frontend
docs/                                         Abbildungen (Workflow, Airflow-DAG, Frontend)
docker-compose.yml, */Dockerfile, hive/*.xml, hadoop/hadoop.env   Infrastruktur
```

---

## 11. Offenlegung des KI-Einsatzes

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
