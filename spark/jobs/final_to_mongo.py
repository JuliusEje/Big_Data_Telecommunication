"""Step 3 - ENHANCE + EXPORT: FINAL layer (HDFS Parquet) -> MongoDB (end-user database).

Enhancements for later querying
  * GeoJSON `location` point (2dsphere index) for the coverage query,
  * real date fields `createdAt` / `updatedAt` (UTC) next to the epoch numbers,
  * deterministic `_id` = radio-mcc-net-area-cell.

Load strategy: collection swap ("batch view swap")
  1. load every FINAL row into an empty staging collection (plain bulk inserts, no indexes yet),
  2. check that the staging collection holds exactly as many documents as FINAL has rows,
  3. build the indexes once on the complete data,
  4. atomically rename staging -> cell_towers (the old collection is dropped in the same step).
The backend sees either the complete old or the complete new data, never a mix. Cells that are no
longer in FINAL disappear automatically, so MongoDB always mirrors FINAL exactly. If anything fails
before step 4, the live collection is untouched.

The staging collection gets the strict $jsonSchema validator (ddl/mongo/cell_towers.schema.json); a
document that violates it makes the job fail instead of storing bad data. The validator is kept on rename.
"""
import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = os.environ.get("OPENCELLID_HDFS_BASE", "hdfs://namenode:8020/user/hadoop/opencellid")
FINAL = f"{BASE}/final"
MONGO_URI = os.environ["MONGO_URI"]
MONGO_DB = os.environ.get("MONGO_DB", "telecom")
COLLECTION = os.environ.get("MONGO_COLLECTION", "cell_towers")
STAGING = f"{COLLECTION}_staging"
BATCH = 5000
SCHEMA_FILE = os.environ.get("MONGO_SCHEMA_FILE", "/opt/airflow/ddl/mongo/cell_towers.schema.json")


def create_staging(db):
    """Fresh, empty staging collection with the strict schema validator (leftovers of a failed run are dropped)."""
    db.drop_collection(STAGING)
    db.create_collection(STAGING, validator=json.load(open(SCHEMA_FILE)),
                         validationLevel="strict", validationAction="error")


def write_partition(rows):
    from pymongo import MongoClient  # imported on the worker

    client = MongoClient(MONGO_URI)
    coll = client[MONGO_DB][STAGING]
    docs = []
    for r in rows:
        docs.append({
            "_id": f"{r.radio}-{r.mcc}-{r.net}-{r.area}-{r.cell}",
            "radio": r.radio, "mcc": r.mcc, "net": r.net, "area": r.area, "cell": r.cell,
            "unit": r.unit, "lon": r.lon, "lat": r.lat, "range": r.range, "samples": r.samples,
            "created": r.created, "updated": r.updated,
            "createdAt": r.createdAt, "updatedAt": r.updatedAt,
            "location": {"type": "Point", "coordinates": [r.lon, r.lat]},
        })
        if len(docs) >= BATCH:
            coll.insert_many(docs, ordered=False)
            docs = []
    if docs:
        coll.insert_many(docs, ordered=False)
    client.close()


def main():
    from pymongo import GEOSPHERE, MongoClient

    spark = (SparkSession.builder.appName("final_to_mongo")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]

    df = (spark.read.parquet(FINAL)
          .withColumn("createdAt", F.to_timestamp(F.from_unixtime("created")))
          .withColumn("updatedAt", F.to_timestamp(F.from_unixtime("updated"))))
    final_rows = df.count()
    if final_rows == 0:
        raise SystemExit("FINAL is empty - live collection left unchanged")

    # 1. load: one partition per core -> one parallel MongoDB connection per core
    create_staging(db)
    df.repartition(spark.sparkContext.defaultParallelism).foreachPartition(write_partition)

    # 2. check before going live
    loaded = db[STAGING].count_documents({})
    if loaded != final_rows:
        raise SystemExit(f"staging has {loaded} documents but FINAL has {final_rows} rows - "
                         f"live collection left unchanged")

    # 3. indexes, built once on the complete data (much faster than maintaining them per insert)
    db[STAGING].create_index([("location", GEOSPHERE)])
    db[STAGING].create_index([("mcc", 1), ("net", 1)])

    # 4. atomic switch; the old collection is dropped in the same step
    db[STAGING].rename(COLLECTION, dropTarget=True)

    print(f"final_to_mongo finished: {db[COLLECTION].estimated_document_count()} documents "
          f"in {MONGO_DB}.{COLLECTION} (swapped in from {STAGING})")
    client.close()
    spark.stop()


if __name__ == "__main__":
    main()
