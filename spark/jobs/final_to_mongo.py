"""Step 3 - ENHANCE + EXPORT: FINAL layer (HDFS Parquet) -> MongoDB (end-user database).

Enhancements for later querying
  * GeoJSON `location` point (2dsphere index) for the coverage query,
  * real date fields `createdAt` / `updatedAt` (UTC) next to the epoch numbers,
  * deterministic `_id` = radio-mcc-net-area-cell, written with upserts -> idempotent.
Mark-and-sweep: every document written in this run gets `etlRun` = run id; afterwards all documents
with another `etlRun` (cells that are no longer in FINAL, e.g. dropped by a new cleaning rule) are
deleted. So MongoDB always mirrors FINAL exactly - the end-user DB is self-correcting like FINAL.
The sweep only runs if the number of documents written equals the FINAL row count.
The collection has a strict $jsonSchema validator (ddl/mongo/cell_towers.schema.json); a document that
violates it makes the job fail instead of storing bad data.
"""
import datetime as dt
import functools
import json
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = os.environ.get("OPENCELLID_HDFS_BASE", "hdfs://namenode:8020/user/hadoop/opencellid")
FINAL = f"{BASE}/final"
MONGO_URI = os.environ["MONGO_URI"]
MONGO_DB = os.environ.get("MONGO_DB", "telecom")
COLLECTION = os.environ.get("MONGO_COLLECTION", "cell_towers")
BATCH = 1000
SCHEMA_FILE = os.environ.get("MONGO_SCHEMA_FILE", "/opt/airflow/ddl/mongo/cell_towers.schema.json")


def ensure_collection():
    """Create the collection with schema validation, or update the validator if it already exists.
    The schema lives in ddl/mongo/cell_towers.schema.json (strict: invalid documents are rejected)."""
    from pymongo import MongoClient

    validator = json.load(open(SCHEMA_FILE))
    client = MongoClient(MONGO_URI)
    db = client[MONGO_DB]
    options = dict(validator=validator, validationLevel="strict", validationAction="error")
    if COLLECTION in db.list_collection_names():
        db.command("collMod", COLLECTION, **options)
    else:
        db.create_collection(COLLECTION, **options)
    client.close()


def write_partition(run_id, rows):
    from pymongo import MongoClient, ReplaceOne  # imported on the worker

    client = MongoClient(MONGO_URI)
    coll = client[MONGO_DB][COLLECTION]
    ops = []
    for r in rows:
        key = f"{r.radio}-{r.mcc}-{r.net}-{r.area}-{r.cell}"
        ops.append(ReplaceOne({"_id": key}, {
            "_id": key,
            "radio": r.radio, "mcc": r.mcc, "net": r.net, "area": r.area, "cell": r.cell,
            "unit": r.unit, "lon": r.lon, "lat": r.lat, "range": r.range, "samples": r.samples,
            "created": r.created, "updated": r.updated,
            "createdAt": r.createdAt, "updatedAt": r.updatedAt,
            "location": {"type": "Point", "coordinates": [r.lon, r.lat]},
            "etlRun": run_id,
        }, upsert=True))
        if len(ops) >= BATCH:
            coll.bulk_write(ops, ordered=False)
            ops = []
    if ops:
        coll.bulk_write(ops, ordered=False)
    client.close()


def main():
    spark = (SparkSession.builder.appName("final_to_mongo")
             .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    ensure_collection()
    df = (spark.read.parquet(FINAL)
          .withColumn("createdAt", F.to_timestamp(F.from_unixtime("created")))
          .withColumn("updatedAt", F.to_timestamp(F.from_unixtime("updated"))))
    run_id = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    final_rows = df.count()
    df.foreachPartition(functools.partial(write_partition, run_id))  # raises -> task fails, no sweep

    from pymongo import GEOSPHERE, MongoClient
    client = MongoClient(MONGO_URI)
    coll = client[MONGO_DB][COLLECTION]

    # Sweep: only if every FINAL row really arrived, otherwise (e.g. empty FINAL) we would wipe the DB.
    written = coll.count_documents({"etlRun": run_id})
    if final_rows == 0 or written != final_rows:
        raise SystemExit(f"sweep skipped: FINAL has {final_rows} rows but {written} documents carry "
                         f"etlRun={run_id}; MongoDB left unchanged apart from the upserts")
    deleted = coll.delete_many({"etlRun": {"$ne": run_id}}).deleted_count

    # Indexes (create_index is idempotent).
    coll.create_index([("location", GEOSPHERE)])
    coll.create_index([("mcc", 1), ("net", 1)])
    print(f"final_to_mongo finished: run={run_id} upserted={written} deleted_stale={deleted} "
          f"total={coll.estimated_document_count()} documents in {MONGO_DB}.{COLLECTION}")
    client.close()
    spark.stop()


if __name__ == "__main__":
    main()
