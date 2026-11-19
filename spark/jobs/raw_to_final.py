"""Step 2 - FINAL layer: merge full dump + diffs from RAW, clean, de-duplicate, reduce, optimize.

Business rules
  * key of a cell = (radio, mcc, net, area, cell); the NEWEST row wins: highest `updated`, then the
    newer delivery date, then diff before full dump on the same date. So a newer diff overrides the
    full dump and a later diff overrides an earlier one.
  * rows without a valid key or with unusable coordinates are dropped: radio not in GSM/UMTS/LTE/NR/CDMA,
    mcc outside 0..999, missing net/area/cell, lat outside -90..90, lon outside -180..180, or exactly 0/0.
  * columns `changeable` and `averagesignal` are dropped (not needed for coverage).
  * types are cast (INT/BIGINT/DOUBLE); missing, non-numeric or negative range/samples become 0.
  * these rules match the MongoDB validator, which stays strict as the last line of defence.
  * stored as Parquet, partitioned by radio, sorted by key inside the files.
"""
import os

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

BASE = os.environ.get("OPENCELLID_HDFS_BASE", "hdfs://namenode:8020/user/hadoop/opencellid")
RAW, FINAL = f"{BASE}/raw", f"{BASE}/final"
RAW_COLS = ["mcc", "net", "area", "cell", "unit", "lon", "lat", "range", "samples",
            "changeable", "created", "updated", "averagesignal"]
# Same value rules as the MongoDB validator (ddl/mongo/cell_towers.schema.json): FINAL only holds data
# the end-user DB accepts, so the strict validator never fails on a "normal" bad row.
RADIOS = ["GSM", "UMTS", "LTE", "NR", "CDMA"]


def non_negative(col):
    v = F.col(col).cast("int")
    return F.when(v >= 0, v).otherwise(F.lit(0)).alias(col)  # NULL (missing/non-numeric) -> 0 as well


def build_final(raw):
    """RAW rows (all STRING, plus radio + batch) -> FINAL rows: typed, cleaned, one row per cell."""
    typed = raw.select(
        "radio", "batch",
        F.col("mcc").cast("int").alias("mcc"),
        F.col("net").cast("int").alias("net"),
        F.col("area").cast("int").alias("area"),
        F.col("cell").cast("long").alias("cell"),
        F.col("unit").cast("int").alias("unit"),
        F.col("lon").cast("double").alias("lon"),
        F.col("lat").cast("double").alias("lat"),
        # missing, non-numeric or negative -> 0 ("unknown"); a negative radius/count is physically impossible
        non_negative("range"),
        non_negative("samples"),
        F.col("created").cast("long").alias("created"),
        F.col("updated").cast("long").alias("updated"),
    )
    valid = typed.filter(
        F.col("radio").isin(RADIOS) & F.col("mcc").between(0, 999) & F.col("net").isNotNull() & F.col("area").isNotNull()
        & F.col("cell").isNotNull() & F.col("lon").between(-180, 180) & F.col("lat").between(-90, 90)
        & ~((F.col("lon") == 0) & (F.col("lat") == 0))
    )

    # Tie-break on equal `updated`: newer delivery date wins (batch = full-YYYY-MM-DD / diff-YYYY-MM-DD);
    # on the same date the diff wins, because diff-D holds the changes of day D while the full dump
    # downloaded on day D is an earlier snapshot. (Comparing the batch names as text would let
    # "full-..." beat every "diff-..." regardless of the date.)
    batch_date = F.regexp_extract("batch", r"(\d{4}-\d{2}-\d{2})$", 1)
    is_diff = F.col("batch").startswith("diff-").cast("int")
    w = Window.partitionBy("radio", "mcc", "net", "area", "cell").orderBy(
        F.col("updated").desc_nulls_last(), batch_date.desc(), is_diff.desc())
    return valid.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn", "batch")


def main():
    spark = (SparkSession.builder.appName("raw_to_final")
             .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false").getOrCreate())

    schema = StructType([StructField(c, StringType()) for c in RAW_COLS])
    raw = spark.read.schema(schema).option("basePath", RAW).csv(RAW)  # radio + batch come from folder names
    raw_rows = raw.count()

    final = build_final(raw)
    (final.repartition("radio").sortWithinPartitions("mcc", "net", "area", "cell")
          .write.mode("overwrite").partitionBy("radio").parquet(FINAL))

    final_rows = spark.read.parquet(FINAL).count()
    print(f"raw_to_final finished: raw_rows={raw_rows} final_rows={final_rows} "
          f"removed={raw_rows - final_rows} (duplicates + invalid)")
    spark.stop()


if __name__ == "__main__":
    main()
