package de.dhbw.opencellid;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.lit;
import static org.apache.spark.sql.functions.not;
import static org.apache.spark.sql.functions.regexp_extract;
import static org.apache.spark.sql.functions.row_number;
import static org.apache.spark.sql.functions.when;

import java.util.Arrays;

import org.apache.spark.sql.Column;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SaveMode;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.expressions.Window;
import org.apache.spark.sql.expressions.WindowSpec;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;

/**
 * Step 2 - FINAL layer: merge full dump + diffs from RAW, clean, de-duplicate, reduce, optimize.
 * Java port of spark/jobs/raw_to_final.py with identical business rules (see that file / README 4.2).
 */
public final class RawToFinal {

    private static final String BASE = System.getenv().getOrDefault(
            "OPENCELLID_HDFS_BASE", "hdfs://namenode:8020/user/hadoop/opencellid");
    private static final String RAW = BASE + "/raw";
    private static final String FINAL = BASE + "/final";
    static final String[] RAW_COLS = {"mcc", "net", "area", "cell", "unit", "lon", "lat", "range",
            "samples", "changeable", "created", "updated", "averagesignal"};
    // Same value rules as the MongoDB validator (ddl/mongo/cell_towers.schema.json)
    private static final Object[] RADIOS = {"GSM", "UMTS", "LTE", "NR", "CDMA"};

    private RawToFinal() {
    }

    /** missing, non-numeric or negative -> 0 ("unknown"). */
    private static Column nonNegative(String name) {
        Column v = col(name).cast("int");
        return when(v.geq(0), v).otherwise(lit(0)).alias(name);
    }

    /** RAW rows (all STRING, plus radio + batch) -> FINAL rows: typed, cleaned, one row per cell. */
    static Dataset<Row> buildFinal(Dataset<Row> raw) {
        Dataset<Row> typed = raw.select(
                col("radio"), col("batch"),
                col("mcc").cast("int").alias("mcc"),
                col("net").cast("int").alias("net"),
                col("area").cast("int").alias("area"),
                col("cell").cast("long").alias("cell"),
                col("unit").cast("int").alias("unit"),
                col("lon").cast("double").alias("lon"),
                col("lat").cast("double").alias("lat"),
                nonNegative("range"),
                nonNegative("samples"),
                col("created").cast("long").alias("created"),
                col("updated").cast("long").alias("updated"));

        Dataset<Row> valid = typed.filter(
                col("radio").isin(RADIOS).and(col("mcc").between(0, 999)).and(col("net").isNotNull())
                        .and(col("area").isNotNull()).and(col("cell").isNotNull())
                        .and(col("lon").between(-180, 180)).and(col("lat").between(-90, 90))
                        .and(not(col("lon").equalTo(0).and(col("lat").equalTo(0)))));

        // Tie-break on equal `updated`: newer delivery date wins; on the same date the diff wins.
        Column batchDate = regexp_extract(col("batch"), "(\\d{4}-\\d{2}-\\d{2})$", 1);
        Column isDiff = col("batch").startsWith("diff-").cast("int");
        WindowSpec w = Window.partitionBy("radio", "mcc", "net", "area", "cell")
                .orderBy(col("updated").desc_nulls_last(), batchDate.desc(), isDiff.desc());
        return valid.withColumn("_rn", row_number().over(w)).filter("_rn = 1").drop("_rn", "batch");
    }

    static StructType rawSchema() {
        return new StructType(Arrays.stream(RAW_COLS)
                .map(c -> DataTypes.createStructField(c, DataTypes.StringType, true))
                .toArray(StructField[]::new));
    }

    public static void main(String[] args) {
        SparkSession spark = SparkSession.builder().appName("raw_to_final_java")
                .config("spark.sql.sources.partitionColumnTypeInference.enabled", "false").getOrCreate();

        // radio + batch come from folder names
        Dataset<Row> raw = spark.read().schema(rawSchema()).option("basePath", RAW).csv(RAW);
        long rawRows = raw.count();

        Dataset<Row> fin = buildFinal(raw);
        fin.repartition(col("radio")).sortWithinPartitions("mcc", "net", "area", "cell")
                .write().mode(SaveMode.Overwrite).partitionBy("radio").parquet(FINAL);

        long finalRows = spark.read().parquet(FINAL).count();
        System.out.printf("raw_to_final (java) finished: raw_rows=%d final_rows=%d removed=%d (duplicates + invalid)%n",
                rawRows, finalRows, rawRows - finalRows);
        spark.stop();
    }
}
