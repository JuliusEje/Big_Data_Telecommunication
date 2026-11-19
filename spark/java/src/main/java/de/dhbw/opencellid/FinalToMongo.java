package de.dhbw.opencellid;

import static org.apache.spark.sql.functions.col;
import static org.apache.spark.sql.functions.from_unixtime;
import static org.apache.spark.sql.functions.to_timestamp;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Date;
import java.util.Iterator;
import java.util.List;

import org.apache.spark.api.java.function.ForeachPartitionFunction;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.SparkSession;
import org.bson.Document;

import com.mongodb.MongoNamespace;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import com.mongodb.client.model.CreateCollectionOptions;
import com.mongodb.client.model.Indexes;
import com.mongodb.client.model.InsertManyOptions;
import com.mongodb.client.model.RenameCollectionOptions;
import com.mongodb.client.model.ValidationAction;
import com.mongodb.client.model.ValidationLevel;
import com.mongodb.client.model.ValidationOptions;

/**
 * Step 3 - ENHANCE + EXPORT: FINAL layer (HDFS Parquet) -> MongoDB via collection swap.
 * Java port of spark/jobs/final_to_mongo.py with identical logic (see that file / README 4.2):
 * load into an empty validated staging collection, check the count, build indexes, atomically rename.
 */
public final class FinalToMongo {

    private static final String BASE = System.getenv().getOrDefault(
            "OPENCELLID_HDFS_BASE", "hdfs://namenode:8020/user/hadoop/opencellid");
    private static final String FINAL = BASE + "/final";
    private static final String MONGO_URI = System.getenv("MONGO_URI");
    private static final String MONGO_DB = System.getenv().getOrDefault("MONGO_DB", "telecom");
    private static final String COLLECTION = System.getenv().getOrDefault("MONGO_COLLECTION", "cell_towers");
    private static final String STAGING = COLLECTION + "_staging";
    private static final int BATCH = 5000;
    private static final String SCHEMA_FILE = System.getenv().getOrDefault(
            "MONGO_SCHEMA_FILE", "/opt/airflow/ddl/mongo/cell_towers.schema.json");

    private FinalToMongo() {
    }

    /** Fresh, empty staging collection with the strict schema validator (leftovers of a failed run are dropped). */
    private static void createStaging(MongoDatabase db) throws IOException {
        db.getCollection(STAGING).drop();
        Document validator = Document.parse(Files.readString(Path.of(SCHEMA_FILE)));
        db.createCollection(STAGING, new CreateCollectionOptions().validationOptions(new ValidationOptions()
                .validator(validator).validationLevel(ValidationLevel.STRICT).validationAction(ValidationAction.ERROR)));
    }

    /** Spark timestamp -> BSON date (the driver has no codec for java.sql.Timestamp). */
    private static Date toDate(Timestamp ts) {
        return ts == null ? null : new Date(ts.getTime());
    }

    private static Document toDocument(Row r) {
        String radio = r.getAs("radio");
        Object mcc = r.getAs("mcc");
        Object net = r.getAs("net");
        Object area = r.getAs("area");
        Object cell = r.getAs("cell");
        Double lon = r.getAs("lon");
        Double lat = r.getAs("lat");
        return new Document("_id", radio + "-" + mcc + "-" + net + "-" + area + "-" + cell)
                .append("radio", radio).append("mcc", mcc).append("net", net).append("area", area).append("cell", cell)
                .append("unit", r.getAs("unit")).append("lon", lon).append("lat", lat)
                .append("range", r.getAs("range")).append("samples", r.getAs("samples"))
                .append("created", r.getAs("created")).append("updated", r.getAs("updated"))
                .append("createdAt", toDate(r.getAs("createdAt"))).append("updatedAt", toDate(r.getAs("updatedAt")))
                .append("location", new Document("type", "Point").append("coordinates", List.of(lon, lat)));
    }

    /** Runs on the executor: one MongoDB connection per partition, unordered bulk inserts. */
    private static final ForeachPartitionFunction<Row> WRITE_PARTITION = (Iterator<Row> rows) -> {
        try (MongoClient client = MongoClients.create(MONGO_URI)) {
            MongoCollection<Document> coll = client.getDatabase(MONGO_DB).getCollection(STAGING);
            InsertManyOptions unordered = new InsertManyOptions().ordered(false);
            List<Document> docs = new ArrayList<>(BATCH);
            while (rows.hasNext()) {
                docs.add(toDocument(rows.next()));
                if (docs.size() >= BATCH) {
                    coll.insertMany(docs, unordered);
                    docs = new ArrayList<>(BATCH);
                }
            }
            if (!docs.isEmpty()) {
                coll.insertMany(docs, unordered);
            }
        }
    };

    public static void main(String[] args) throws IOException {
        if (MONGO_URI == null) {
            throw new IllegalStateException("MONGO_URI is not set");
        }
        SparkSession spark = SparkSession.builder().appName("final_to_mongo_java")
                .config("spark.sql.session.timeZone", "UTC").getOrCreate();

        try (MongoClient client = MongoClients.create(MONGO_URI)) {
            MongoDatabase db = client.getDatabase(MONGO_DB);

            Dataset<Row> df = spark.read().parquet(FINAL)
                    .withColumn("createdAt", to_timestamp(from_unixtime(col("created"))))
                    .withColumn("updatedAt", to_timestamp(from_unixtime(col("updated"))));
            long finalRows = df.count();
            if (finalRows == 0) {
                throw new IllegalStateException("FINAL is empty - live collection left unchanged");
            }

            // 1. load: one partition per core -> one parallel MongoDB connection per core
            createStaging(db);
            df.repartition(spark.sparkContext().defaultParallelism()).foreachPartition(WRITE_PARTITION);

            // 2. check before going live
            MongoCollection<Document> staging = db.getCollection(STAGING);
            long loaded = staging.countDocuments();
            if (loaded != finalRows) {
                throw new IllegalStateException("staging has " + loaded + " documents but FINAL has " + finalRows
                        + " rows - live collection left unchanged");
            }

            // 3. indexes, built once on the complete data
            staging.createIndex(Indexes.geo2dsphere("location"));
            staging.createIndex(Indexes.ascending("mcc", "net"));

            // 4. atomic switch; the old collection is dropped in the same step
            staging.renameCollection(new MongoNamespace(MONGO_DB, COLLECTION), new RenameCollectionOptions().dropTarget(true));

            System.out.printf("final_to_mongo (java) finished: %d documents in %s.%s (swapped in from %s)%n",
                    db.getCollection(COLLECTION).estimatedDocumentCount(), MONGO_DB, COLLECTION, STAGING);
        }
        spark.stop();
    }
}
