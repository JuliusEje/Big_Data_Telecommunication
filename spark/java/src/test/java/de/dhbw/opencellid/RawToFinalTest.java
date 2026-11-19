package de.dhbw.opencellid;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;

import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.NullSource;
import org.junit.jupiter.params.provider.ValueSource;

/** Business rules of RawToFinal.buildFinal - same cases as tests/test_raw_to_final.py. */
class RawToFinalTest {

    private static SparkSession spark;
    private static final StructType SCHEMA = RawToFinal.rawSchema()
            .add("radio", DataTypes.StringType).add("batch", DataTypes.StringType);

    @BeforeAll
    static void start() {
        spark = SparkSession.builder().master("local[1]").appName("RawToFinalTest")
                .config("spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false")
                .config("spark.driver.host", "localhost").getOrCreate();
    }

    @AfterAll
    static void stop() {
        spark.stop();
    }

    /** A valid GSM row; override fields by name, e.g. row("range", "-5"). */
    private static Row row(String... overrides) {
        Map<String, String> v = new HashMap<>(Map.ofEntries(
                Map.entry("mcc", "262"), Map.entry("net", "2"), Map.entry("area", "801"), Map.entry("cell", "1795"),
                Map.entry("unit", "0"), Map.entry("lon", "13.27"), Map.entry("lat", "52.52"),
                Map.entry("range", "1000"), Map.entry("samples", "9"), Map.entry("changeable", "1"),
                Map.entry("created", "1282569574"), Map.entry("updated", "1300155341"),
                Map.entry("averagesignal", "0"), Map.entry("radio", "GSM"), Map.entry("batch", "full-2026-11-09")));
        for (int i = 0; i < overrides.length; i += 2) {
            v.put(overrides[i], overrides[i + 1]);
        }
        return RowFactory.create(Arrays.stream(SCHEMA.fieldNames()).map(v::get).toArray());
    }

    private static List<Row> fin(Row... rows) {
        return RawToFinal.buildFinal(spark.createDataFrame(Arrays.asList(rows), SCHEMA)).collectAsList();
    }

    private static Row only(Row... rows) {
        List<Row> out = fin(rows);
        assertEquals(1, out.size());
        return out.get(0);
    }

    @Test
    void validRowIsTypedAndReduced() {
        Row r = only(row("cell", "4294967296"));
        assertEquals(List.of("radio", "mcc", "net", "area", "cell", "unit", "lon", "lat", "range", "samples",
                "created", "updated"), Arrays.asList(r.schema().fieldNames()));
        assertEquals("GSM", r.getAs("radio"));
        assertEquals(262, (int) r.getAs("mcc"));
        assertEquals(4294967296L, (long) r.getAs("cell"));
        assertEquals(13.27, (double) r.getAs("lon"));
        assertEquals(1000, (int) r.getAs("range"));
        assertEquals(1300155341L, (long) r.getAs("updated"));
    }

    @Test
    void invalidRowsAreDropped() {
        String[][] bad = {{"radio", "WIFI"}, {"mcc", "1000"}, {"mcc", "-1"}, {"net", ""}, {"area", null},
                {"cell", "abc"}, {"lat", "90.5"}, {"lon", "-180.1"}, {"lon", "0", "lat", "0"}, {"lat", "n/a"}};
        for (String[] b : bad) {
            assertTrue(fin(row(b)).isEmpty(), () -> "not dropped: " + Arrays.toString(b));
        }
    }

    @ParameterizedTest
    @NullSource
    @ValueSource(strings = {"-5", "", "x"})
    void negativeMissingOrNonNumericRangeAndSamplesBecomeZero(String value) {
        Row r = only(row("range", value, "samples", value));
        assertEquals(0, (int) r.getAs("range"));
        assertEquals(0, (int) r.getAs("samples"));
    }

    @Test
    void boundaryValuesAreKept() {
        assertEquals(2, fin(row("mcc", "0", "lat", "-90", "lon", "180"),
                row("mcc", "999", "cell", "2", "lat", "90", "lon", "-180")).size());
    }

    @Test
    void newestUpdatedWinsRegardlessOfBatch() {
        assertEquals(2, (int) only(row("batch", "diff-2026-11-18", "updated", "1000", "range", "1"),
                row("batch", "full-2026-11-09", "updated", "2000", "range", "2")).getAs("range"));
    }

    @Test
    void missingUpdatedLoses() {
        assertEquals(2, (int) only(row("batch", "diff-2026-11-18", "updated", "", "range", "1"),
                row("updated", "5", "range", "2")).getAs("range"));
    }

    @Test
    void equalUpdatedNewerDeliveryDateWins() {
        assertEquals(2, (int) only(row("batch", "full-2026-11-09", "range", "1"),
                row("batch", "diff-2026-11-18", "range", "2")).getAs("range"));
        assertEquals(2, (int) only(row("batch", "diff-2026-11-08", "range", "1"),
                row("batch", "full-2026-11-09", "range", "2")).getAs("range"));
    }

    @Test
    void equalUpdatedSameDateDiffBeatsFullDump() {
        assertEquals(2, (int) only(row("batch", "full-2026-11-09", "range", "1"),
                row("batch", "diff-2026-11-09", "range", "2")).getAs("range"));
    }

    @Test
    void keyIncludesRadio() {
        List<String> keys = fin(row("radio", "GSM"), row("radio", "UMTS"), row("radio", "GSM", "cell", "1796"))
                .stream().map(r -> r.getAs("radio") + "-" + r.getAs("cell")).sorted()
                .collect(Collectors.toCollection(ArrayList::new));
        assertEquals(List.of("GSM-1795", "GSM-1796", "UMTS-1795"), keys);
    }
}
