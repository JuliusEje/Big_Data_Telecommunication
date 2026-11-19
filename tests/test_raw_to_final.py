"""Business rules of spark/jobs/raw_to_final.py: typing, cleaning and de-duplication."""
import pytest

pyspark = pytest.importorskip("pyspark")
from pyspark.sql import SparkSession  # noqa: E402
from pyspark.sql.types import StringType, StructField, StructType  # noqa: E402

from raw_to_final import RAW_COLS, build_final  # noqa: E402

SCHEMA = StructType([StructField(c, StringType()) for c in RAW_COLS + ["radio", "batch"]])


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder.master("local[1]").appName("test_raw_to_final")
         .config("spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false").getOrCreate())
    yield s
    s.stop()


def row(radio="GSM", batch="full-2026-11-09", mcc="262", net="2", area="801", cell="1795", unit="0",
        lon="13.27", lat="52.52", range_="1000", samples="9", changeable="1", created="1282569574",
        updated="1300155341", averagesignal="0"):
    return (mcc, net, area, cell, unit, lon, lat, range_, samples, changeable, created, updated,
            averagesignal, radio, batch)


def final(spark, *rows):
    return [r.asDict() for r in build_final(spark.createDataFrame(list(rows), SCHEMA)).collect()]


def test_valid_row_is_typed_and_reduced(spark):
    [r] = final(spark, row(cell="4294967296"))  # LTE-sized cell id > 2^31
    assert r == {"radio": "GSM", "mcc": 262, "net": 2, "area": 801, "cell": 4294967296, "unit": 0,
                 "lon": 13.27, "lat": 52.52, "range": 1000, "samples": 9,
                 "created": 1282569574, "updated": 1300155341}  # changeable, averagesignal, batch dropped


@pytest.mark.parametrize("bad", [
    {"radio": "WIFI"}, {"mcc": "1000"}, {"mcc": "-1"}, {"net": ""}, {"area": None}, {"cell": "abc"},
    {"lat": "90.5"}, {"lon": "-180.1"}, {"lon": "0", "lat": "0"}, {"lat": "n/a"},
])
def test_invalid_rows_are_dropped(spark, bad):
    assert final(spark, row(**bad)) == []


@pytest.mark.parametrize("value", ["-5", "", None, "x"])
def test_negative_missing_or_non_numeric_range_and_samples_become_zero(spark, value):
    [r] = final(spark, row(range_=value, samples=value))
    assert (r["range"], r["samples"]) == (0, 0)


def test_boundary_values_are_kept(spark):
    assert len(final(spark, row(mcc="0", lat="-90", lon="180"), row(mcc="999", cell="2", lat="90", lon="-180"))) == 2


def test_newest_updated_wins_regardless_of_batch(spark):
    [r] = final(spark,
                row(batch="diff-2026-11-18", updated="1000", range_="1"),
                row(batch="full-2026-11-09", updated="2000", range_="2"))
    assert r["range"] == 2


def test_missing_updated_loses(spark):
    [r] = final(spark, row(batch="diff-2026-11-18", updated="", range_="1"), row(updated="5", range_="2"))
    assert r["range"] == 2


def test_equal_updated_newer_delivery_date_wins(spark):
    # as text "full-..." > "diff-...", so this checks the date (not the name) decides
    [r] = final(spark, row(batch="full-2026-11-09", range_="1"), row(batch="diff-2026-11-18", range_="2"))
    assert r["range"] == 2
    [r] = final(spark, row(batch="diff-2026-11-08", range_="1"), row(batch="full-2026-11-09", range_="2"))
    assert r["range"] == 2


def test_equal_updated_same_date_diff_beats_full_dump(spark):
    [r] = final(spark, row(batch="full-2026-11-09", range_="1"), row(batch="diff-2026-11-09", range_="2"))
    assert r["range"] == 2


def test_key_includes_radio(spark):
    rows = final(spark, row(radio="GSM"), row(radio="UMTS"), row(radio="GSM", cell="1796"))
    assert sorted((r["radio"], r["cell"]) for r in rows) == [("GSM", 1795), ("GSM", 1796), ("UMTS", 1795)]
