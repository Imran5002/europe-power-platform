"""Runs the real Spark job on small files and checks the Delta tables it writes."""
import gzip
import json

import pytest
from pyspark.sql import functions as F

from power import transform


def put(root, name, rows, minutes=60, unit="EUR / MWh", generated="2025-01-02T00:00:00+00:00",
        dataset="price", country="de", series=None):
    path = root / dataset / country / f"{name}.json.gz"
    path.parent.mkdir(parents=True, exist_ok=True)
    ids = series or sorted({k for _, v in rows for k in v})
    doc = {"schema_version": "2.0", "endpoint": dataset, "interval_minutes": minutes, "unit": unit,
           "generated_at": generated, "series": [s if isinstance(s, dict) else {"id": s} for s in ids],
           "data": [{"timestamp": t, "values": v} for t, v in rows]}
    with gzip.open(path, "wt") as f:
        json.dump(doc, f)


@pytest.fixture
def dirs(tmp_path):
    return tmp_path / "landing", tmp_path / "lake"


def table(spark, lake, name="readings_hourly"):
    # `hour` is formatted inside Spark (UTC); collect() would convert timestamps to the machine's zone
    return (spark.read.format("delta").load(str(lake / name)).withColumn("hour", F.date_format("hour_utc", "HH"))
            .orderBy("series_id", "hour_utc").collect())


def test_quarter_hours_are_averaged_and_gw_becomes_mw(spark, dirs):
    rows = [(f"2025-06-01T12:{m:02d}:00+02:00", {"france": v}) for m, v in [(0, 1), (15, 2), (30, 3), (45, 4)]]
    put(dirs[0], "a", rows, minutes=15, unit="GW", dataset="cbpf")
    transform.run(spark, *dirs)
    [r] = table(spark, dirs[1])
    assert (r.value, r.unit, r.readings, r.hour) == (2500, "MW", 4, "10")


def test_autumn_clock_change_keeps_both_hours(spark, dirs):
    put(dirs[0], "a", [("2025-10-26T02:00:00+02:00", {"p": 10.0}), ("2025-10-26T02:00:00+01:00", {"p": 20.0})])
    transform.run(spark, *dirs)
    assert [(r.hour, r.value) for r in table(spark, dirs[1])] == [("00", 10), ("01", 20)]


def test_series_unit_overrides_response_unit(spark, dirs):
    put(dirs[0], "a", [("2025-06-01T00:00:00+00:00", {"load": 5.0, "share": 40.0})], unit="MW",
        dataset="public_power", series=[{"id": "load"}, {"id": "share", "unit": "%"}])
    transform.run(spark, *dirs)
    assert {r.series_id: r.unit for r in table(spark, dirs[1])} == {"load": "MW", "share": "%"}


def test_newer_response_wins_and_older_never_overwrites(spark, dirs):
    t = "2025-06-01T00:00:00+00:00"
    put(dirs[0], "a", [(t, {"p": 1.0})], generated="2025-06-02T00:00:00+00:00")
    transform.run(spark, *dirs)
    put(dirs[0], "b", [(t, {"p": 2.0})], generated="2025-06-03T00:00:00+00:00")
    transform.run(spark, *dirs)
    put(dirs[0], "c", [(t, {"p": 9.0})], generated="2025-06-01T00:00:00+00:00")
    transform.run(spark, *dirs)
    assert [r.value for r in table(spark, dirs[1])] == [2.0]


def test_rerun_is_a_no_op_and_same_values_are_not_rewritten(spark, dirs):
    row = [("2025-06-01T00:00:00+00:00", {"p": 1.0})]
    put(dirs[0], "a", row)
    transform.run(spark, *dirs)
    before = table(spark, dirs[1])
    assert transform.run(spark, *dirs)["files"] == 0
    put(dirs[0], "b", row, generated="2025-06-05T00:00:00+00:00")
    assert transform.run(spark, *dirs)["files"] == 1
    assert table(spark, dirs[1]) == before      # loaded_at unchanged, so nothing is republished


def test_load_time_is_utc_whatever_the_machine_zone(spark, dirs):
    put(dirs[0], "a", [("2025-06-01T00:00:00+00:00", {"p": 1.0})])
    transform.run(spark, *dirs)
    age = (spark.read.format("delta").load(str(dirs[1] / "readings_hourly"))
           .select(F.unix_timestamp(F.current_timestamp()) - F.unix_timestamp("loaded_at")).first()[0])
    assert 0 <= age < 600


def test_bad_hours_go_to_rejected_with_a_reason(spark, dirs):
    put(dirs[0], "a", [("2025-06-01T00:00:00+00:00", {"p": 99999.0}), ("2025-06-01T01:00:00+00:00", {"p": None}),
                       ("2025-06-01T02:00:00+00:00", {"p": 50.0})])
    put(dirs[0], "b", [("2025-06-01T03:00:00+00:00", {"p": 5.0})], minutes=15)
    transform.run(spark, *dirs)
    assert [r.value for r in table(spark, dirs[1])] == [50]
    assert [r.reason for r in table(spark, dirs[1], "rejected")] == [
        "price_out_of_range", "no_value", "incomplete_hour"]


def test_file_that_switches_from_hours_to_quarters(spark, dirs):
    """The API sends no interval for mixed files. A missing quarter must still be noticed."""
    rows = [("2025-09-30T20:00:00+00:00", {"p": 1.0}), ("2025-09-30T21:00:00+00:00", {"p": 2.0})]
    rows += [(f"2025-09-30T22:{m:02d}:00+00:00", {"p": 4.0}) for m in (0, 15, 30, 45)]
    rows += [(f"2025-09-30T23:{m:02d}:00+00:00", {"p": 8.0}) for m in (0, 15, 45)]
    put(dirs[0], "a", rows, minutes=None)
    transform.run(spark, *dirs)
    assert [(r.hour, r.value, r.readings) for r in table(spark, dirs[1])] == [("20", 1, 1), ("21", 2, 1), ("22", 4, 4)]
    assert [(r.hour, r.reason) for r in table(spark, dirs[1], "rejected")] == [("23", "incomplete_hour")]
