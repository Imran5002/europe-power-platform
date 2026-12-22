"""Spark job: landing JSON -> one clean hourly Delta table.

Lake tables
    readings_hourly   one row per dataset, country, series and UTC hour
    rejected          hours that failed a rule, with the reason
    processed_files   which landing files have been read, so each run only touches new ones

The job is idempotent. Files can be reprocessed or overlap in time: the row from the most recently
generated API response wins, and rows whose value did not change are left alone.
"""
import logging
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

from delta import DeltaTable, configure_spark_with_delta_pip
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql import types as T

from .config import LAKE, LANDING

log = logging.getLogger(__name__)
KEYS = ["dataset", "country", "series_id", "hour_utc"]
PG_DRIVER = "org.postgresql:postgresql:42.7.4"

# Values is a map because the set of series differs by country and changes over time.
RESPONSE = T.StructType([
    T.StructField("endpoint", T.StringType()),
    T.StructField("interval_minutes", T.IntegerType()),
    T.StructField("unit", T.StringType()),
    T.StructField("generated_at", T.StringType()),
    T.StructField("series", T.ArrayType(T.StructType([
        T.StructField("id", T.StringType()), T.StructField("unit", T.StringType())]))),
    T.StructField("data", T.ArrayType(T.StructType([
        T.StructField("timestamp", T.StringType()),
        T.StructField("values", T.MapType(T.StringType(), T.DoubleType()))]))),
])


def spark_session(app: str = "power") -> SparkSession:
    # Workers must run the same Python as the driver, not whichever one is first on PATH.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    builder = (
        SparkSession.builder.appName(app).master("local[*]")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "16")
        .config("spark.driver.memory", "3g")
        .config("spark.ui.enabled", "false")
    )
    spark = configure_spark_with_delta_pip(builder, extra_packages=[PG_DRIVER]).getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark


def fill_interval(rows: DataFrame) -> DataFrame:
    """Work out the interval from neighbouring timestamps when the API gives none.

    That happens when one response mixes resolutions, as every 2025 price file does: day-ahead
    prices moved from hourly to 15 minutes on 1 October 2025. The smaller gap is used so that the
    first quarter-hour after the switch, or after a hole in the data, is still seen as a quarter-hour.
    """
    w = Window.partitionBy("source_file").orderBy("ts_utc")
    sec = F.col("ts_utc").cast("long")
    gap = F.least(sec - F.lag(sec).over(w), F.lead(sec).over(w) - sec) / 60
    known = rows.where("interval_minutes IS NOT NULL")
    inferred = rows.where("interval_minutes IS NULL").withColumn(
        "interval_minutes", F.least(gap, F.lit(60)).cast("int"))
    return known.unionByName(inferred)


def explode_readings(raw: DataFrame) -> DataFrame:
    """One row per series and interval, with timestamps in UTC and power in MW."""
    r = raw.withColumn("series_units", F.map_from_entries(
        F.transform("series", lambda s: F.struct(s["id"], s["unit"]))))
    r = r.select("dataset", "country", "source_file", "interval_minutes", "unit", "series_units",
                 F.to_timestamp("generated_at").alias("generated_at"), F.explode("data").alias("d"))
    # Offsets are in the string, so the repeated autumn hour maps to two different UTC hours.
    r = fill_interval(r.withColumn("ts_utc", F.to_timestamp("d.timestamp")))
    r = r.select("*", F.explode("d.values").alias("series_id", "value"))
    unit = F.coalesce(F.element_at("series_units", F.col("series_id")), F.col("unit"))
    return r.select(
        "dataset", "country", "series_id", "source_file", "interval_minutes", "generated_at", "ts_utc",
        F.when(unit == "GW", F.col("value") * 1000).otherwise(F.col("value")).alias("value"),
        F.when(unit == "GW", F.lit("MW")).otherwise(F.regexp_replace(unit, " ", "")).alias("unit"))


def latest_version(readings: DataFrame) -> DataFrame:
    """Overlapping files repeat intervals. Keep the most recently generated one."""
    w = Window.partitionBy("dataset", "country", "series_id", "ts_utc").orderBy(
        F.col("generated_at").desc(), F.col("source_file").desc())
    return readings.withColumn("_n", F.row_number().over(w)).where("_n = 1").drop("_n")


def to_hourly(readings: DataFrame) -> DataFrame:
    """Average 15, 30 and 60 minute data to hours, counting how many readings were present."""
    return readings.groupBy("dataset", "country", "series_id",
                            F.date_trunc("hour", "ts_utc").alias("hour_utc")).agg(
        F.avg("value").alias("value"),
        F.count("value").cast("int").alias("readings"),
        F.max(60 / F.col("interval_minutes")).cast("int").alias("expected_readings"),
        F.max("unit").alias("unit"),
        F.max("generated_at").alias("generated_at"))


def add_reject_reason(hourly: DataFrame) -> DataFrame:
    """Rules a row must pass. Null reason = good."""
    v = F.col("value")
    return hourly.withColumn(
        "reason",
        F.when(F.col("readings") == 0, "no_value")
        .when(F.col("readings") < F.col("expected_readings"), "incomplete_hour")
        # EU day-ahead auctions have never cleared outside this range
        .when((F.col("dataset") == "price") & ~v.between(-1000, 5000), "price_out_of_range")
        .when((F.col("unit") == "MW") & (F.abs(v) > 200_000), "power_out_of_range")
        .when((F.col("series_id") == "load") & (v <= 0), "load_not_positive"))


def merge(spark: SparkSession, rows: DataFrame, path: str) -> None:
    """Insert new hours and update revised ones. Never let older data replace newer."""
    if not DeltaTable.isDeltaTable(spark, path):
        rows.write.format("delta").partitionBy("dataset", "year").save(path)
        return
    years = [r.year for r in rows.select("year").distinct().collect()]
    if not years:
        return
    on = " AND ".join(f"t.{k} = s.{k}" for k in KEYS)
    prune = f"t.year IN ({','.join(map(str, years))}) AND t.year = s.year"
    (DeltaTable.forPath(spark, path).alias("t").merge(rows.alias("s"), f"{prune} AND {on}")
     .whenMatchedUpdateAll("s.generated_at >= t.generated_at AND abs(s.value - t.value) > 1e-6")
     .whenNotMatchedInsertAll().execute())


def new_files(spark: SparkSession, landing: Path, lake: Path) -> list[tuple[str, int]]:
    """Landing files not read yet, or rewritten since (same name, newer modification time)."""
    found = {(str(p.relative_to(landing)), p.stat().st_mtime_ns) for p in landing.glob("*/*/*.json.gz")}
    log_path = str(lake / "processed_files")
    if DeltaTable.isDeltaTable(spark, log_path):
        found -= {(r.file, r.mtime_ns) for r in spark.read.format("delta").load(log_path).collect()}
    return sorted(found)


def run(spark: SparkSession, landing: Path = LANDING, lake: Path = LAKE) -> dict:
    files = new_files(spark, landing, lake)
    if not files:
        log.info("nothing new in landing")
        return {"files": 0, "good": 0, "rejected": 0}
    batch = datetime.now(timezone.utc)      # keep the zone: Spark reads naive datetimes as local time
    raw = (spark.read.schema(RESPONSE).option("multiLine", True)
           .json([str(landing / f) for f, _ in files])
           .withColumn("source_file", F.input_file_name())
           .withColumn("dataset", F.element_at(F.split("source_file", "/"), -3))
           .withColumn("country", F.element_at(F.split("source_file", "/"), -2)))
    checked = add_reject_reason(to_hourly(latest_version(explode_readings(raw))))
    checked = checked.withColumn("year", F.year("hour_utc")).withColumn(
        "loaded_at", F.lit(batch).cast("timestamp")).cache()

    good = checked.where("reason IS NULL").drop("reason", "expected_readings")
    bad = checked.where("reason IS NOT NULL")
    stats = {"files": len(files), "good": good.count(), "rejected": bad.count()}
    merge(spark, good, str(lake / "readings_hourly"))
    # Rejected hours are merged too, so re-reading a window does not pile up copies.
    merge_rejected(spark, bad, str(lake / "rejected"))
    # Recorded last: if anything above fails, the next run picks the same files up again.
    spark.createDataFrame([(f, m, batch) for f, m in files], "file string, mtime_ns long, loaded_at timestamp") \
        .coalesce(1).write.format("delta").mode("append").save(str(lake / "processed_files"))
    checked.unpersist()
    log.info("%s", stats)
    return stats


def merge_rejected(spark: SparkSession, rows: DataFrame, path: str) -> None:
    if not DeltaTable.isDeltaTable(spark, path):
        rows.write.format("delta").partitionBy("dataset", "year").save(path)
        return
    on = " AND ".join(f"t.{k} = s.{k}" for k in KEYS)
    (DeltaTable.forPath(spark, path).alias("t").merge(rows.alias("s"), on)
     .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
