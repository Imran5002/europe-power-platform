"""Copy changed rows from the lake to PostgreSQL.

Only rows written to the lake since the last successful publish are sent. They land in a staging
table, then one transaction upserts them and moves the watermark, so readers never see half a load.
"""
import logging
from contextlib import closing
from pathlib import Path

import psycopg2
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from .config import LAKE, pg

log = logging.getLogger(__name__)

DDL = """
CREATE SCHEMA IF NOT EXISTS raw;
CREATE TABLE IF NOT EXISTS raw.readings_hourly (
    dataset      text NOT NULL,
    country      text NOT NULL,
    series_id    text NOT NULL,
    hour_utc     timestamptz NOT NULL,
    value        double precision NOT NULL,
    unit         text,
    readings     int NOT NULL,
    generated_at timestamptz NOT NULL,
    loaded_at    timestamptz NOT NULL,
    PRIMARY KEY (dataset, country, series_id, hour_utc)
);
CREATE INDEX IF NOT EXISTS readings_loaded ON raw.readings_hourly USING brin (loaded_at);
CREATE TABLE IF NOT EXISTS raw.publish_log (
    watermark    timestamptz NOT NULL,
    rows_sent    bigint NOT NULL,
    published_at timestamptz NOT NULL DEFAULT now()
);
"""
UPSERT = """
INSERT INTO raw.readings_hourly
SELECT dataset, country, series_id, hour_utc, value, unit, readings, generated_at, loaded_at
FROM raw.readings_stage
ON CONFLICT (dataset, country, series_id, hour_utc) DO UPDATE
SET value = EXCLUDED.value, unit = EXCLUDED.unit, readings = EXCLUDED.readings,
    generated_at = EXCLUDED.generated_at, loaded_at = EXCLUDED.loaded_at
WHERE raw.readings_hourly.generated_at <= EXCLUDED.generated_at;
"""


def run(spark: SparkSession, lake: Path = LAKE) -> int:
    cfg = pg()
    with closing(psycopg2.connect(**cfg)) as conn, conn, conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'UTC'")
        cur.execute(DDL)
        cur.execute("SELECT to_char(max(watermark), 'YYYY-MM-DD HH24:MI:SS.US') FROM raw.publish_log")
        watermark = cur.fetchone()[0]

    rows = spark.read.format("delta").load(str(lake / "readings_hourly"))
    if watermark:
        rows = rows.where(F.col("loaded_at") > F.lit(watermark).cast("timestamp"))
    rows = rows.select("dataset", "country", "series_id", "hour_utc", "value", "unit", "readings",
                       "generated_at", "loaded_at")
    count, newest = rows.agg(F.count("*"), F.date_format(F.max("loaded_at"), "yyyy-MM-dd HH:mm:ss.SSSSSS")).first()
    if not count:
        log.info("nothing new to publish")
        return 0

    url = f"jdbc:postgresql://{cfg['host']}:{cfg['port']}/{cfg['dbname']}?reWriteBatchedInserts=true"
    (rows.write.format("jdbc").mode("overwrite")
     .options(url=url, dbtable="raw.readings_stage", user=cfg["user"], password=cfg["password"],
              driver="org.postgresql.Driver", batchsize=10000, numPartitions=4).save())
    with closing(psycopg2.connect(**cfg)) as conn, conn, conn.cursor() as cur:
        cur.execute("SET TIME ZONE 'UTC'")
        cur.execute(UPSERT)
        cur.execute("INSERT INTO raw.publish_log (watermark, rows_sent) VALUES (%s, %s)", (newest, count))
        cur.execute("DROP TABLE raw.readings_stage")
        cur.execute("ANALYZE raw.readings_hourly")
    log.info("published %d rows", count)
    return count
