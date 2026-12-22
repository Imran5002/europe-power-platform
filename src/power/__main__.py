"""Command line: python -m power backfill | extract --date D | transform | publish | report"""
import argparse
import logging
from datetime import date, timedelta

from .config import BACKFILL_START


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    ap = argparse.ArgumentParser(prog="power", description=__doc__)
    sub = ap.add_subparsers(dest="cmd", required=True)
    yesterday = date.today() - timedelta(days=1)
    b = sub.add_parser("backfill", help="download history, one file per country and year")
    b.add_argument("--start", type=date.fromisoformat, default=date.fromisoformat(BACKFILL_START))
    b.add_argument("--end", type=date.fromisoformat, default=yesterday)
    e = sub.add_parser("extract", help="download the few days up to --date")
    e.add_argument("--date", type=date.fromisoformat, default=yesterday)
    sub.add_parser("transform", help="landing to Delta Lake")
    sub.add_parser("publish", help="Delta Lake to PostgreSQL")
    sub.add_parser("report", help="charts and results from the warehouse")
    a = ap.parse_args()

    if a.cmd in ("backfill", "extract"):
        from . import extract
        n = extract.backfill(a.start, a.end) if a.cmd == "backfill" else extract.daily(a.date)
        logging.info("downloaded %d files", n)
    elif a.cmd == "report":
        from . import report
        report.run()
    else:
        from . import publish, transform
        spark = transform.spark_session()
        try:
            (transform if a.cmd == "transform" else publish).run(spark)
        finally:
            spark.stop()


if __name__ == "__main__":
    main()
