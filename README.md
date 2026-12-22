# European Electricity Market Data Platform

A daily data pipeline that collects electricity prices, generation and cross-border flows for ten
European countries, cleans them with Spark, models them with dbt and serves them from PostgreSQL.

**What it found:** solar power is losing value fast. In Germany, solar earned 76% of the average
power price in 2023 and 52% in 2026. It fell in all ten countries.

![Solar capture rate](docs/solar_capture_rate.png)

## Architecture

```mermaid
flowchart LR
    API[Energy-Charts API] -->|rate-limited, retried| L[Landing<br/>raw JSON]
    L -->|Spark| D[Delta Lake<br/>clean hourly readings]
    L -->|failed rules| R[Rejected<br/>with a reason]
    D -->|changed rows only| P[(PostgreSQL)]
    P -->|dbt| M[Facts, dimensions<br/>and analytics tables]
    M --> W[Dashboard and charts]
    A[Airflow, daily 06:00 UTC] -.runs.-> API
```

| Loaded so far | |
|---|---|
| Period | January 2023 to 21 December 2026, hourly |
| Clean hourly readings | 8.66 million |
| Full history: Spark clean / PostgreSQL load / dbt build | about 2.5 min / 2 min / 1 min on 2 cores |
| Daily run | 24,520 hours checked, 6,144 new or revised rows sent on |

## Findings

- **Solar earns less and less of the average price.** Panels all produce at the same time and push
  the price down in their own best hours. Most of the fall came by 2025; 2026 was roughly level.
  Wind held steady at 84-90% in Germany.
- **More wind and solar goes with lower prices.** In Germany, 10 more points of demand covered by wind
  and solar went with a price about €15 per MWh lower in 2023-2025 and €20 lower in 2026, compared
  with the same hour of day in the same month.
- **Negative prices are a midday event.** 86% of them fall between 10:00 and 17:00. Germany went from
  301 such hours in 2023 to 576 in 2025.

![Price by wind and solar share](docs/price_by_share.png)

All numbers are in [docs/results.md](docs/results.md). There is an interactive version by country in
[docs/index.html](docs/index.html).

## Engineering decisions

| Problem | What the pipeline does |
|---|---|
| The API allows 2 requests a minute per endpoint | One paced worker per endpoint, waits as long as `Retry-After` says, and a backfill resumes where it stopped |
| Published values are revised for days | Each run re-reads the last four days. Delta `MERGE` keeps the most recent version and ignores rows that did not change |
| A run can fail halfway or be repeated | Every step is idempotent. Files are written atomically, and PostgreSQL loads go through a staging table in one transaction |
| Rebuilding everything daily is wasteful | The lake, the PostgreSQL load and the large dbt models are incremental. An incremental build was compared with a full rebuild: 348,240 rows, no difference beyond floating-point rounding |
| Prices moved from hourly to 15 minutes on 1 October 2025 | The interval is worked out from the timestamps, so an hour with a missing quarter is still caught |
| Clock changes create 23 and 25 hour days | Everything is stored in UTC, with local time added in the warehouse |

## Data quality

30 dbt data tests, one dbt unit test and 16 Python tests. The two that earn their keep:

- **Flows must mirror each other.** What Germany reports importing from France must equal what France
  reports exporting to Germany. The two numbers come from separate API calls.
- **No unmapped series.** This caught a source, `other_renewables`, that would otherwise have been
  dropped silently for four countries.

Known gaps in the source data are reported as warnings, not filled in: 49 hours without a price at the
last check, and 10 demand readings that cannot be real, such as 48 MW for Switzerland.

## Run it

Needs Docker with about 6 GB of memory.

```bash
docker compose up -d --build
docker compose exec -w /opt/power airflow /opt/venvs/power/bin/python -m power backfill
```

The backfill takes about 20 minutes because of the API limit. Then open http://localhost:8080 and
start the `power_daily` DAG. The login is printed by `docker compose logs airflow`.

To refresh the charts and dashboard:

```bash
docker compose exec -w /opt/power airflow /opt/venvs/power/bin/python -m power report
```

Without Docker you need Python 3.12, Java 17 or 21 and PostgreSQL. Then run, with `PYTHONPATH=src`:
`python -m power backfill`, `transform`, `publish`, and `dbt build --profiles-dir .` inside `dbt/`.

## Layout

```
src/power/   extract, transform (Spark), publish, report
dbt/         staging, core (facts and dimensions), analytics, tests
dags/        Airflow DAG
tests/       Python tests and a three-day sample used by CI
docs/        results, charts, dashboard
```

## Limits

- Price findings are associations. Imports, outages and neighbours' weather also move prices.
- Spark runs on one machine here. The data fits comfortably; Spark and Delta were chosen to practise
  the tools and so the same job could run on a cluster.
- Ten countries, chosen because their prices are published under an open licence. Germany's price zone
  includes Luxembourg, while its generation and demand do not.

## Data licence

Generation and flows: [energy-charts.info](https://www.energy-charts.info), CC BY 4.0. Prices:
Bundesnetzagentur | SMARD.de via energy-charts.info, CC BY 4.0. Averaged to hours by this project.
Chart.js is bundled under the MIT licence. Code is under the MIT licence.
