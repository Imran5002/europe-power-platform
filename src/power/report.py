"""Read the analytics tables and write the README charts, docs/results.md and the dashboard data."""
import json
from contextlib import closing
from decimal import Decimal

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import psycopg2

from .config import ROOT, pg

DOCS = ROOT / "docs"
INK, MUTED, GRID, BLUE, ORANGE = "#191919", "#666666", "#e6e6e6", "#257de0", "#f47230"
plt.rcParams.update({
    "font.size": 10, "text.color": INK, "axes.labelcolor": MUTED, "axes.edgecolor": GRID,
    "xtick.color": MUTED, "ytick.color": INK, "axes.spines.top": False, "axes.spines.right": False,
    "axes.spines.left": False, "xtick.major.size": 0, "ytick.major.size": 0, "axes.axisbelow": True,
    "legend.frameon": False, "savefig.dpi": 150, "savefig.bbox": "tight",
})
QUERIES = {
    "years": """select c.country_name as country, y.* from analytics.yearly_capture_rate y
                join core.dim_country c using (country_code) where year >= 2023 order by 1, year""",
    "sensitivity": """select c.country_name as country, s.* from analytics.price_sensitivity s
                      join core.dim_country c using (country_code) where year >= 2023 order by 1, year""",
    "bands": """select c.country_name as country, b.* from analytics.price_by_wind_solar_share b
                join core.dim_country c using (country_code) where year >= 2023 order by 1, year, share_band_pct""",
    "clock": """select c.country_name as country, year, hour_of_day, sum(negative_hours)::int as negative_hours
                from analytics.negative_price_hours join core.dim_country c using (country_code)
                where year >= 2023 group by 1, 2, 3 order by 1, 2, 3""",
    "months": """select c.country_name as country, m.month_start, m.avg_price, m.solar_capture_price, m.wind_capture_price
                 from analytics.monthly_capture_price m join core.dim_country c using (country_code)
                 where month_start >= '2023-01-01' order by 1, 2""",
}


def title(fig, head, sub):
    h = fig.get_figheight()
    fig.text(0.01, 1 + 0.35 / h, head, fontsize=14, fontweight="bold", va="top")
    fig.text(0.01, 1 + 0.05 / h, sub, fontsize=10, color=MUTED, va="top")


def capture_chart(years: pd.DataFrame) -> None:
    first, last = years.year.min(), years.year.max()
    t = years.pivot(index="country", columns="year", values="solar_capture_rate").sort_values(last) * 100
    fig, ax = plt.subplots(figsize=(9, 4.6))
    ax.hlines(t.index, t[last], t[first], color="#cfcfcf", lw=3)
    for year, color in [(first, ORANGE), (last, BLUE)]:
        ax.plot(t[year], t.index, "o", ms=10, color=color, mec="white", mew=1.5, label=str(year))
        for name, v in t[year].items():
            ax.text(v + (1.3 if year == first else -1.3), name, f"{v:.0f}%", va="center", fontsize=9,
                    ha="left" if year == first else "right")
    ax.set_xlim(35, 100)
    ax.xaxis.set_visible(False)
    ax.legend(ncol=2, loc="lower right")
    title(fig, "Solar power earns a shrinking share of the average price",
          f"Price earned by solar as % of the average day-ahead price. {last} runs to {years.last_day.max():%d %B}.")
    fig.savefig(DOCS / "solar_capture_rate.png")
    plt.close(fig)


def band_chart(bands: pd.DataFrame, country="Germany") -> None:
    b = bands[bands.country == country]
    b = b.assign(total=b.avg_price * b.hours, neg=b.negative_price_rate * b.hours).groupby("share_band_pct")[
        ["total", "neg", "hours"]].sum()
    labels = [f"{x}-{x + 10}" if x < 100 else "100+" for x in b.index]
    fig, axes = plt.subplots(2, 1, figsize=(9, 5.4), sharex=True)
    for ax, v, fmt, name in [(axes[0], b.total / b.hours, "{:.0f}", "Average price, EUR per MWh"),
                             (axes[1], 100 * b.neg / b.hours, "{:.0f}%", "Hours with a negative price")]:
        ax.bar(labels, v, 0.72, color=BLUE)
        pad = v.max() * 0.03
        for i, x in enumerate(v):
            ax.text(i, max(x, 0) + pad, fmt.format(x).replace("-0", "0"), ha="center", fontsize=9)
        ax.set_title(name, loc="left", fontsize=10, color=MUTED)
        ax.yaxis.set_visible(False)
        ax.set_ylim(top=v.max() * 1.18)
    axes[1].set_xlabel("Share of demand covered by wind and solar (%)")
    fig.subplots_adjust(hspace=0.28)
    title(fig, f"{country}: the more wind and solar, the lower the price",
          "All hours since January 2023, grouped by wind and solar output as a share of demand.")
    fig.savefig(DOCS / "price_by_share.png")
    plt.close(fig)


def clock_chart(clock: pd.DataFrame) -> None:
    c = clock.groupby("hour_of_day").negative_hours.sum()
    share = 100 * c.loc[10:16].sum() / c.sum()
    fig, ax = plt.subplots(figsize=(9, 3.4))
    ax.bar(c.index, c, 0.72, color=[BLUE if 10 <= h <= 16 else "#bcd5f5" for h in c.index])
    ax.set_xticks(range(0, 24, 3), [f"{h:02d}:00" for h in range(0, 24, 3)])
    ax.yaxis.set_visible(False)
    ax.text(c.idxmax(), c.max() * 1.03, f"{c.max():,}", ha="center", fontsize=9)
    title(fig, f"{share:.0f}% of negative prices fall between 10:00 and 17:00",
          "Hours with a negative price by local time of day, ten countries, since January 2023.")
    fig.savefig(DOCS / "negative_hours_by_time.png")
    plt.close(fig)


def markdown(df: pd.DataFrame) -> str:
    rows = [df.columns, ["---"] * len(df.columns), *df.values]
    return "\n".join("| " + " | ".join(str(v) for v in r) + " |" for r in rows)


def results(d: dict, counts: dict) -> None:
    y = d["years"]

    def wide(df, value, scale=1.0, digits=0):
        t = (df.pivot(index="country", columns="year", values=value) * scale).round(digits)
        return markdown((t.astype(int) if digits == 0 else t).reset_index())

    text = f"""# Results

Generated by `python -m power report`. Do not edit by hand. Data runs to {y.last_day.max():%d %B %Y}.

{markdown(pd.DataFrame(counts.items(), columns=["Table", "Rows"]).assign(Rows=lambda x: x.Rows.map("{:,}".format)))}

## Solar capture rate, % of average price

{wide(y, "solar_capture_rate", 100)}

## Wind capture rate, % of average price

{wide(y, "wind_capture_rate", 100)}

## Hours with a negative price

{wide(y, "negative_hours")}

## Average day-ahead price, EUR per MWh

{wide(y, "avg_price", 1, 1)}

## Price change with 10 more points of wind and solar share, EUR per MWh

Compared with the same hour of day in the same month and country. An association, not proof of cause.

{wide(d["sensitivity"], "eur_per_10_points", 1, 1)}
"""
    (DOCS / "results.md").write_text(text)


def run() -> None:
    DOCS.mkdir(exist_ok=True)
    with closing(psycopg2.connect(**pg())) as conn, conn.cursor() as cur:
        d = {}
        for name, sql in QUERIES.items():
            cur.execute(sql)
            df = pd.DataFrame(cur.fetchall(), columns=[c.name for c in cur.description])
            # PostgreSQL averages of integers and sums of bigints arrive as Decimal
            d[name] = df.apply(lambda s: s.astype(float) if s.map(type).eq(Decimal).any() else s)
        counts = {}
        for t in ["raw.readings_hourly", "core.fct_generation_hourly", "core.fct_flows_hourly", "core.fct_market_hourly"]:
            cur.execute(f"select count(*) from {t}")
            counts[t] = cur.fetchone()[0]
    capture_chart(d["years"])
    band_chart(d["bands"])
    clock_chart(d["clock"])
    results(d, counts)
    payload = {k: json.loads(v.to_json(orient="records", double_precision=3, date_format="iso")) for k, v in d.items()}
    (DOCS / "data.js").write_text("window.POWER = " + json.dumps(payload, separators=(",", ":")) + ";\n")
