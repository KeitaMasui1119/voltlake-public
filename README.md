# voltlake

[![CI](https://github.com/KeitaMasui1119/voltlake-public/actions/workflows/ci.yml/badge.svg)](https://github.com/KeitaMasui1119/voltlake-public/actions/workflows/ci.yml)

A medallion data platform for Japanese power-market data. It collects public
data on the wholesale market, demand, supply, generation, outages and weather,
and keeps it as raw files plus Apache Iceberg tables on S3-compatible object
storage.

It is a personal learning project: the data sits on Cloudflare R2, and GitHub
Actions and a Cloudflare Worker collect it on a schedule, from raw files to gold
tables. A Streamlit dashboard and an [analysis of JEPX prices](#what-the-prices-show)
read the result.

![The dashboard's intraday price curves for Kyushu on weekdays, fiscal years 2005, 2015 and 2025](docs/images/dashboard_intraday.png)

*The dashboard, reading the gold tables: Kyushu's average weekday price by time of
day. In twenty years the midday plateau turned into a dip, and the evening became
the expensive part of the day. Source: JEPX spot market, processed by this project.*

## How it works

```mermaid
flowchart TB
    subgraph sources["Public sources"]
        direction TB
        jepx["JEPX<br/>spot prices"]
        occto["OCCTO<br/>area demand,<br/>unit generation"]
        operators["Transmission operators<br/>demand, supply by source"]
        hjks["HJKS<br/>plant outages"]
        jma["JMA<br/>weather forecasts"]
    end
    subgraph lake["Object storage and Iceberg catalog"]
        direction LR
        raw["Raw<br/>files as downloaded,<br/>manifests, log"]
        bronze["Bronze<br/>every column a string,<br/>source shape kept"]
        silver["Silver<br/>typed,<br/>deduplicated"]
        gold["Gold<br/>tables for one use"]
        raw -- Polars --> bronze -- DuckDB --> silver -- "dbt, tests" --> gold
    end
    subgraph readers["Readers of the gold tables"]
        direction TB
        dashboard["Streamlit dashboard"]
        analysis["Price analysis and forecasts"]
    end
    sources -- "GitHub Actions and a Cloudflare Worker, on schedule" --> lake
    lake --> readers
```

- **Storage**: any S3-compatible store. Four `AWS_*` variables decide which one;
  dev is Cloudflare R2.
- **Tables**: PyIceberg with a local SQLite catalog, backed up to the bucket
  after every command that writes it.
- **Transforms**: Polars for bronze, DuckDB for silver and gold, with dbt on top
  for the gold tables other than JEPX's: a table is published only when its data
  tests passed.
- **Entry point**: one CLI, `src/main.py`. Orchestrators (`src/orchestration/`)
  run a dataset from raw to silver or gold and record every step in a run log.
- **Dashboard**: a Streamlit app over the gold tables (`src/dashboard/`), with two
  pages: spot prices, and the demand, supply and outages behind them.
- **Monitoring**: a failed scheduled run posts its cause to Slack, and the Worker
  checks once a day that the raw data of the main sources is recent.

## What the data shows

From the [analysis of JEPX prices](docs/analysis/jepx/README.md) (in Japanese),
which uses prices through 2026-12-05. For the forecasts and the outage study, the
rule for judging the result was written down first, and what failed it is reported
too.

**The most expensive hours moved from the afternoon to the evening.** The highest median
price was at 13:30 in fiscal year 2005 (10.8 yen/kWh) and at 17:30 in 2025
(14.7 yen/kWh).

![Median system price by fiscal year and time of day](docs/analysis/jepx/img/1_heatmap.png)

**Where the market splits keeps changing.** Chubu and Kansai had different prices
in at most 2% of the half hours until fiscal year 2020, and in 49% of them in 2023.
Hokkaido and Tohoku went from 93% in 2018 to 8% in 2023, and are back at 29% in
2025.

![Share of half hours in which neighbouring areas had different prices](docs/analysis/jepx/img/4_split_by_year.png)

**Weather forecasts make a price forecast better, but do not catch the spikes.**
FORECAST_TEXT

**A large outage does not show in the average price.** There were 139 cases of an
area's unplanned outages growing by 500 MW or more from one day to the next. Two
days later, the change in price from a week earlier was 0.14 yen/kWh below the
usual one, with a 95% interval from 0.84 below to 0.54 above.

## How the data is kept right

- **A gold table is tested before it is published.** dbt builds it in a throwaway
  file and runs the data tests there. The published table is replaced as a whole,
  and only if every test passed; otherwise the last good one stays. (JEPX's gold
  tables are older: Python writes them, and a check runs after them.)
- **Sources check each other.** One bulk load had put Okinawa's demand under
  Hokuriku's name for 2,082 days, and no test noticed. Every operator's demand
  since April 2024 is now compared, hour by hour, with all ten areas at OCCTO, and
  a day that fits another area far better stops the build. Tried on 88,110 days
  filed under the wrong area, it missed 5; it stopped none of 9,790 right ones.
- **A rerun is safe.** Silver and gold are written by replacing a window of dates or
  the whole table, so running a day twice gives the same rows. Every row carries the
  id of the run that wrote it.
- **The tests need no account.** More than 2,000 of them run on every pull
  request, including end-to-end runs from download to gold against an in-process
  S3 server.

## Datasets

| Dataset | Publisher | Scope | Collected |
|---|---|---|---|
| JEPX spot price | Japan Electric Power Exchange (JEPX) | system price and area prices, FY2005 on | twice a day |
| OCCTO unit generation actuals | OCCTO, ユニット別発電実績公開システム | 30-minute output per generating unit | daily |
| OCCTO area demand actuals | OCCTO, 系統情報サービス | hourly demand of all ten areas | daily |
| power_usage (でんき予報) | Hokkaido, Tokyo, Hokuriku, Chubu, Chugoku, Kansai and Okinawa transmission operators | daily, hourly and 5-minute usage | daily (Okinawa by hand) |
| supply_demand_actuals (需給実績) | Tohoku, Chugoku and Shikoku transmission operators | hourly demand and supply | daily (Tohoku paused while its site is down) |
| area_supply_demand (エリア需給実績) | Hokkaido, Tohoku, Tokyo, Chubu, Hokuriku, Kansai, Chugoku and Shikoku transmission operators | 30-minute demand and supply by source | daily (Tohoku paused while its site is down) |
| HJKS outages and units | 発電情報公開システム (HJKS) | every outage version, the unit list | daily |
| JMA forecast | Japan Meteorological Agency (気象庁) | one forecast office per power area, JSON and XML | every issuance |

Every dataset above goes from raw through bronze and silver to gold. The raw
prefixes, table names and workflows per dataset are in
[`docs/architecture/layers.md`](docs/architecture/layers.md#datasets-by-layer).

## Gold tables

| Table (`gold.`) | What one row holds |
|---|---|
| `area_market_daily` | price, demand, renewable output and capacity out of service, per area and day |
| `jepx_spot_price_area_spread` | one 30-minute slot of one area: its price, the system price and whether the market split |
| `jepx_spot_price_daily`, `_monthly`, `_period_profile`, `_events` | JEPX prices by day, by month, by time of day, and each run of very high or floor prices |
| `area_supply_demand_daily` | demand and supply by source, eight areas |
| `occto_area_demand_daily` | demand, all ten areas |
| `occto_unit_generation_daily`, `occto_generation_by_fuel_daily` | output per generating unit, and per area and fuel |
| `hjks_outage_daily` | capacity out of service per area and fuel, up to a year ahead |
| `power_usage_daily` | demand, the error of the peak demand forecast and the usage rate, seven areas |
| `supply_demand_actuals_daily` | demand, three areas |
| `jma_forecast_latest_daily` | the newest weather forecast for each area's representative city |

The table and column design is in
[`docs/architecture/data_model.md`](docs/architecture/data_model.md), and what is
still open is in [`docs/tasks/tasks.md`](docs/tasks/tasks.md).

## Getting started

You need [uv](https://docs.astral.sh/uv/), which installs the Python version in
`.python-version` (3.14), and Node.js for the Worker's tests.

```bash
uv sync --locked
uv run nox                          # lint, format check, type check, tests, Worker tests, dependency audit
uv run python src/main.py --help    # every pipeline command
```

The tests need no credentials: the end-to-end tests run against an in-process
S3 server. Running the pipeline itself needs a bucket: copy `.env.example` to
`.env` and fill in the four `AWS_*` values, then follow
[`docs/commands.md`](docs/commands.md) (catalog setup first, then each dataset).

Once the gold tables are filled, the dashboard opens at http://localhost:8501:

```bash
PYTHONPATH=src uv run --env-file .env streamlit run src/dashboard/app.py
```

## What the prices show

The [JEPX analysis](docs/analysis/jepx/README.md) (in Japanese) covers deliveries
up to 2026-12-05. It is for learning, not for trading.

![Median system price by fiscal year and time of day](docs/analysis/jepx/img/1_heatmap.png)

*Median system price by fiscal year (rows) and time of day (columns), yen/kWh.
Source: JEPX spot market, processed by this project.*

- **The expensive hours moved from midday to the evening.** The median price
  peaked at 13:30 in FY2005 and at 17:30 in FY2025. In FY2023 to FY2025, noon was
  the cheapest time of day.
- **Where the market splits changes from year to year.** Prices in Chubu and
  Kansai differed in 2% of slots or fewer up to FY2020, and in 49% in FY2023.
- **A model with weather forecasts beats the simple methods one day ahead.** Its
  mean absolute error was 1.31 yen/kWh in FY2025 and 2.93 in FY2026 (to
  2026-12-05), against 1.68 and 3.89 for the best simple method. It still misses
  price spikes.
- **No effect of power plant outages on the average price was found.** Neither a
  price model nor a before-and-after comparison of 139 sudden outages (500 MW or
  more) showed one. An effect well below 1 yen/kWh cannot be ruled out.

## Documentation

Most design documents are written in Japanese.

| Where | What |
|---|---|
| [`docs/development.md`](docs/development.md) | setup, code layout, quality gates, adding a dataset |
| [`docs/commands.md`](docs/commands.md) | catalog setup and the commands for each dataset |
| [`docs/architecture/`](docs/architecture/) | layers, data model, infrastructure, folder layout |
| [`docs/design/`](docs/design/) | one design note per feature |
| [`docs/pipelines/`](docs/pipelines/) | how each dataset runs on schedule |
| [`docs/analysis/jepx/`](docs/analysis/jepx/README.md) | an analysis of JEPX spot prices |
| [`docs/secrets.md`](docs/secrets.md) | every secret, where it lives and how to reissue it |
| [`.github/workflows/CLAUDE.md`](.github/workflows/CLAUDE.md) | the scheduled runs and their history |
| [`CONTRIBUTING.md`](CONTRIBUTING.md) | branch, commit and pull request conventions |

The `CLAUDE.md` files throughout the tree are guidance for AI coding
assistants; they are also the most up-to-date notes on each folder.

## Data sources and terms of use

This repository holds code, not datasets. The pipeline downloads data from the
publishers below. The data belongs to them and is governed by each publisher's
terms, not by this repository's license. Anything you publish from it should
credit the source, and nothing from a transmission operator may be published at
all (see below).

| Publisher | Used for | Terms |
|---|---|---|
| Japan Electric Power Exchange (JEPX), https://www.jepx.jp/ | spot prices | JEPX holds the copyright; use is permitted with the source stated ([免責事項・著作権](https://www.jepx.jp/disclaimer/)) |
| Organization for Cross-regional Coordination of Transmission Operators (OCCTO), https://www.occto.or.jp/ | area demand (系統情報サービス), unit generation actuals | free to use with the source stated; data that was edited or processed must say so as well ([リンク・著作権等](https://www.occto.or.jp/chosakuken.html)) |
| 発電情報公開システム (HJKS), https://hjks.jepx.or.jp/ | outages, unit list | run by JEPX; its 免責事項・著作権 link leads to JEPX's own site (checked 2026-12-30), so the terms above are taken to apply: state the source |
| Japan Meteorological Agency (JMA), https://www.jma.go.jp/ | weather forecasts | secondary use, commercial included, is not restricted in principle; state 「出典：気象庁ホームページ」 with the page's URL, and say so if the content was edited. Changing a forecast and passing it on is forecasting, which needs a licence (気象業務法 第17条) ([気象庁ホームページについて](https://www.jma.go.jp/jma/kishou/info/coment.html)) |
| Transmission operators: Hokkaido, Tohoku, Tokyo, Chubu, Hokuriku, Kansai, Chugoku, Shikoku, Okinawa | でんき予報, 需給実績, エリア需給実績 | **private use only**: every operator's terms that could be read (all but Tokyo and Tohoku, checked 2026-12-17) forbid reproducing, redistributing or deriving from their content beyond private use without permission |
| Open-Meteo.com | weather, JEPX analysis only | CC BY 4.0 |

None of the terms that could be read forbids downloading by a program, and no
`robots.txt` that could be read blocks the files the pipeline fetches. Because the transmission operators allow
private use only, this repository contains none of their data and publishes
nothing derived from it: the pipeline fetches it for its user's own analysis.

Two sources are deliberately left alone:

- **Kyushu**: the Kyushu transmission operator's terms forbid programmatic
  access, so `kyuden.co.jp` is never contacted. Kyushu's demand comes from
  OCCTO instead.
- **Okinawa from GitHub Actions**: since 2026-10-09 the Okinawa site refuses
  access from outside Japan, which includes the Actions runners. The block is
  respected, not worked around; Okinawa is collected by hand only.

The only data files in the repository are small samples used by the tests, the
charts of the JEPX analysis and one picture of the dashboard's price page. `tests/fixtures/README.md` gives each
fixture's source and the credit its publisher asks for.

- `tests/fixtures/jma_forecast/`, `tests/fixtures/jma_forecast_xml/`: JMA
  forecasts for the Tokyo office, unedited (出典：気象庁ホームページ)
- `tests/fixtures/occto_area_demand_actuals/`: about a week of OCCTO's daily
  demand actuals (出典：電力広域的運営推進機関)
- `tests/fixtures/power_usage_hokuriku/`: **synthetic** files in the layout of
  Hokuriku's でんき予報 CSV, with invented numbers. The rows written inline in
  the tests for the other operators' formats are invented as well.
- `docs/analysis/jepx/img/`: charts made from JEPX prices, Open-Meteo weather
  and HJKS outages, processed by this project. The stage 3 charts, drawn from the
  operators' area supply and demand, are not included.
- `docs/images/dashboard_intraday.png`: the dashboard's JEPX price page, made from
  JEPX prices, processed by this project.

## License

The code is under the MIT License ([`LICENSE`](LICENSE)). The data is not: see
above.
