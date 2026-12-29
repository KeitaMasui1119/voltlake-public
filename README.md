# voltlake

A medallion data platform for Japanese power-market data. It collects public
data on the wholesale market, demand, supply, generation, outages and weather,
and keeps it as raw files plus Apache Iceberg tables on S3-compatible object
storage.

It is a personal learning project: the dev environment runs on Cloudflare R2,
and the scheduled collection runs on GitHub Actions and a Cloudflare Worker.

## How it works

```
Source → Raw     files exactly as downloaded, plus manifests and an ingestion log
       → Bronze  PyIceberg tables, every column a string, source shape kept, audit columns
       → Silver  DuckDB transforms into typed, deduplicated tables (window replace, not upsert)
       → Gold    aggregates for one use: JEPX in DuckDB from Python, the others in dbt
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
- **Dashboard**: a Streamlit app over the JEPX gold tables (`src/dashboard/`).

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

Every dataset above goes through raw, bronze and silver; JEPX, OCCTO area
demand, area_supply_demand, power_usage, supply_demand_actuals, OCCTO unit
generation, the JMA forecast and HJKS outages have gold tables, the others are being added. The raw prefixes, table names and workflows per dataset are in
[`docs/architecture/layers.md`](docs/architecture/layers.md#datasets-by-layer).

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
| 発電情報公開システム (HJKS), https://hjks.jepx.or.jp/ | outages, unit list | run by JEPX, whose terms above ask for the source to be stated; HJKS's own 免責事項・著作権 page has not been checked |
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

The only data files in the repository are small samples used by the tests and
the charts of the JEPX analysis. `tests/fixtures/README.md` gives each
fixture's source and the credit its publisher asks for.

- `tests/fixtures/jma_forecast/`, `tests/fixtures/jma_forecast_xml/`: JMA
  forecasts for the Tokyo office, unedited (出典：気象庁ホームページ)
- `tests/fixtures/occto_area_demand_actuals/`: about a week of OCCTO's daily
  demand actuals (出典：電力広域的運営推進機関)
- `tests/fixtures/power_usage_hokuriku/`: **synthetic** files in the layout of
  Hokuriku's でんき予報 CSV, with invented numbers. The rows written inline in
  the tests for the other operators' formats are invented as well.
- `docs/analysis/jepx/img/`: charts made from JEPX prices and Open-Meteo
  weather, processed by this project. The stage 3 charts, drawn from the
  operators' area supply and demand, are not included.

## License

The code is under the MIT License ([`LICENSE`](LICENSE)). The data is not: see
above.
