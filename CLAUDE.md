# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository. Folder-specific notes live in nested `CLAUDE.md` files, loaded when you work under that folder: `src/cli/`, `src/pipeline/` (the rules of each layer) and its `jepx/`, `jma/`, `occto/` and `power_usage/`, `src/common/`, `src/setup/`, `src/dashboard/`, `configuration/iceberg/`, and `.github/workflows/` (scheduled pipelines and the Cloudflare Worker, with their history).

## Commands

```bash
# Everything CI runs, in one command. Prefer this over the raw tools below --
# noxfile.py holds the flags, so local and CI cannot enforce different things.
uv run nox                      # lint, format check, typecheck, test
uv run nox -s lint              # one session
uv run nox -s fmt               # rewrite instead of check
uv run nox -s test -- -k jepx   # extra pytest args pass through
uv run nox -s integration       # R2 storage checks PR CI skips (weekly in integration.yml); needs R2_*
uv run nox -s audit             # known vulnerabilities in uv.lock + the Worker's npm lockfile (needs network)

# Narrow checks while iterating on specific files
uv run ruff check <changed paths>
uv run pyright

# Pipeline execution: every command goes through src/main.py. `uv run python src/main.py --help`
# lists them all; per-dataset examples are in docs/commands.md.

# Dashboard
PYTHONPATH=src uv run streamlit run src/dashboard/app.py

# JEPX analysis (read-only; not a src/main.py command, so no catalog backup)
PYTHONPATH=src uv run python -m analysis.jepx report --until 2026-12-05   # after `... export`; docs/analysis/jepx/
PYTHONPATH=src uv run --env-file .env python -m analysis.jepx export-supply && PYTHONPATH=src uv run python -m analysis.jepx drivers --until 2026-12-05   # stage 3: price vs area supply and demand; `export-weather` (Open-Meteo, CC BY 4.0) adds stage 3b
PYTHONPATH=src uv run --env-file .env python -m analysis.jepx export-outages && PYTHONPATH=src uv run python -m analysis.jepx outages --until 2026-12-05   # stage 5: do outages move the price
PYTHONPATH=src uv run python -m analysis.jepx export-weather-leads --until 2026-12-05 && PYTHONPATH=src uv run python -m analysis.jepx forecast-weather --until 2026-12-05   # stage 4b: week-ahead forecast with weather forecasts; the download is slow and resumes where it stopped
PYTHONPATH=src uv run python -m analysis.jepx backtest-areas --until 2026-12-05 && PYTHONPATH=src uv run python -m analysis.jepx forecast-areas --until 2026-12-05   # stage 6: the nine area prices and a P10-P90 band; about 5 minutes a series, `--series tokyo ...` runs some of them
PYTHONPATH=src uv run python -m analysis.jepx battery --until 2026-12-05   # stage 7: what the stage 6 forecasts would earn with a battery; after `export` and `backtest-areas`
OMP_NUM_THREADS=2 PYTHONPATH=src uv run --group models python -m analysis.jepx backtest-models --until 2026-12-05 && PYTHONPATH=src uv run python -m analysis.jepx compare-models --until 2026-12-05   # stage 8: compare models and average them; about 3 hours, `--models lasso ...` runs some of them; LightGBM needs libgomp1 from apt
PYTHONPATH=src uv run python -m analysis.epf download && OMP_NUM_THREADS=2 PYTHONPATH=src uv run --group models python -m analysis.epf backtest && PYTHONPATH=src uv run python -m analysis.epf report   # stage 9: stage 8's models on five open European and US markets (docs/analysis/epf/); `--markets NP ...` runs some of them
OMP_NUM_THREADS=1 PYTHONPATH=src uv run python -m analysis.jepx backtest-windows --until 2026-12-05 && PYTHONPATH=src uv run python -m analysis.jepx compare-windows --until 2026-12-05   # stage 10: LASSO relearned daily on short windows, added to stage 8's average; after `backtest-models`; refuses days from 2026-12-06
```

## Git Workflow

Before any work that edits files, create and switch to a feature branch first — never edit files directly on `main`. This applies even to small follow-up changes (doc fixes, one-off scripts, migrations) made later in the same session, not just the first task of a session.

`/ship` (`.claude/skills/ship/SKILL.md`) takes the branch you are on through gates, commit, PR, CI, squash-merge and branch deletion, and stops at the first failure. It never deploys itself: merging a change under `infra/cloudflare/jma-dispatch/` deploys the Worker through `deploy-worker.yml`.

## Architecture

This is a medallion data platform for Japanese power market data. Storage is S3-compatible object storage — Cloudflare R2 for dev since 2026-10-04, RustFS before that — tables are PyIceberg, transforms use Polars and DuckDB. Every write is PyIceberg; dbt builds and tests the gold tables other than JEPX's before they are written.

### Data layers

```
Source → Raw (object storage, s3://jp-power-grid-dev/raw/)
       → Bronze (PyIceberg, Polars cast + metadata)
       → Silver (every dataset: DuckDB transform + PyIceberg window replace)
       → Gold (JEPX: DuckDB aggregate + PyIceberg window replace; the others: dbt build + tests, then PyIceberg whole-table replace)

metadata/ sits beside the layers rather than in them:
  metadata/raw_ingestion_log.parquet  — which file each scrape fetched (one parquet object, rewritten per scrape)
  metadata/catalog_backup/<catalog>/  — backups of a SQLite catalog DB (<UTC ts>.db + latest.db); dlh_dev's is the rollback copy
  metadata.pipeline_run_log           — which run executed which step (Iceberg, append-only)
```

`execution_id` threads a single run through all of it: the orchestrator mints
one, the run log keys its steps by it, and raw/bronze/silver each stamp it on
what they write. A standalone CLI command passes none and gets its own, which
is correct — it is its own one-step run.

Datasets through Raw → Bronze → Silver: JEPX spot price, OCCTO unit generation actuals, power_usage (でんき予報) for Hokkaido / Tokyo / Hokuriku / Chubu / Okinawa / Chugoku / Kansai (the same daily snapshot report, split into 3 bronze/silver tables per company; one implementation, the company table in `pipeline/power_usage/power_usage_common.py`, `docs/design/power-usage-areas.md`), supply_demand_actuals for Tohoku / Chugoku / Shikoku, and the JMA forecast (気象庁, one office per power area, 10 in all: bronze is one long, all-string table, `bronze.jma_forecast`; silver pivots it into `jma_forecast_daily` / `_pop` / `_temp` plus `jma_area_mapping`; `docs/design/jma-forecast.md`). The area supply-demand files (`eria_jukyu_YYYYMM_NN.csv`: 30-minute demand and supply by source, in MW) for Hokkaido, Tohoku, Tokyo, Chubu, Hokuriku, Kansai, Chugoku and Shikoku go Raw → Bronze → Silver as `area_supply_demand_<area>`, one table per company but one implementation (`pipeline/area_supply_demand/area_supply_demand_common.py` holds the company table and the column map; `--area` picks it; `docs/design/area-supply-demand.md`). Bronze keeps only new or changed rows, because a month's figures are corrected the month after, and silver takes the latest revision. HJKS outages (発電情報公開システム, one CSV of the whole outage history; bronze appends only rows whose content hash it has not seen, silver keeps every version a download caught, with `version_no` / `is_latest_version`, and `is_in_latest_snapshot` for the rows the newest CSV still lists; it is rebuilt whole each run) go Raw → Bronze → Silver once a day (`hjks-pipeline.yml`, together with the small unit list `hjks_units`, same flow; a unit is plant code + plant name + unit name, since a plant code can be shared; `pipeline/hjks/hjks_common.py`, `docs/design/hjks-outages.md`). OCCTO's area demand actuals (系統情報サービス 需要実績・日別: hourly MWh of all ten areas plus their total in one CSV, behind a five-request session flow) go Raw → Bronze → Silver as `occto_area_demand_actuals`; it is the Kyushu demand source, because kyuden.co.jp forbids programmatic access and must never be contacted. Bronze keeps the wide file and only new or changed rows; silver is long (target_date, hour_of_day, area, demand_mwh) without the total (`pipeline/occto/occto_area_demand_common.py`, `docs/design/occto-area-demand-actuals.md`). Gold exists for JEPX and, through dbt, for OCCTO area demand and unit generation, area_supply_demand, power_usage, supply_demand_actuals, the JMA forecast and HJKS outages. See `docs/commands.md` for per-dataset command examples and `docs/tasks/tasks.md` for what is still open.

### Cross-cutting rules (detail in the nested CLAUDE.md files)

- **Add a new CLI command by adding a `CommandSpec`, not by editing `src/main.py`.** After any command that took a SQLite `--catalog`, `dispatch()` backs that catalog up, whether the command succeeded, failed or was interrupted; for `dlh_basin` it does nothing.
- **`src/common/` holds dataset-agnostic primitives only; nothing new goes in `utils.py`.** Dataset-specific helpers go in the source's folder, `src/pipeline/<source>/`; a source never imports from another source's folder (`tests/test_pipeline_layout.py`).
- **Every ingestion-log write goes through `update_ingestion_log()`'s conditional-write retry loop**, so a new writer must too.
- **Every scraper's `scrape()` must call `reject_html_body()`** before saving; it is not in `BaseHttpScraper`.
- **Schemas come from `configuration/iceberg/schema/` CSVs.** `build_table_schema()` injects five audit fields (`source_data`, `status`, `ingestion_time`, `ingestion_date`, `execution_id`) into every table: a CSV must not declare them, and a writer must populate all five.
- **Never write a `/workspace` path or a `rustfs` host into code or config** (`tests/test_no_container_literals.py`). The SQLite DBs in `configuration/iceberg/local_catalog/` are local state, not in git.
- **Production is the Basin Catalog `dlh_basin`** (Iceberg REST, on `jp-power-grid-dev`; `docs/design/basin-catalog-migration.md`), the default of every `--catalog`. Opening it needs `BASIN_URI` / `BASIN_WAREHOUSE` / `BASIN_TOKEN`. Get a table's location from `common/iceberg/catalog.table_location()`, never by building `s3://<bucket>/<ns>/<table>`, and never delete a file under `__r2_data_catalog/` directly. `dlh_dev` (SQLite) and its files under `bronze/`, `silver/`, `gold/` are the rollback copy until 30 days after the cutover: never write or maintain them.
- `src/orchestration/pl_<dataset>.py` orchestrators return `list[PipelineStepResult]` and persist them to `metadata.pipeline_run_log`; `record_pipeline_run()` reports rather than raises. Every scheduled pipeline runs through one (HJKS, area supply-demand and OCCTO area demand since 2026-12-28, on `orchestration/recorded_run.RecordedRun`), and passes its run id as `execution_id` to raw, bronze and silver. `scrape-jma-xml` is raw-only and records itself only with `--run-log-catalog <REST catalog>`, which `jma-xml.yml` passes.
- **Gold other than JEPX's is a dbt model** in `src/dbt/voltlake/models/marts/<dataset>/`, plus a schema CSV of the same name under `configuration/iceberg/schema/gold/<dataset>/`. `run-gold-orchestrator --dataset <dataset>` builds and tests it in a throwaway DuckDB file and replaces the whole Iceberg table only if every test passed; dbt itself never writes to Iceberg (`docs/design/gold-dbt.md`). `tests/gold/` checks the numbers on hand-written rows. A mart reads another dbt mart with `ref()` and a Python-built gold table (JEPX) with `source('gold', …)`, as `area_market_daily` does.

### Key design patterns

**Deduplication**: `run_raw_to_bronze_jepx_spot_price` and `run_raw_to_bronze_occto_unit_generation_actuals` check `source_data` column before appending. Pass `--allow-duplicate-source` to override.

**Pipeline entrypoint naming**: every layer module's main entrypoint is `run_<filename>` — `run_source_to_raw_<dataset>`, `run_raw_to_bronze_<dataset>`, `run_bronze_to_silver_<dataset>`, `run_silver_to_gold_<dataset>`. The one exception is `scrape_jepx_to_object_storage`, a separate backfill entrypoint that uploads without the snapshot/manifest logic.

**New dataset**: a further company of a source that has a company table is a row in that table. For a source that publishes one CSV per calendar year (the shape the Tohoku / Chugoku / Shikoku `supply_demand_actuals` share), start from the scaffold -- `uv run python tools/scaffold/new_dataset.py --dataset <snake_case_name> --url-template '<url with {year}>'` -- instead of copying a sibling by hand; it prints the steps it leaves to you (design: `docs/design/dataset-scaffold.md`). It writes raw, bronze, silver, a `cli/commands/<dataset>.py`, both schema CSVs and three test files, never overwrites, and the output names no bucket or catalog: `bucket_name` / `catalog_name` are required arguments and a silver module derives its bronze location with `common/iceberg/catalog.table_location()`. A source keyed by date, or not CSV, is not covered. `tests/test_no_hardcoded_environment_names.py` is a ratchet over the `jp-power-grid` / `dlh_dev` literals already in `src/` (listed per file): a new literal fails it, and so does removing one without lowering its entry. Read the names from `cli.defaults` or derive them from the catalog instead.

**Schema evolution**: `provision_table()` diffs the schema CSV against the existing Iceberg table and adds new columns. It does not drop columns — removals only log a warning.

**Scraper lifecycle**: All scrapers hold an HTTP session. Always call `scraper.close()` or use as a context manager; the handlers in `src/cli/commands/` use `try/finally` for this.

**Fiscal year logic**: JEPX files are keyed by fiscal year (April start). The function `resolve_fiscal_year()` in `pipeline/jepx/jepx_common.py` handles the April boundary.

**Silver scope**: `run-jepx-orchestrator` rebuilds only the fiscal year it just ingested. Scoping every run to the whole table makes its cost grow with accumulated history rather than with new data, so a full rebuild has to be requested with `--silver-all-fiscal-years`.

### Quality gates

`uv run nox` runs what CI runs. The flags live in `noxfile.py` and the CI jobs call the sessions, so the two cannot enforce different things — never re-spell a check inline in `ci.yml`.

**ruff** (`ruff.toml`) selects `E,F,W,I,B,UP,PTH,SIM,RUF,S,C90`. Two deliberate silences, both with the reasoning written next to them:

- `S608` — fires on all 45 silver/gold DuckDB queries, which interpolate Iceberg table/column names from the schema CSVs plus bound literals. The one caller-supplied fragment is a table location (`--bronze-location`, `--area-location`, …), and **every `iceberg_scan('…')` is built by `common/duckdb_utils.iceberg_scan_relation()`**, which refuses anything but a plain `s3://` path before a catalog is opened (issue #175; `tests/test_table_location_validation.py`). Never write `f"iceberg_scan('{…}')"` by hand. **If a query ever takes any other caller-supplied fragment, drop the ignore and annotate the safe sites individually.** Everything else in `S` stays on, including `S602` (shell injection).
- `RUF001` / `RUF003` — fullwidth parentheses and tildes are intentional in Japanese labels and comments.

**Dependency audit** (issue #158): `nox -s audit` runs `uv audit --locked` over **every** dependency group — uv resolves one version per package across all groups, so a vulnerable pin in any of them holds the runtime's copy back too (a since-removed Airflow group once held starlette at 0.48 through FastAPI) — plus `npm audit` for the Worker. It runs in PR CI and nightly against main (`audit.yml`), because an advisory published after a merge would otherwise go unseen until the next dependency change. To clear a finding, `uv lock --upgrade-package <name>` (upgrade the parent when a parent's bound holds it back). A vulnerability with no fixed release goes into `noxfile.py`'s `AUDIT_IGNORE_UNTIL_FIXED` with an issue beside it; it is passed as `--ignore-until-fixed`, never `--ignore`, so it turns red again by itself once a fix ships.

**Coverage**: floor is `--cov-fail-under=91` measured with `--cov-branch`, one point under the 92.2% measured on 2026-12-31 (71 until then). It is a regression catch, not a target: raise it when the measured figure has moved well above it.

**Test markers**: `integration` means the test needs object storage / Iceberg / DuckDB-on-storage; everything else is `unit` by default. PR CI runs `-m "not integration"`; `integration.yml` runs the integration tests weekly (Monday 03:17 JST) against R2 (`R2_*` repository secrets, shared bucket `jp-power-grid-r2-poc`). Those are all R2 storage-path checks. The pipeline itself is exercised end to end by `tests/e2e/`, which is **not** marked `integration`, so PR CI runs it: JEPX source → raw → bronze → silver → gold against an in-process moto S3 server (`moto[server]`, dev group), with only the HTTP download replaced by a canned CSV. The other datasets are covered from the download to silver too, and `test_gold_e2e.py` builds every dbt gold table from hand-written silver rows (issue #120). What a green PR CI cannot see is a source that changed its format and R2-specific behaviour — the weekly run covers that. The e2e fixtures overwrite `AWS_*` with a loopback endpoint and redirect the catalog into `tmp_path`, so they never touch R2 or the real catalog DB.

**PostToolUse hook caveat**: the hook runs `ruff check --fix` after every edit, which strips an import or `# noqa` written before the code that uses it exists. Enable the rule in `ruff.toml` first, then add the annotation.

### Environment variables required at runtime

```
AWS_ENDPOINT_URL       # https://<account>.r2.cloudflarestorage.com (dev)
AWS_ACCESS_KEY_ID
AWS_SECRET_ACCESS_KEY
AWS_REGION             # auto for R2; defaults to us-east-1, which R2 treats as auto
```

These four decide which object storage every client talks to — boto3, DuckDB, PyIceberg and dbt all read them — so switching stores changes `.env`, not code. `.env.example` lists them and every other variable the local tools read. Locally they come from Bitwarden Secrets Manager through `tools/secrets/bws-run.sh <command>` (plain `.env` with `uv run --env-file .env` stays as the fallback) and hold a read-only token; `docs/secrets.md` has the setup and every secret's place, permission and reissue steps.

**Dev data lives on R2** (`jp-power-grid-dev`; `jp-power-grid-r2-poc` is the bucket the weekly R2 integration tests write to; it holds no pipeline data). What R2 does not do shapes the code: no S3 Object Lock and no bucket versioning (both 501 NotImplemented), so prd retention is planned as R2 Bucket Lock rules on the raw snapshot prefixes — and a bucket lock blocks overwrites as well as deletes, so **never rewrite a fixed key under a snapshot prefix** (manifests and the ingestion log are rewritten in place and must stay outside one).

### Scheduled pipelines (detail and history: `.github/workflows/CLAUDE.md`)

- **JMA forecast** (`jma-forecast.yml`): raw only, with a sparse `schedule` as backup; the Cloudflare Worker (`infra/cloudflare/jma-dispatch/`) saves the forecast to R2 itself after each 05:00 / 11:00 / 17:00 JST issuance and dispatches this workflow only when that scrape fell short. The JMA API keeps no archive, so a missed issuance is lost. Bronze/silver is `jma-pipeline.yml`: daily 19:20 JST nominal, `schedule` only; a dropped or late run loses nothing, because raw stays pending until the next one.
- **OCCTO** (`occto-pipeline.yml`): daily 16:40 JST nominal over D-7..D-1, `schedule` only; GitHub started it anywhere from about 3 hours early to 13 hours late (2026-11-29 to 12-05), which the seven-day overlap absorbs.
- **Power usage** (`power-usage-pipeline.yml`): daily 10:10 JST nominal (the first scheduled run, 2026-12-06, started at 17:46 JST), Hokkaido / Tokyo / Hokuriku / Chubu / Chugoku / Kansai over D-7..D-1, raw to gold, `schedule` only (Hokkaido and Tokyo joined 2026-12-18; Hokkaido keeps only about a day at the daily URL, so most of its seven days come from a ZIP; about 20 minutes with six areas), about 10 minutes for the original four (2026-12-07: 9m53s, 2026-12-08: 9m23s; the 2026-12-06 manual runs took Hokuriku + Chubu 5, Chugoku + Kansai 11). Okinawa is left out: its site refuses the Actions runner.
- **JEPX** (`jepx-pipeline.yml`): 13:20 and 21:20 JST, Worker dispatch with a once-a-day `schedule` (21:20 JST) as backup, which runs the pipeline only when no dispatched run succeeded in the last 12 hours; bronze to gold in Actions.
- **Supply and demand** (`supply-demand-pipeline.yml`): daily 05:40 JST nominal, raw to gold, `schedule` only; supply_demand_actuals for Tohoku / Chugoku / Shikoku over D-7..D-1 and area_supply_demand for eight companies (last and this month; Tohoku three months back), then occto_area_demand_actuals for all ten areas over the same D-7..D-1. All stay published, so a dropped run loses nothing.
- **HJKS outages** (`hjks-pipeline.yml`): daily 23:40 JST nominal, raw to gold, `schedule` only; the CSV is the whole history on every download, but the publisher rewrites rows in place, so a dropped run loses the versions rewritten before the next one (the current state catches up). One download of each list per run, a minute apart (a second within about 25 seconds got a 403).
- **JEPX forecast** (`jepx-forecast.yml`): `workflow_dispatch` only, no schedule (the user has not decided on one). Saves Open-Meteo's history of forecasts to raw, in a job outside the shared group because the first run takes about 40 minutes, then `run-jepx-price-forecast-orchestrator` loads the settled values into `bronze.open_meteo_forecast_leads`, forecasts the system price of the 7 days after the last price (the stage 4b model, refitted each run) and appends 336 rows to `gold.jepx_price_forecast`, once per origin day and only before its 10:00 JST. Rows are never replaced; a change of model or inputs raises `MODEL_VERSION`. **No forecast error on delivery days from 2026-12-06 may be computed before the April check** (`docs/design/jepx-forecast-daily.md`).
- **Iceberg maintenance** (`iceberg-maintenance.yml`): Sunday 02:50 JST, `schedule` only; expires snapshots (bronze 30 days, silver and gold 7) and deletes the orphaned data files, silver then gold then bronze. A manual run reports only unless `apply` is ticked (`docs/design/iceberg-maintenance.md`).
- **Every workflow that writes the catalog shares the `dlh-dev-catalog` `concurrency` group** (named for the old catalog), except `jma-xml.yml`, which only appends to the run log; `jepx-forecast.yml` puts only its catalog-writing jobs in it. Basin accepts concurrent writers and a losing commit is retried, but retries run out, and the Iceberg maintenance must not run beside a writer. GitHub keeps only one pending run per group, so a new such workflow must be scheduled clear of the others.
- **Do not run JEPX commands by hand within 30 minutes of 13:20 / 21:20 JST, or catalog-writing commands from 09:40 JST until the power usage run ends, or within 30 minutes of 05:40 JST, 16:40 JST, 19:20 JST or 23:40 JST, or around 02:50 JST on Sundays (Iceberg maintenance).** These times are nominal: `schedule`-only runs start hours off, so before a manual catalog-writing run check `gh run list --status in_progress` and `--status queued` instead of trusting the clock.
- **`restore-catalog`, `backup-catalog` and `verify-catalog` are for SQLite catalogs only** (`dlh_sandbox`, and `dlh_dev` in a rollback) and refuse `dlh_basin`. Never run `basin-migrate.yml` `copy` after the cutover; the code refuses it, because it would replace the new rows with old ones.
- **A Worker change deploys when it reaches `main`** (`deploy-worker.yml`: only for changes under `infra/cloudflare/jma-dispatch/` other than `.md`, tests first, one deploy at a time). The Worker's own secrets stay on Cloudflare; `wrangler secret put` is still by hand.
- **Secrets** (`docs/secrets.md` lists every one, where it lives and how to reissue it): the token that writes to production is `R2_PRD_*`, held only in the GitHub Environments `production` (scheduled pipelines; main only, no reviewers) and `production-admin` (`prd-admin.yml`, `basin-migrate.yml`, `deploy-worker.yml`, and a manual `iceberg-maintenance.yml` with `apply`; main only, each run waits for approval). A job that needs a production secret declares its environment (`tests/test_workflow_environments.py`). Its expiry is the repository variable `R2_PRD_TOKEN_EXPIRES_ON`; the check step fails runs from 14 days before it (issue #169). `BASIN_*` is in both environments as well; no check watches `BASIN_TOKEN`'s own expiry, so the variable must hold the earlier of the two dates. The local `.env` / Bitwarden holds separate read-only tokens, so a local command cannot write to production.

### Where the dev loop runs

The WSL host with uv, and that is the only setup: `uv sync --locked --group dev`, then `uv run nox`. Docker is not used at all. Paths resolve from the repo root (`common/repo_paths.py`) and the storage endpoint from `AWS_ENDPOINT_URL`.

Anything that reads a timestamp is timezone-sensitive: DuckDB stamps its session timezone onto every `TIMESTAMPTZ` it hands to Polars, so `create_duckdb_connection()` pins `SET TimeZone = 'UTC'` and **tests must build their connection through that helper**, never `duckdb.connect()` directly.
