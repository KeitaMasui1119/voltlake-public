# Commands

Every pipeline command goes through `src/main.py`; `uv run python src/main.py --help` lists
them all. This page holds the catalog setup and per-dataset examples that used to
be in the README. Setup and the quality gates are in [`development.md`](development.md).

## PyIceberg Catalog Config

- `configuration/iceberg/.pyiceberg.yaml` holds only machine-independent
	catalog settings (`type`, `warehouse`). `get_catalog()` adds the rest at
	load time (`common/iceberg/catalog.py`, `build_catalog_properties()`):
	- `uri` -- for a `type: sql` catalog, the SQLite metadata DB, always named after the catalog:
		`dlh_dev` -> `configuration/iceberg/local_catalog/dlh_dev.db` under the repo root.
		**Not in git** since 2026-10-04: it is local state pointing at whichever
		metadata file is current on object storage, and it changes on every run.
		A fresh clone starts without it (`get_catalog()` creates the directory);
		restore it with `restore-catalog` (below).
		The old tracked path `configuration/iceberg/catalog/` is ignored and
		unused -- checking out an older commit writes a stale DB there, which is
		why the live one moved.
	- `s3.endpoint` / `s3.region` -- from `AWS_ENDPOINT_URL` / `AWS_REGION`
- The file is read directly, so `PYICEBERG_HOME` is not needed.

### The production catalog

`dlh_basin` (Basin Catalog, REST) is production and the default of every command.
Opening it needs `BASIN_URI`, `BASIN_WAREHOUSE` and `BASIN_TOKEN` besides the
`AWS_*` variables ([`secrets.md`](secrets.md)); the local token only reads. It
is one catalog for every writer, so nothing is restored before a run or backed
up after it, and the next section does not apply to it. The tables as they were
at the cutover stay readable with `VOLTLAKE_CATALOG=dlh_dev` until the rollback
period ends ([`design/basin-catalog-migration.md`](design/basin-catalog-migration.md)).

### Catalog backup and restore (SQLite catalogs only)

The catalog DB is the only thing that says which metadata file is current, and
losing it fails silently: the next silver write creates an empty table at the
same location and orphan cleanup then treats the old data as orphans.

- **Backup is automatic.** After every successful command that takes
	`--catalog` (and every `manage_iceberg` create/drop), the DB is copied to
	`metadata/catalog_backup/<catalog>/` in the catalog's own warehouse bucket,
	as `<UTC timestamp>.db` plus `latest.db`. A failed backup only logs an
	error; `backup-catalog` takes one by hand.
- **`latest.db` is replaced only from the copy it was restored from.**
	`restore-catalog` writes `latest.db`'s ETag to `<name>.db.latest-etag`
	beside the DB, and every backup replaces `latest.db` only while it still
	has that ETag (a DB with no ETag file may only create `latest.db`). If
	another machine or an Actions run backed up in between, the backup stops
	with `CatalogBackupConflictError` and the command exits non-zero; the
	timestamped copy is still uploaded. To recover, once no catalog-writing
	workflow is running:

	```bash
	uv run python src/main.py restore-catalog --force   # reports BEHIND for what you wrote: expected
	uv run python src/main.py verify-catalog --repair   # repoint those tables, then back up
	```
- **Restore** on a new machine or after losing the DB:

	```bash
	uv run python src/main.py restore-catalog                # latest.db
	uv run python src/main.py restore-catalog --from metadata/catalog_backup/dlh_dev/<ts>.db
	```

	It refuses to replace an existing DB without `--force` (the replaced one is
	kept as `<name>.db.replaced-<ts>`), then verifies the result.
- **Verify** that every table points at the newest metadata on storage. A
	backup can predate the last run, and a restored stale catalog would read --
	and later write on top of -- old snapshots:

	```bash
	uv run python src/main.py verify-catalog            # exit 1 if any table is behind
	uv run python src/main.py verify-catalog --repair   # repoint those tables, then back up
	```

	`--repair` is never automatic: a commit that wrote its metadata file but
	failed before updating the catalog leaves a newer, uncommitted file, so
	check the reported tables first.
- Adding a catalog (e.g. `dlh_prd`) means adding its entry to the YAML; its
	DB file is created on first use and existing DB files are never migrated
	or renamed.

## Orchestrator Commands

All operational commands are exposed from `src/main.py`.

### 1) Bootstrap storage

```bash
uv run python src/main.py bootstrap-storage
```

Optional (specific bucket):

```bash
uv run python src/main.py bootstrap-storage --bucket jp-power-grid-dev
```

### 2) Scrape JEPX to raw

```bash
uv run python src/main.py scrape-jepx --bucket jp-power-grid-dev
```

Optional timestamp (UNIX ms):

```bash
uv run python src/main.py scrape-jepx --bucket jp-power-grid-dev --timestamp-ms 1711929600000
```

### 3) Ingest JEPX raw to bronze

```bash
uv run python src/main.py ingest-jepx-raw-to-bronze --bucket jp-power-grid-dev --use-ingestion-log
```

`--use-ingestion-log` picks the latest snapshot of the current fiscal year, which is what step 2 saved. Without it the command reads the older fixed key under `raw/jepx/spot_summary/`, which only `run-jepx-raw-pipeline` writes.

Optional explicit source object:

```bash
uv run python src/main.py ingest-jepx-raw-to-bronze \
	--bucket jp-power-grid-dev \
	--object-key 'raw/jepx/spot_price/year=2025/ingested_at=<ts>/spot.csv.gz' \
	--source-file-name 'raw/jepx/spot_price/year=2025/ingested_at=<ts>/spot.csv.gz'
```

Pass the same value as `--source-file-name`: every snapshot file is named `spot.csv.gz`, and a name already in bronze is skipped.

JEPX bronze appends only rows that are new or whose values changed since the latest bronze row for the same `delivery_date` and `time_code`; the yearly file is cumulative, so unchanged rows are not repeated. By default a snapshot whose `source_data` already exists is skipped without being read. `--allow-duplicate-source` turns off only that shortcut (rows are still compared, so no duplicates are written).

### 4) Provision silver tables from schema CSV

```bash
uv run python src/main.py provision-silver-tables --catalog dlh_basin
```

Optional schema directory:

```bash
uv run python src/main.py provision-silver-tables \
	--catalog dlh_basin \
	--schema-dir configuration/iceberg/schema/silver
```

### 5) Build the JEPX silver layer

Transform the JEPX bronze table into the base, block and area silver tables.
DuckDB casts and deduplicates the rows, then PyIceberg replaces (overwrites)
the `delivery_date` window covered by the run -- not an upsert -- so
re-running the command is safe:

```bash
uv run python src/main.py ingest-jepx-bronze-to-silver
```

Without `--fiscal-year`, this command rebuilds every fiscal year currently in
bronze. Narrow the run to one year with:

```bash
uv run python src/main.py ingest-jepx-bronze-to-silver --fiscal-year 2026
```

`run-jepx-orchestrator` (the end-to-end pipeline) scopes silver differently:
by default it rebuilds only the fiscal year it just ingested, not every year,
because rebuilding everything on every run made the write cost grow with the
table's full history rather than with new data. Pass
`--silver-all-fiscal-years` there to force a full rebuild across every year,
or `--silver-fiscal-year <year>` to target one explicitly.

Both orchestrators (`run-jepx-orchestrator` and `run-occto-orchestrator`)
verify the silver step's row counts rather than reporting success on
completion alone. A step fails -- and the command exits non-zero -- when no
bronze row reached the staging relation, when every staged row failed
validation, or when the table received a different number of rows than the
staged rows account for. A run whose date column stops parsing is discarded
by the scope filter before validation ever sees it, so without that check it
reported `dropped=0, written=0, status=success` while silver went unwritten.
See `docs/tasks/tasks.md` section 8.4.

#### Backfilling and replaying a range of fiscal years

`backfill-jepx` runs one raw+bronze pass per fiscal year and then rebuilds
silver once for every year:

```bash
uv run python src/main.py backfill-jepx \
	--from-fiscal-year 2005 --to-fiscal-year 2026
```

`--to-fiscal-year` defaults to `--from-fiscal-year`, so a single year needs
only the one flag. Silver runs once at the end rather than per year: a scoped
silver run re-scans the whole bronze table (the fiscal year filter applies to
a cast column, so it cannot be pushed into the Iceberg scan), and one unscoped
pass covers every year for the cost of a single scan. A year that fails is
recorded and the range continues; the command exits non-zero afterwards and
names the years needing attention.

Add `--from-raw` to replay from the raw snapshots already in storage instead
of fetching them again -- the rebuild procedure
`docs/architecture/replay_strategy.md` defines, where raw is the source of
truth. This makes no HTTP request at all, so `--request-delay-seconds`
(default 3, applied between each year's request otherwise) does not apply:

```bash
uv run python src/main.py backfill-jepx \
	--from-fiscal-year 2005 --to-fiscal-year 2026 --from-raw
```

Bronze ingestion still skips a snapshot whose `source_data` is already
present, so replaying into an intact bronze table is a per-year no-op that
leaves only the silver rebuild to do (Silver Corruption Recovery). Clearing
the affected bronze rows first is what makes it re-ingest them (Bronze
Corruption Recovery).

#### Build the other gold tables (dbt)

```bash
uv run python src/main.py run-gold-orchestrator --dataset occto_area_demand
```

Builds a dataset's marts (`src/dbt/voltlake/models/marts/<dataset>/`) from silver
in a throwaway DuckDB file, runs their data tests, and replaces the Iceberg
tables only when everything passed, so a failure leaves the published tables as
they were. Several datasets can be given; one that fails does not stop the
others, and the command then exits 1. A build that would drop more than a tenth
of a table's rows is refused unless `--allow-shrink` is passed. Design:
[`docs/design/gold-dbt.md`](design/gold-dbt.md).

| Dataset | Tables |
|---|---|
| `occto_area_demand` | `gold.occto_area_demand_daily`: demand, peak and minimum per day and area (10 areas) |
| `area_supply_demand` | `gold.area_supply_demand_daily`: demand, supply by source, renewable ratio and curtailment per day and area (8 areas) |
| `power_usage` | `gold.power_usage_daily`: demand, peak forecast error and highest usage rate per day and area (7 areas) |
| `supply_demand_actuals` | `gold.supply_demand_actuals_daily`: demand, peak and minimum per day and area (Tohoku, Chugoku, Shikoku) |
| `occto_unit_generation` | `gold.occto_unit_generation_daily`: output per day and unit; `gold.occto_generation_by_fuel_daily`: its sum per area and fuel |
| `jma_forecast` | `gold.jma_forecast_latest_daily`: the newest forecast per area and day, up to a week ahead |
| `hjks_outages` | `gold.hjks_outage_daily`: capacity out of service per day, area and fuel, up to a year ahead |
| `area_market` | `gold.area_market_daily`: spot price, demand, renewables and outages side by side per day and JEPX area |

#### Build the JEPX gold tables

```bash
uv run python src/main.py ingest-jepx-silver-to-gold
uv run python src/main.py ingest-jepx-silver-to-gold --fiscal-year 2026
```

Builds five tables from the area and base silver tables. Scoping and the
window replace work exactly as they do for silver, so a rerun is safe.

`gold.jepx_spot_price_daily` rolls each delivery date's 48 time codes up to
one row per area: price statistics, the spread against the system price, and
counts of the time codes that split, spiked or sat at the price floor.

`gold.jepx_spot_price_area_spread` aggregates nothing at all: one row per
slot per area carrying the area price, the system price and their gap, plus
an `is_split` flag. It is the pre-joined interval fact a dashboard reads, so
a heatmap over date x time code does not join 3.3M area rows against the base
table on every query, and the split threshold is applied in exactly one
place. Partitioned on `year(delivery_date)` like the silver tables it mirrors.

`gold.jepx_spot_price_period_profile` keeps the time code and collapses the
dates instead, giving the intraday price curve per month, area and day type
(`weekday` / `holiday`, the latter covering Saturdays, Sundays and Japanese
national holidays via `jpholiday`). Month is the finest axis: a caller can
roll months up into seasons or eras, but cannot recover months from a table
that only stored seasons. It stores counts rather than rates so that rollups
stay correct -- `avg_price` rolls up as
`sum(avg_price * observation_count) / sum(observation_count)`, while medians
and percentiles cannot be rolled up at all.

`gold.jepx_spot_price_monthly` is one row per (`delivery_month`, `area_name`),
aggregated from the silver slots rather than rolled up from daily, because the
median and percentiles cannot be combined from daily values. `day_count` shows
a partial month. It stores no year-over-year ratio: compute it from two rows.

`gold.jepx_spot_price_events` has one row per run of consecutive slots at or
above the spike threshold (`SPIKE`) or at or below the price floor (`FLOOR`),
with its start, end, duration, peak and the threshold used. An event never
crosses midnight, so a `--fiscal-year` run and a full rebuild give the same
rows. The table can be empty in a quiet market; a rerun clears events that no
longer exist.

The grain of `daily` is one row per (`delivery_date`, `area_name`). `system_price` is
denormalized onto every area row because averaging it across areas still
returns the system price. The volume columns are deliberately absent: they
are national figures, so repeating them across nine rows would make any SUM
over areas nine times too large. They belong in a national-grain table that
does not exist yet.

`time_code_count` doubles as a completeness check -- Japan has no DST, so
anything other than 48 is a gap. A full rebuild currently produces 70,102
rows rather than 7,800 x 9 because JEPX suspended area trading twice:
Tokyo for 2011-03-15..2011-05-31 after the Great East Japan Earthquake, and
Hokkaido for 2018-09-07..2018-09-26 after the Iburi earthquake blackout.
Those area-days have no silver rows to aggregate.

### 6) Build OCCTO silver layer with Python + DuckDB + PyIceberg

Transform OCCTO bronze unit generation actuals into the silver Iceberg table:

```bash
uv run python src/main.py ingest-occto-bronze-to-silver
```

Optionally scope the run to a target_date or range:

```bash
uv run python src/main.py ingest-occto-bronze-to-silver --target-date 2026-08-07
uv run python src/main.py ingest-occto-bronze-to-silver --from-date 2026-08-01 --to-date 2026-08-07
```

This command reads `bronze.occto_unit_generation_actuals`, unpivots the 48
timeslot columns into one row per unit per 30-minute slot, and writes
`silver.occto_unit_generation_actuals` via a window (`target_date`) replace,
the same DuckDB + PyIceberg approach as JEPX's silver layer (no dbt).

### 7) OCCTO: scrape and raw-to-bronze

`.github/workflows/occto-pipeline.yml` runs `run-occto-orchestrator` every day
at 16:40 JST over the last seven days (OCCTO publishes the previous day at
about 15:30 JST; days already fetched are skipped at raw), restoring and
backing up the catalog like the JEPX job. To catch up a longer range, start
it by hand with dates: `gh workflow run occto-pipeline.yml -f from_date=2026-10-25
-f to_date=2026-11-28`. Design: `docs/design/occto-scheduled-pipeline.md`.

OCCTO requires a 4-step session flow (GET home -> POST disclaimer-agree ->
POST search -> GET downloadCsv), handled internally by the scraper:

```bash
uv run python src/main.py scrape-occto --target-date 2026-08-14
uv run python src/main.py ingest-occto-raw-to-bronze \
	--object-key raw/occto/unit_generation/target_date=2026-08-14/ingested_at=.../file.csv \
	--target-date 2026-08-14
```

`--target-date` defaults to the previous day in Asia/Tokyo (OCCTO publishes
each day's actuals ~15:30 JST the following day). `run-occto-orchestrator`
runs scrape -> bronze -> silver end to end for one day or a range.

### 8) power_usage (でんき予報): Hokkaido / Tokyo / Hokuriku / Chubu / Okinawa / Chugoku / Kansai

The daily snapshot CSV (`juyo_NN_YYYYMMDD.csv`, NN the area number) is a
multi-section report (today/next-day peak-summary blocks, an hourly table, a
5-minute-interval table of demand and solar output). Bronze splits it into 3
tables instead of one wide table, and silver mirrors that 1:1 (unpivoting the
hourly/interval5 tables, casting the rest). These companies publish the same
report, so one implementation serves them all: the company table is
`pipeline/power_usage/power_usage_common.py`, and each company gets the same three commands
(`scrape-power-usage-<area>`, `ingest-power-usage-<area>-raw-to-bronze`,
`ingest-power-usage-<area>-bronze-to-silver`). Chubu's daily files start on
2024-09-23; older days (from 2019-04) come out of its monthly ZIPs
automatically. Hokkaido's daily URL keeps about one day, so any day whose
daily file answers 404 is read from its quarterly ZIP (from 2021-04; the
current quarter's ZIP holds up to yesterday). Tokyo works the same with
monthly ZIPs (from 2022-04); its 5-minute table has one more value per row
(solar as a % of demand), which bronze reads and drops. Kansai's daily files seem to cover recent days only, and its
monthly ZIPs are not wired up. Designs: `docs/design/power-usage-areas.md`,
`docs/design/power-usage-chugoku-kansai.md`.

```bash
uv run python src/main.py scrape-power-usage-hokuriku --target-date 2026-08-14
uv run python src/main.py ingest-power-usage-hokuriku-raw-to-bronze \
	--object-key raw/power_usage/hokuriku/target_date=2026-08-14/ingested_at=.../juyo_05_20260814.csv \
	--target-date 2026-08-14
uv run python src/main.py ingest-power-usage-hokuriku-bronze-to-silver --target-date 2026-08-14
```

`--target-date` defaults to the previous day in Asia/Tokyo -- today's
snapshot is still live/incomplete (a mid-day fetch has empty values for
hours that have not elapsed yet); a date's data is only fully finalized
shortly after midnight JST the following day.

### 9) supply_demand_actuals (需給実績): Tohoku / Chugoku / Shikoku

Unlike Hokuriku, these sources publish one cumulative CSV per calendar
year (growing by a day's rows daily) rather than a per-day file, so the
raw scraper downloads the whole current year and bronze ingestion filters
it down to one `target_date`'s rows. Raw, bronze, and silver are each one
module shared by the three companies
(`source_to_raw_supply_demand_actuals.py`,
`raw_to_bronze_supply_demand_actuals.py`,
`bronze_to_silver_supply_demand_actuals.py`); what differs per company is in
`supply_demand_actuals_common.py`. The commands stay one per company:

```bash
uv run python src/main.py scrape-supply-demand-actuals-tohoku --target-date 2026-08-14
uv run python src/main.py ingest-supply-demand-actuals-raw-to-bronze-tohoku \
	--object-key raw/supply_demand_actuals/tohoku/year=2026/ingested_at=.../juyo_2026_tohoku.csv \
	--target-date 2026-08-14
uv run python src/main.py ingest-supply-demand-actuals-bronze-to-silver-tohoku --target-date 2026-08-14
```

Company-specific commands throughout: `scrape-supply-demand-actuals-
{tohoku,chugoku,shikoku}`, `ingest-supply-demand-actuals-raw-to-bronze-
{tohoku,chugoku,shikoku}`, `ingest-supply-demand-actuals-bronze-to-silver-
{tohoku,chugoku,shikoku}`. Tokyo/TEPCO is not yet implemented -- its
current year's actuals archive is not published live;
only a Hokuriku-style rich snapshot (`juyo-d1-j.csv`) is available for
it, which needs a different extraction approach.

### 10) JMA forecast (気象庁 天気予報)

The forecast API returns only the newest snapshot and keeps no archive, so an
issuance that is not collected is lost for good. Raw collection therefore runs
first and unattended; bronze and silver follow
(`docs/design/jma-forecast.md`).

```bash
# 10 offices, one per power area; a second run skips every unchanged office
uv run python src/main.py scrape-jma-forecast
```

The command exits non-zero if any office failed, after saving the others.
`.github/workflows/jma-forecast.yml` runs it against the dev bucket, dispatched by a Cloudflare Worker every ten minutes
for the hour after each issuance (JMA issues at 05:00 / 11:00 / 17:00 JST; `infra/cloudflare/jma-dispatch/`, issue #178)
and backed up by a sparse `schedule` at :10 and :40 of each issuance hour (GitHub drops many scheduled runs, issue #173), using the
`R2_PRD_ENDPOINT_URL` / `R2_PRD_ACCESS_KEY_ID` / `R2_PRD_SECRET_ACCESS_KEY`
secrets of the `production` GitHub Environment: a token scoped to
`jp-power-grid-dev` only (`docs/secrets.md`). Raw objects are
`raw/jma/forecast/office=<code>/ingested_at=<ts>/forecast.json`.

Bronze flattens each snapshot into one row per value -- block, series, area,
element, time step -- all strings, so an issuance with a different number of
time steps (05:00 vs. 17:00) or a new element adds rows, not columns.

```bash
# once: create the table
uv run --env-file .env python -m setup.manage_iceberg table --name bronze.jma_forecast \
	--csv configuration/iceberg/schema/bronze/jma_forecast/jma_forecast.csv create

# every snapshot the ingestion log still lists as pending, in one append
uv run python src/main.py ingest-jma-forecast-raw-to-bronze
# one snapshot, again (it is skipped by default once its source_data is in bronze)
uv run python src/main.py ingest-jma-forecast-raw-to-bronze \
	--object-key raw/jma/forecast/office=130000/ingested_at=<ts>/forecast.json --allow-duplicate-source
```

It reads every pending snapshot rather than the latest one per office: three
issuances a day each supersede the last, so `is_latest` alone would skip two
of them. Bronze and silver are not scheduled (the catalog DB is local state; see
`docs/architecture/pl_jma_weather_forecast_design.md` §2). They can run during the
scrape windows: the ingestion log is written with a conditional write that
retries on a lost race (issue #210).

Silver pivots bronze into one table per grain, keeping only each power
area's representative forecast area and AMeDAS station, and every issuance
(`report_datetime` is part of each key), so a forecast's revisions stay
comparable:

```bash
uv run python src/main.py provision-silver-tables          # once: creates the 4 tables
uv run python src/main.py ingest-jma-forecast-bronze-to-silver
uv run python src/main.py ingest-jma-forecast-bronze-to-silver --from-date 2026-11-01 --to-date 2026-11-08
```

`area_name` is JEPX's lowercase spelling, so `silver.jma_forecast_daily`
joins `gold.jepx_spot_price_daily` on `area_name` + `forecast_date =
delivery_date` (every area but okinawa, which has no JEPX price).

The three layers also run as one command, which records the run in
`metadata.pipeline_run_log` and exits non-zero if any step failed:

```bash
# fetch the newest issuance, load every pending snapshot, rebuild silver
uv run python src/main.py run-jma-orchestrator
# rebuild a forecast_date window even when nothing new arrived
uv run python src/main.py run-jma-orchestrator --from-date 2026-11-01 --to-date 2026-11-08
# fetch nothing: load what raw holds and rebuild silver (what jma-pipeline.yml runs)
uv run python src/main.py run-jma-orchestrator --from-raw
```

Bronze and silver only run when there is something to do (a snapshot was
pending, or a range was named), so a run that finds nothing new reports three
`skipped` steps. The design is in `docs/architecture/pl_jma_weather_forecast_design.md`.

### 11) area_supply_demand (エリア需給実績): Hokkaido / Tohoku / Tokyo / Chubu / Hokuriku / Kansai / Chugoku / Shikoku

Several companies publish one monthly CSV per area, `eria_jukyu_YYYYMM_NN.csv`
(NN is the area number), with the same columns: the area's demand and its supply
by source (nuclear, thermal by fuel, hydro, solar, wind, pumped storage, battery,
interconnection), in 30-minute slots, in MW. Unlike the Tohoku / Chugoku /
Shikoku files above (hourly, demand only, 10,000 kW) they are richer, and the
tables are separate: `bronze.area_supply_demand_<area>` and
`silver.area_supply_demand_<area>`. One implementation serves every company
(`--area` picks it from `pipeline/area_supply_demand/area_supply_demand_common.py`), so adding a
company is a row in that table, not a new module. Design:
`docs/design/area-supply-demand.md`.

The current month's file grows daily and a month's figures are corrected during
the following month, so a scrape fetches this month and last month and saves only
what changed (Tohoku publishes a month only weeks after it ends, so for Tohoku it
goes back three months; a newest month the site does not have yet is reported as
not published, not as a failure); bronze appends only the rows that are new or whose values differ
(the history of a correction stays), and silver keeps the latest revision per
slot. Every month stays published, so a missed run loses nothing.

```bash
uv run python src/main.py scrape-area-supply-demand --area tokyo            # this and last month
uv run python src/main.py scrape-area-supply-demand --area tokyo --from-month 202410 --to-month 202410
uv run python src/main.py ingest-area-supply-demand-raw-to-bronze --area tokyo
uv run python src/main.py ingest-area-supply-demand-bronze-to-silver --area tokyo

# All three under one run id, recorded in metadata.pipeline_run_log (what the schedule runs)
uv run python src/main.py run-area-supply-demand-orchestrator --area tokyo
```

Scheduled together with supply_demand_actuals by `.github/workflows/supply-demand-pipeline.yml`
(daily, 05:40 JST nominal; design: `docs/design/supply-demand-scheduled-pipeline.md`); run by hand with
the commands above when needed. Create the tables once per company: bronze with
`manage_iceberg` (it has no provisioning command), silver with
`provision-silver-tables`.

```bash
uv run --env-file .env python -m setup.manage_iceberg table \
	--name bronze.area_supply_demand_tokyo \
	--csv configuration/iceberg/schema/bronze/area_supply_demand/area_supply_demand_tokyo.csv create
uv run python src/main.py provision-silver-tables --catalog dlh_basin
```

### 12) HJKS outages (発電情報公開システム 停止情報)

HJKS (`https://hjks.jepx.or.jp/hjks/`) publishes every outage and output
reduction of the power plants, from 2001 on, as one CSV of about 60,000 rows.
The CSV ignores any search condition, so each download is the whole history. A
revision of an outage is a row with a later 最終更新日時, and it usually replaces
the old row, so a version rewritten between two downloads is lost. Raw saves a
gzipped snapshot only when the file changed, bronze (`bronze.hjks_outages`)
appends only rows whose content hash it has not seen, and silver
(`silver.hjks_outages`) keeps **every version a download caught** with
`version_no` and `is_latest_version`, rebuilt whole on each run.
`is_in_latest_snapshot` is true for the rows the newest CSV still lists: filter
on it for what is published now. Source: 日本卸電力取引所 (JEPX); usage terms at `https://www.jepx.jp/disclaimer/`.
Design: `docs/design/hjks-outages.md`.

```bash
uv run python src/main.py scrape-hjks-outages
uv run python src/main.py ingest-hjks-outages-raw-to-bronze
uv run python src/main.py ingest-hjks-outages-bronze-to-silver

# The unit list (523 rows: authorized output and operation dates per unit), same flow
uv run python src/main.py scrape-hjks-units
uv run python src/main.py ingest-hjks-units-raw-to-bronze
uv run python src/main.py ingest-hjks-units-bronze-to-silver

# Each list's three steps under one run id, recorded in metadata.pipeline_run_log
# (what the schedule runs)
uv run python src/main.py run-hjks-orchestrator --list outages
uv run python src/main.py run-hjks-orchestrator --list units
```

The unit list is `bronze.hjks_units` / `silver.hjks_units`. A unit is identified by
plant code, plant name and unit name together (code 45002 is two plants).

Scheduled by `.github/workflows/hjks-pipeline.yml` (daily, 23:40 JST nominal); run by hand with the commands above when needed. The tables are created by the first run of each layer.

### 13) OCCTO area demand actuals (系統情報サービス 需要実績・日別): all ten areas

Source: **電力広域的運営推進機関 系統情報サービス**
(`https://occtonet3.occto.or.jp/public/dfw/RP11/OCCTO/SD/LOGIN_login`). Its
terms let the content be used freely with the source named, and ask that edited
data say so: silver is unpivoted, typed and leaves out the ten-area total. One
CSV holds the hourly demand (MWh) of all ten areas plus their total, so this is
also how Kyushu's demand is collected — Kyushu's own site forbids programmatic
access and is never contacted. The download is a five-request session flow
(two seconds apart), at most 31 days per request; the data goes back to
2024-04-01. Published values may be corrected later, so bronze
(`bronze.occto_area_demand_actuals`, wide, all strings, the daily summaries
too) appends only new or changed rows, and silver
(`silver.occto_area_demand_actuals`: target_date, hour_of_day, area,
demand_mwh) takes the latest. Design: `docs/design/occto-area-demand-actuals.md`.

```bash
uv run python src/main.py scrape-occto-area-demand-actuals          # D-7..D-1 (JST)
uv run python src/main.py scrape-occto-area-demand-actuals --from-date 2026-12-01 --to-date 2026-12-13
uv run python src/main.py ingest-occto-area-demand-actuals-raw-to-bronze
uv run python src/main.py ingest-occto-area-demand-actuals-bronze-to-silver --from-date 2026-12-01 --to-date 2026-12-13

# All three under one run id, recorded in metadata.pipeline_run_log (what the schedule runs)
uv run python src/main.py run-occto-area-demand-actuals-orchestrator   # D-7..D-1 (JST)
```

Scheduled as the third step of `.github/workflows/supply-demand-pipeline.yml`
(daily, 05:40 JST nominal). The tables are created by the first run of each layer.

### 14) The JEPX price forecast, and Open-Meteo's history of forecasts

The price forecast learns from what was forecast 2 to 7 days before each hour
(temperature, solar radiation, wind speed) at one city per area: Sapporo, Tokyo,
Nagoya and Osaka. Weather data by [Open-Meteo.com](https://open-meteo.com/)
(CC BY 4.0), for non-commercial learning.

The service answers with its newest forecast until 24 hours after the moment an
hour's forecast was made, so bronze (`bronze.open_meteo_forecast_leads`: area_name,
lead_days, target_datetime) keeps a value only from then on, and never changes it.
One request is one city and calendar month; a run fetches the months that were
not settled yet when last fetched. The first run asks for everything since
2024-02 (about 140 requests, 40 minutes); a run that stopped goes on from there.
Design: `docs/design/jepx-forecast-daily.md`.

```bash
uv run python src/main.py scrape-open-meteo-forecast-leads
uv run python src/main.py ingest-open-meteo-forecast-leads-raw-to-bronze
uv run python src/main.py run-jepx-price-forecast-orchestrator   # loads the pending history, then forecasts
```

The orchestrator forecasts the system price of the 7 days after the last day
with a price, with the model of stage 4b fitted anew on everything up to that day,
and appends 336 rows to `gold.jepx_price_forecast`. It does so once per origin day
and model version, never replaces a row, and fails after 10:00 JST of the origin
day, because the next day's prices come out around noon. Do not compare these rows
with actual prices before the check of 2027-04-01 is done (the design, 決めたこと 5).

Started by hand with `.github/workflows/jepx-forecast.yml`; it has no schedule.
Its input `weather_only` loads the history and makes no forecast.

### 15) Check silver data (the five basic checks)

`check-silver` runs the five checks of `docs/templates/pipeline.md` section 5.2
(row count, unique key, missing values, freshness, dataset rules) over the
recent days of every registered silver table, and exits 1 when any fails. It
only reads. Registered: power_usage and area_supply_demand; how to add a
dataset is in `docs/templates/silver_checks.md`.

```bash
uv run python src/main.py check-silver
uv run python src/main.py check-silver --dataset area_supply_demand --area tokyo --days 14
```

## Dashboard

A Streamlit app over the gold layer. It reads gold only -- never silver --
which is what `gold.jepx_spot_price_area_spread` exists for.

```bash
PYTHONPATH=src uv run --env-file .env streamlit run src/dashboard/app.py   # http://localhost:8501
```

Two pages. **JEPX スポット価格** has six tabs: one per finding the JEPX gold
tables were built to carry, and what a battery could make of the prices:

| Tab | Source table | Shows |
|---|---|---|
| 価格ヒートマップ | `_area_spread` | delivery date x time code for one fiscal year and area |
| 市場分断 | `_daily` | share of slots that split, per fiscal year and area |
| 日内カーブ | `_period_profile` | intraday price curve, up to three fiscal years overlaid |
| 月次推移 | `_monthly` | monthly mean price with its 5th-95th percentile band, up to three areas |
| 価格イベント | `_events` | SPIKE / FLOOR events per month for one fiscal year and area, plus the event list |
| 蓄電池の収入 | `_area_spread` | mean yen a day a 2-hour battery earns, by month, planned on the last seven days' mean or on yesterday's prices, next to the ceiling (planned on the real prices); `docs/design/dashboard-battery-tab.md` |

**需給と停止** shows what stood behind an area's price (`docs/design/dashboard-power-system.md`).
One area and one fiscal year, chosen at the top, scope the first three tabs:

| Tab | Source table | Shows |
|---|---|---|
| 価格と需給 | `area_market_daily` | mean price, demand, renewable share and outages per day, one panel each |
| 停止出力 | `hjks_outage_daily` | capacity out of service by kind (planned, unplanned, reduced output), up to a year ahead |
| 電源構成 | `area_supply_demand_daily` | each source's output as a share of the month's demand (Kyushu has none) |
| 需要予想の誤差 | `power_usage_daily` | mean absolute error of the day-ahead peak forecast per area and month; only days whose forecast was published the day before (none for Hokkaido) |

Design notes worth knowing before editing the charts:

- The palette is validated, not chosen by eye: three categorical slots
  (`#2a78d6`, `#eb6834`, `#1baf7a`) clear the colourblind and normal-vision
  separation floors on the light surface. Three is the cap -- a fourth series
  is not a generated hue. One slot sits below 3:1 contrast, so every line
  carries a direct label and every chart ships a table view.
- Colour follows the entity, not its rank. Deselecting a year does not
  repaint the others (`charts.assign_series_slots`).
- Measures on different scales get a panel each, never a second y axis: where
  two scales meet is arbitrary, so the chart would show a correlation that is
  only their fit.
- Every heatmap uses one sequential hue. The price ramp clips at the 99th
  percentile because a single 2021-style spike would otherwise flatten every
  ordinary day into the lightest step; the caption states the true peak.
- The app commits to light mode (`.streamlit/config.toml`) rather than
  shipping a dark mode whose colours were never validated.

`queries.py` / `power_queries.py` and `charts.py` / `power_charts.py` in
`src/dashboard/` are free of Streamlit so they can be tested without a server;
`price_page.py` and `power_page.py` are only glue, and `app.py` lists the pages.
`battery_income.py`, also free of Streamlit, feeds the battery tab and takes its
rules from `analysis/jepx/battery.py`, so the page and the analysis agree. The tab
shows no price forecast: those are computed by hand and are not in gold.

## Bronze Table Schema

`configuration/iceberg/schema/{bronze,silver}/` is the source of truth for
every table's columns (`field_id,name,type,is_identifier,required,doc,
partition_transform,source_name,comment`). Each dataset has its own
subfolder (filenames unchanged); `provision-silver-tables` and friends walk
these directories recursively. Examples:

- `configuration/iceberg/schema/bronze/jepx_spot_price/jepx_spot_price.csv`
- `configuration/iceberg/schema/bronze/occto_unit_generation_actuals/occto_unit_generation_actuals.csv`
- `configuration/iceberg/schema/bronze/power_usage_hokuriku/power_usage_hokuriku_{daily_summary,hourly,interval5}.csv`
- `configuration/iceberg/schema/bronze/supply_demand_actuals/supply_demand_actuals_{tokyo,tohoku,chugoku,shikoku}.csv`

Iceberg table creation/evolution (if needed) via the admin CLI:

```bash
uv run python -m setup.manage_iceberg table \
	--name bronze.jepx_spot_price \
	--csv configuration/iceberg/schema/bronze/jepx_spot_price/jepx_spot_price.csv \
	create
```

`--catalog` (default `dlh_basin`) goes before the `table` subcommand; `create`
is idempotent (diffs and evolves an existing table's schema, additive only
-- column removals only warn, never drop).
