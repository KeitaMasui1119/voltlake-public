# Layers

## Purpose

Define clear responsibilities and boundaries for each medallion layer.

## Scope

- Applies to all ingest pipelines in this repository (for example JEPX, OCCTO, demand forecast).
- Covers responsibility boundaries only.
- Excludes implementation details and tool-level configuration.

## Raw Layer

### Definition - Raw Layer

Raw is an immutable source archive layer.

### Responsibilities - Raw Layer

- Preserve source fidelity from external providers.
- Store source snapshots as received.
- Keep enough metadata to replay downstream processing.

### Allowed Operations - Raw Layer

- Source file acquisition.
- Minimal file normalization required only for storage consistency.
- Metadata capture (for example source name, acquired timestamp, object key).

### Not Responsible For - Raw Layer

- Type conversion.
- Deduplication.
- Business transformations.
- Data quality judgment beyond file integrity checks.

## Bronze Layer

### Definition - Bronze Layer

Bronze is the tabular copy of raw: the source rows in Iceberg, every column still a string, with audit columns added.

### Responsibilities - Bronze Layer

- Keep the source shape and values (all columns are strings in the schema CSVs).
- Normalize column naming.
- Apply deterministic deduplication.
- Run minimal data quality checks needed for safe downstream use.

### Allowed Operations - Bronze Layer

- Parsing and decoding.
- Audit metadata enrichment.

### Not Responsible For - Bronze Layer

- Type conversion.
- Reporting aggregates.
- Business KPI logic.
- Cross-domain semantic modeling.

## Silver Layer

### Definition - Silver Layer

Silver is the typed, deduplicated layer that analysis reads.

### Responsibilities - Silver Layer

- Convert the bronze strings into the types of the schema CSV.
- Apply business rules and domain calculations.
- Stabilize joins and semantic naming for analytical consumption.

### Allowed Operations - Silver Layer

- Type casting and timestamp construction (for example market time slot mapping).
- Domain-specific transformations.

### Not Responsible For - Silver Layer

- Source archival duties.
- Raw fidelity guarantees.
- Reporting aggregates.

## Gold Layer

### Definition - Gold Layer

Gold holds aggregates and pre-joined tables built from silver for a specific use. JEPX's are built in Python; the others by the dbt project `src/dbt/voltlake` (`docs/design/gold-dbt.md`). `gold.area_market_daily` joins four sources: the JEPX gold table with the area demand, area supply-demand and HJKS marts (`supply-demand-pipeline.yml`).

### Responsibilities - Gold Layer

- Aggregate and join silver into reporting-ready tables.
- Verify the result: `check-jepx-gold` after the write for JEPX, dbt data tests before the write for the others.

### Not Responsible For - Gold Layer

- Cleaning or typing source data.

## Datasets by layer

Raw paths are prefixes in the storage bucket. `<...>` marks a part that varies, and each snapshot sits under `ingested_at=<ts>/` unless noted.

| Dataset | Raw | Bronze (`bronze.`) | Silver (`silver.`) | Gold (`gold.`) | Scheduled by |
|---|---|---|---|---|---|
| JEPX spot price | `raw/jepx/spot_price/year=<FY>/` | `jepx_spot_price` | `jepx_spot_price_base`, `_block`, `_area` | `jepx_spot_price_daily`, `_period_profile`, `_monthly`, `_events`, `_area_spread` | `jepx-pipeline.yml` |
| OCCTO unit generation | `raw/occto/unit_generation/target_date=<date>/` | `occto_unit_generation_actuals` | `occto_unit_generation_actuals` | `occto_unit_generation_daily`, `occto_generation_by_fuel_daily` | `occto-pipeline.yml` |
| OCCTO area demand | `raw/occto/area_demand_actuals/target_range=<from>_<to>/` | `occto_area_demand_actuals` | `occto_area_demand_actuals` | `occto_area_demand_daily` | `supply-demand-pipeline.yml` |
| area_supply_demand (8 areas) | `raw/area_supply_demand/<area>/month=<month>/` | `area_supply_demand_<area>` | `area_supply_demand_<area>` | `area_supply_demand_daily` (one table) | `supply-demand-pipeline.yml` |
| supply_demand_actuals (Tohoku, Chugoku, Shikoku) | `raw/supply_demand_actuals/<company>/year=<year>/` | `supply_demand_actuals_<company>` | `supply_demand_actuals_<company>` | `supply_demand_actuals_daily` (one table) | `supply-demand-pipeline.yml` |
| power_usage (7 areas) | `raw/power_usage/<area>/target_date=<date>/` | `power_usage_<area>_daily_summary`, `_hourly`, `_interval5` | same three names | `power_usage_daily` (one table) | `power-usage-pipeline.yml` (Okinawa by hand) |
| HJKS outages | `raw/hjks/outages/` | `hjks_outages` | `hjks_outages` | `hjks_outage_daily` | `hjks-pipeline.yml` |
| HJKS units | `raw/hjks/units/` | `hjks_units` | `hjks_units` | none (read for `hjks_outage_daily`) | `hjks-pipeline.yml` |
| JMA forecast, JSON | `raw/jma/forecast/office=<office>/` | `jma_forecast` | `jma_forecast_daily`, `_pop`, `_temp`, `jma_area_mapping` | `jma_forecast_latest_daily` | raw: Cloudflare Worker, `jma-forecast.yml`; bronze to gold: `jma-pipeline.yml` |
| Open-Meteo history of forecasts | `raw/open_meteo/previous_runs/point=<area>/month=<month>/` | `open_meteo_forecast_leads` | none (the price forecast reads bronze) | none (input of `gold.jepx_price_forecast`) | by hand: `jepx-forecast.yml` |
| JEPX price forecast | `raw/open_meteo/forecast/origin_date=<date>/point=<area>/` (the weather forecast it was made with) | none | none | `jepx_price_forecast` (Python; the model of stage 4b) | by hand: `jepx-forecast.yml` |
| JMA forecast, XML | `raw/jma/forecast_xml/office=<office>/<file>` (no `ingested_at`) | same table as JSON | same tables as JSON | same table as JSON | raw: `jma-xml.yml`; bronze to gold: `jma-pipeline.yml` |

`silver.jma_area_mapping` has no source file: it is built from the office list in the code. `run-jepx-raw-pipeline` is a manual-only older path that overwrites a fixed key, `raw/jepx/spot_summary/spot_summary_<FY>.csv`.

## Cross-Layer Principles

- Data must move forward by contract, not by implicit assumptions.
- Each layer must be independently testable.
- Side effects are isolated to orchestration boundaries.
- Rebuildability is mandatory from upstream source-of-truth layers.

## Source of truth

RawデータをSource of truthにする
BronzeテーブルやSilverテーブルは変換や読み込み処理が入るので、再構築される可能性がある。

## State ownership

Each kind of state has exactly one owner. A layer reads the layer upstream of it and never writes to it.

| State | Owner (writer) | Where it lives | Rewritten in place? |
|---|---|---|---|
| Source snapshots (`ingested_at=<time>/<file>`, `metadata.json`) | Raw scrapers | Object storage, `raw/<dataset>/...` | Never. A fixed key under a snapshot prefix is never rewritten (a bucket lock would block it) |
| Per-source manifests (`manifests/.../latest.json`) | Raw scrapers | Object storage, outside the snapshot prefixes | Yes: the manifest holds the sha256 that decides whether a fetch is skipped |
| Raw ingestion log (`metadata/raw_ingestion_log.parquet`) | Raw scrapers append; bronze marks snapshots processed | Object storage, one parquet | Yes, but only through `update_ingestion_log()`'s conditional write (ETag `If-Match`, re-read and redo on a lost race) |
| Bronze tables | Bronze ingestion | Iceberg, `bronze.*` | Append only. Corrections are appended as new rows and the latest revision wins downstream |
| Silver tables | Silver transforms | Iceberg, `silver.*` | Window replace: the target window is deleted and re-written in one commit |
| Gold tables | Gold aggregation (JEPX), `run-gold-orchestrator` (the dbt marts) | Iceberg, `gold.*` | JEPX: window replace, as Silver. The dbt marts: the whole table is replaced in one commit |
| Run log (`metadata.pipeline_run_log`) | Orchestrators, through `record_pipeline_run()` | Iceberg, append only | Append only |
| Iceberg catalog | Basin Catalog, a service (`dlh_basin`) | Beside the data, under `__r2_data_catalog/` | Yes, one catalog for every writer. A losing commit is retried (`common/iceberg/commit_retry.py`) |

Rules that follow from this:

- **Raw is the only source of truth.** Bronze and Silver (and Gold) are derived and can be dropped and rebuilt (`replay_strategy.md`).
- **Never delete a file under `__r2_data_catalog/` by hand.** The service tracks those files, and removing one directly corrupts the catalog; go through `expire-snapshots` or the catalog. The SQLite catalogs (`dlh_sandbox`, and `dlh_dev` until the rollback period ends) are local state that points at files in storage.
- **A layer is responsible for its own idempotence.** Raw skips an unchanged file by hash, bronze skips what the ingestion log lists as processed (or what it already holds), silver and the JEPX gold tables replace their window, and the dbt marts replace the whole table. Re-running any step with the same input leaves the same result.
- **One step, one writer.** Two writers to the same table or the same log must go through the same conflict-safe path (the conditional write for the log, the catalog backup/restore protocol for the DB).

## Layer Entry / Exit Criteria

A layer may start only when its entry criteria hold, and it is done only when its exit criteria hold. A step that cannot meet one reports `failed` (or `SKIPPED` when there is nothing to do) instead of passing partial output on.

| Layer | Entry criteria | Exit criteria |
|---|---|---|
| Raw | The source is reachable and answers with the expected content | The body is not an HTML error page (`reject_html_body()`). The snapshot, its `metadata.json` and the ingestion log entry are written, and the manifest last. An unchanged file (same sha256) is skipped, not re-saved |
| Bronze | The ingestion log lists a snapshot that is not processed yet (or, for sources that reuse a key, the target date is not in bronze yet). The schema CSV is provisioned | Every column of the schema CSV is written (all strings) and the five audit fields (`source_data`, `status`, `ingestion_time`, `ingestion_date`, `execution_id`) are set. Rows are appended (only new or changed rows where the source is revised later). The snapshot is marked processed. A parse error fails the step; only "nothing unprocessed" is `SKIPPED` |
| Silver | Bronze holds rows for the target window | One row per business key (`ensure_unique_keys()` rejects duplicates). Rows that fail validation are not written and are counted in the log. The window is replaced in one commit, with the audit fields stamped (`status = loaded`) |
| Gold | The silver tables it joins are current for the window | JEPX: the frames are key-checked before any table is written, the window is replaced, and `check-jepx-gold` verifies the result and fails the run when it does not hold. The dbt marts: the data tests run first, and the whole table is replaced only if all of them passed |
| Run | A run has one `execution_id` | Every step's result is in `metadata.pipeline_run_log`, including failed ones. A failed step makes the command exit with 1. A SQLite catalog is backed up after a command that took it as `--catalog`; Basin needs no backup |

The Gold row above is JEPX's. A dbt mart is built and tested before it is written: the table is replaced only if every data test passed, the columns match the schema CSV, the keys are unique, and the row count has not fallen below nine tenths of the published table (`docs/design/gold-dbt.md`).

## Partitioning / Granularity View

| Dataset | Layer | Granularity (1 row =) | Partition | Notes |
|---|---|---|---|---|
| JEPX | Bronze | delivery_date × time_code (the file as published, all strings) | none | |
| JEPX | Silver (`base`, `block`, `area`) | delivery_date × time_code (× area for `area`) | `year(delivery_date)` | One file per fiscal year in practice; a run scoped to one year rewrites one file |
| JEPX | Gold `daily` | delivery_date × area_name | none | |
| JEPX | Gold `period_profile` | profile_month × area_name × day_type × time_code | none | Stores counts, not rates, so rollups stay correct |
| JEPX | Gold `monthly` | delivery_month × area_name | none | Aggregated from silver slots (medians do not roll up from daily); `day_count` marks partial months |
| JEPX | Gold `events` | delivery_date × area_name × event_type × start_time_code (a run of consecutive spike or floor slots) | none | Cut at the delivery date; sparse, so its write window is the scanned date range and it clears an empty window |
| JEPX | Gold `area_spread` | delivery_date × time_code × area_name | `year(delivery_date)` | The pre-joined interval fact; no aggregation |
| Open-Meteo | Bronze | area_name × lead_days × target_datetime (all strings; only values that no longer change) | none | Append-only; a run adds the hours that settled since the last one |
| JEPX price forecast | Gold | origin_date × target_date × time_code × model_version | none | Append-only, 336 rows per origin day, written once and only before 10:00 JST of that day |
| The dbt marts | Gold | target_date × area_name in most; `occto_unit_generation_daily`: target_date × power_plant_code × unit_name; `occto_generation_by_fuel_daily`, `hjks_outage_daily`: target_date × area_name × fuel_type | none | Rebuilt whole from Silver on every run |
| OCCTO | Bronze | power_plant_code × unit_name × target_date (wide, 48 timeslot columns) | none | |
| OCCTO | Silver | power_plant_code × unit_name × target_date × time_code (long, unpivoted) | `day(target_date)` | See below |
| power_usage (per area) | Bronze | one file = 3 rows, one per table `daily_summary` / `hourly` / `interval5` (all strings, 44 / 98 / 578 columns) | none | |
| power_usage (per area) | Silver | `daily_summary`: target_date; `hourly`: × hour_of_day; `interval5`: × slot_index | `year(target_date)` | 1 / 24 / 288 rows per day |
| supply_demand_actuals (per company) | Bronze | target_date × target_time (hourly) | none | |
| supply_demand_actuals (per company) | Silver | target_date × hour_of_day | `year(target_date)` | Unit: 10,000 kW |
| area_supply_demand (per area) | Bronze | target_date × target_time (30 minutes, revisions appended) | none | |
| area_supply_demand (per area) | Silver | target_date × slot_of_day (0-47) | `year(target_date)` | Unit: MW |
| JMA forecast | Bronze | one value: block × series × area × element × time step (long, all strings) | none | |
| JMA forecast | Silver (`daily`, `pop`, `temp`) | area × forecast date (or valid_from for `pop`) × report_datetime | `year(forecast_date)` | Every issuance is kept; `jma_area_mapping` is unpartitioned |
| Pipeline run log | Metadata | run_id × step_seq | `month(logged_date)` | Append only |

Rules the table follows:

- **Bronze is not partitioned.** It is append-only and read by window (`target_date`), and Iceberg's column statistics skip files outside the window. Partition a bronze table only when a measured read needs it.
- **Silver and Gold are partitioned by the column their write window is cut on**, so a replace touches only the partitions inside the window and its cost follows the new data, not the accumulated history. The dbt marts have no partition: they are daily aggregates, small enough to replace whole.
- **The transform follows the volume.** `year` is enough where a year is a few hundred thousand rows or less (JEPX, the hourly and 30-minute tables, daily summaries). OCCTO silver is unpivoted to about 8 million rows a year, so with `year` every daily run would rewrite the whole year's files; `day(target_date)` keeps a daily run to one partition. Details: `docs/design/occto-unit-generation.md`.
- **Do not add the area to the partition** where tables are queried across areas more often than within one; column statistics handle the filter.

The partition spec is declared in the schema CSV (`partition_transform`) and applied when a table is created. See Evolution Policy for changing it afterwards.

## Evolution Policy

The schema CSV under `configuration/iceberg/schema/<layer>/` is the only source of a table's shape. Code does not declare columns, and `build_table_schema()` adds the five audit fields itself, so a CSV must not declare them.

| Change | How it is applied | Notes |
|---|---|---|
| Add a column | Add a row to the schema CSV. `provision_table()` diffs the CSV against the live table on the next write and adds the column as nullable | Old rows read as null. Files written before the column existed need no rewrite. area_supply_demand reads its source by column name, so a column a source adds later (as the eria_jukyu files did in 2026) is picked up once the CSV has it, and files without it read as null |
| Remove or rename a column | Not applied. `provision_table()` only logs a warning for a column that is in the table but not the CSV | Drop or rename by creating a new table (or a new column) and rebuilding from the layer upstream. Never edit a published column's meaning in place |
| Change a column's type | Not applied | Same as above: new column, rebuild, then retire the old one |
| Add a partition field | `evolve-silver-partition-spec` (`evolve_partition_spec()`), a metadata-only change | Existing files stay in the old layout. Re-run the transform over the full history once (for example a silver run with no `--fiscal-year`) to rewrite them. `provision_table()` itself only warns when the spec drifts from the CSV |
| Change the partition transform of an existing field | Not automated | Rebuild the table from the layer upstream |
| New dataset | Add schema CSVs, the layer modules and a `CommandSpec`. A table is created on the first write | `tools/scaffold/new_dataset.py` scaffolds a source that publishes one CSV per calendar year |

Rules for changes:

- **Rebuild, don't patch.** A bronze or silver table that has to change in a way the CSV cannot express is dropped and rebuilt from the layer upstream. Raw is never changed, which is why a rebuild is always possible.
- **Changes flow downstream in order.** Add the column to bronze first, then silver, then gold, so a layer never selects a column the layer upstream does not have yet.
- **A source that changes shape is a failed run, not a silent skip.** A parse error in bronze fails the step. Fix the parser (or the schema CSV), then re-run the affected range.
- **Snapshot history is not a recovery path.** Snapshots are kept per layer as a buffer against a bad run: 7 days for silver and gold, 30 for bronze, which silver is rebuilt from (`expire-snapshots --layer …`; nothing changes unless `--delete` is given). Recovery older than that rebuilds from raw through the layers (`replay_strategy.md`; `docs/design/iceberg-maintenance.md`).
- **Schema CSVs of one dataset's companies or areas stay identical** where the code is shared; tests fail when they drift.
- **Environment names stay out of schema CSVs and modules.** Bucket and catalog names are read from `cli.defaults` or derived from the catalog, so the same CSVs serve any environment (`docs/design/dev-prd-environment-separation.md`, still a draft).
