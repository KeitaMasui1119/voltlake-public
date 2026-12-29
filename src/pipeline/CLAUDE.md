# src/pipeline

One folder per data source, named after the first segment of its raw keys (`raw/<source>/...`). The file name says the layer: `source_to_raw_*`, `raw_to_bronze_*`, `bronze_to_silver_*`, `silver_to_gold_*`; `*_common.py` holds what a source's layers share. **A source never imports from another source's folder** (`tests/test_pipeline_layout.py`): what two of them need goes in `src/common/`. This file holds the rules of each layer; what is particular to one source is in that folder's `CLAUDE.md` (`jepx`, `jma`, `occto`, `power_usage`).

## Raw

HTTP scraping and raw upload. All scrapers extend `BaseHttpScraper`; only `build_request()` needs to be implemented, plus `prepare()` for scrapers that must establish session state first (OCCTO's disclaimer-agreement flow) before the download request can be built. Every one records its snapshot through `common/raw_ingestion_log.py`'s `append_ingestion_log_entry()`; the six private copies this replaced had drifted, and JEPX's scoped its `is_latest` flip by fiscal year alone, clearing the flag on every other dataset's row for that year.

**Each raw module declares `DATASET_NAME` and `OBJECT_PREFIX` and owns them**: `DATASET_NAME` is what the ingestion log's `dataset` column holds, it is underscore-separated and matches the module and bronze table names, and the bronze module imports it from the raw module rather than repeating it (`occto` and `power_usage` each used to carry a second copy, and JEPX had neither constant — its `"jepx.spot_price"` was the only dotted name in the log). A dataset family with one implementation for several companies (`supply_demand_actuals`, `area_supply_demand`, `power_usage`) takes these names from the company table in its `*_common.py` instead. A source with several independent series under one dataset name (the JMA forecast has one per office) passes `scope_prefix` to `append_ingestion_log_entry()`, or each series' snapshot would clear the others' `is_latest`.

Every scraper's `scrape()` calls `reject_html_body()` on the downloaded body before anything is saved: a site can answer 200 with an HTML page (OCCTO does for an unpublished date), which `raise_for_status()` cannot catch and which would otherwise sit in raw until bronze failed on it (issues #162, #167). The check is in each `scrape()` rather than in `BaseHttpScraper.fetch_response()`, because OCCTO's `prepare()` / search steps fetch HTML pages on purpose; a new scraper must add the call itself. It sniffs only the first bytes, so a CSV cell starting with `<` passes.

## Bronze

Raw → Iceberg table ingestion. The CSV sources decode cp932, cast via schema CSV, and append metadata columns (`source_data`, `status`, `ingestion_time`, `ingestion_date`, `execution_id`). The JMA forecast is the one JSON / XML source and does **not** go through `build_schema_exprs()` — keep that CSV-only.

## Silver

Bronze → Silver, all the same DuckDB-scan-then-PyIceberg-window-replace shape; power_usage is the exception to the DuckDB scan. Shared window-replace/write logic (`write_window_replace`, `ensure_unique_keys`, `column_bound`) lives in `common/iceberg_window_write.py`. The write is a window replace, not an upsert: `upsert()` builds a match predicate over every source key and scans the target with it, which exhausted memory once the JEPX area table reached a few million rows.

## Gold

Silver → Gold in this folder is JEPX only: see `jepx/CLAUDE.md`. Every other dataset's gold is a dbt model under `src/dbt/voltlake/models/marts/<dataset>/`, run and published by `orchestration/pl_gold.py` (`docs/design/gold-dbt.md`).
