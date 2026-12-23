# src/pipeline/power_usage

One implementation for every company; the company table is in `power_usage_common.py`. Layer-wide rules are in `../CLAUDE.md`.

**Silver** is the exception to the DuckDB scan: it reads the bronze window with PyIceberg (`scan(row_filter=...)`) and registers the Arrow table, because a date-filtered `iceberg_scan` fetched each file of the window from R2 one request per column (581 for the 583-column bronze) (`docs/design/power-usage-silver-read.md`).
