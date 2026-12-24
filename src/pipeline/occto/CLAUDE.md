# src/pipeline/occto

Two independent datasets from OCCTO: unit generation actuals and area demand actuals (`*occto_area_demand*`). Layer-wide rules are in `../CLAUDE.md`.

**Raw**: both scrapers establish their session in `prepare()` before the download, and those steps fetch HTML pages on purpose; `reject_html_body()` belongs on the downloaded CSV only.

**Silver**: unit generation unpivots the 48 timeslot columns into one row per unit per 30-minute slot and replaces the affected `target_date` window in a single long table.
