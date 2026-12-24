# src/pipeline/jepx

JEPX spot price, the one source that goes on to gold. Layer-wide rules are in `../CLAUDE.md`.

**Silver**: replaces the affected `delivery_date` window in the base, block and area tables; daily and full-refresh runs share one code path, only `--fiscal-year` differs.

**Gold**: `silver_to_gold_jepx_spot_price.py` joins the area and base silver tables and writes five tables in one run: `jepx_spot_price_daily` (collapse the time codes), `jepx_spot_price_period_profile` (collapse the dates, keeping the intraday curve per month/area/day type), `jepx_spot_price_area_spread` (no aggregation -- the pre-joined interval fact for heatmaps), and the monthly and events tables below. Grain notes: prices are denormalized across areas but volumes are not (they are national, so repeating them would make a SUM over areas nine times too large), and the profile stores counts rather than rates so rollups stay correct. Every frame is key-checked before any table is written.

`jepx_spot_price_monthly` (month × area) is aggregated from the silver slots rather than rolled up from daily, because medians and percentiles do not roll up, and it stores no year-over-year ratio (a fiscal-year run does not scan the previous year); `jepx_spot_price_events` holds one row per run of consecutive spike or price-floor slots, cut at the delivery date so a fiscal-year run and a full rebuild agree, and it is written with `replace_when_empty` over the scanned date range because a sparse table's window can legitimately hold no events. The shared SQL (the area/system join, the price statistics, the thresholds) is in `jepx_gold_sql.py`; the monthly and event builders are in `jepx_gold_monthly_events.py` (`docs/design/jepx-gold-monthly-events.md`).
