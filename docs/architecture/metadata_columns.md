# Metadata Columns

## Purpose

Define the audit columns attached to tables across layers, what each one means, and which earlier
designs were dropped (issue #153, `docs/design/silver-metadata-columns.md`).

## Scope

- Applies to every Bronze, Silver and Gold table.
- Excludes business columns (defined per pipeline) and the Raw layer (files, no tabular metadata).

---

## Audit Columns (all tables)

`build_table_schema()` injects these five into every table from `configuration/iceberg/schema/`. A schema CSV
must not declare them, and every writer must populate all five.

| Column | Type | Nullable | Description |
|---|---|---|---|
| `source_data` | String | No | The raw object (file or snapshot key) the row came from. Bronze dedupes whole files on it |
| `status` | String | No | Processing state. See below |
| `ingestion_time` | Datetime | No | When the writing run executed. Identical for every row of one write |
| `ingestion_date` | Date | No | Date of `ingestion_time`, kept as a column for partitioning |
| `execution_id` | String | No | UUID of the run. An orchestrated run stamps every layer with the id its run log records, so rows join to `metadata.pipeline_run_log` |

`add_metadata()` (Polars) stamps `ingestion_time`, `ingestion_date` and `execution_id`; the writer sets `status`.
A standalone command mints its own `execution_id`, which is right: it is its own one-step run.

## `status` values

| Value | Written by | Meaning |
|---|---|---|
| `new` | every Bronze writer | The row as ingested from Raw |
| `loaded` | the window-replace write (`write_window_replace`), Silver and Gold | The row as produced by a layer build |

Nothing reads `status` to decide what to process, and nothing rewrites it. In particular **Bronze rows stay `new`
forever**: marking them `loaded` after a Silver build would rewrite existing rows of a large append-only table, and
no code would use the result. Whether a Raw snapshot has been taken into Bronze is tracked by the raw ingestion log
(`bronze_status`: `pending` / `processed`); Silver and Gold are rebuilt by window from the layer below, not by
status. `updated` is not a value any writer produces.

---

## Dropped: Silver-only columns and the `loaded` → `updated` transition

Earlier designs added `record_ingestion_time`, `record_updated_time` and `is_deleted` to Silver, with
`new → loaded → updated` transitions and a `WHERE is_deleted = FALSE` convention. They assumed Silver is written
by row-level upsert. It is not, and none of it was ever implemented (no schema CSV or code mentions them):

- PyIceberg's `Table.upsert()` scanned the whole target with a match predicate over every source key and exhausted
  memory once the JEPX area table reached a few million rows. Every Silver and Gold table is written by
  `write_window_replace` instead: delete the affected window, append the rebuilt rows.
- A window is rewritten whole, so a row has no "first written" or "last updated" moment of its own, and a stale row
  inside the window is deleted physically rather than flagged. `record_*` and `is_deleted` would be set the same
  way on every row of every run.
- When a table first received a row is recoverable from the raw ingestion log and the Iceberg snapshot history.

If a future table must be upserted, design its columns then, with a measured write cost; do not revive these.

---

## Deletion policy

Silver and Gold delete their window physically on every write (and `replace_when_empty` clears a window that
legitimately holds no rows, as the events table does). Bronze is append-only and is never deleted by the pipeline;
removing bad Bronze data is a manual step (`replay_strategy.md`). Snapshot history is trimmed separately
(`docs/design/iceberg-maintenance.md`).

## Change detection

Never compare the audit columns: `ingestion_time` and `execution_id` change on every run, so every row would look
changed. Today no code does:

- Most Bronze writers dedupe by `source_data` (whole file or snapshot).
- `area_supply_demand` keeps only new or changed rows with `changed_rows()`, which compares the key and value
  columns only.

If an upsert-style writer is ever added, it compares business columns only, as `changed_rows()` does.
