# Pipeline Flow

## Purpose

Describe how data moves from external sources to analytics-ready outputs.

## Canonical Stage Flow

Source -> Raw -> Bronze -> Silver -> Gold

## Stage Contracts

## Source -> Raw

### Input

- External provider files or API responses (for example JEPX, OCCTO, utility demand files).

### Output

- Immutable snapshot object in storage.
- Snapshot metadata record.

### Trigger

- Scheduled run or manual replay command.

### Failure Behavior

- No Raw write on acquisition failure.
- Error state recorded in execution log.
- Downstream stages are blocked for the failed snapshot.

## Raw -> Bronze

### Input

- Raw snapshot objects and snapshot metadata.

### Output

- Canonical Bronze records aligned to managed schema.
- Processing metadata (ingestion timestamp, execution identifier, source key).

### Trigger

- Successful Raw snapshot detection.

### Failure Behavior

- No partial commit of invalid batch.
- Failure state recorded against source snapshot.
- Replay is allowed from the same Raw snapshot.

## Bronze -> Silver

### Input

- Canonical Bronze tables.

### Output

- Business-ready Silver datasets and derived domain tables.

### Trigger

- Bronze update completion or orchestrator command.

### Failure Behavior

- Silver outputs for the failed run are not promoted.
- Failure state is logged with step-level context.
- Rebuild can be executed once blocking issue is fixed.

## Silver -> Gold

### Input

- Current Silver tables (and, for a table that joins datasets, other Gold tables).

### Output

- Aggregates for the dashboard and analysis. One row per day and area in most tables.

### How

- JEPX: a DuckDB aggregation written by window replace, then checked by `check-jepx-gold` (`docs/design/jepx-gold.md`).
- The other datasets: dbt builds and tests the tables in a throwaway DuckDB file, and `run-gold-orchestrator` replaces the whole Iceberg table in one commit (`docs/design/gold-dbt.md`).

### Trigger

- A step of its own in the same scheduled workflow, after Silver.

### Failure Behavior

- JEPX: the run fails when a check does not hold after the write.
- The others: nothing is published unless every data test passes. The previous table stays, and the run fails.
- The next run rebuilds the whole history (JEPX: the window), so no repair is needed once the input is right.

## Operational Principles

- Pipeline steps are idempotent per input snapshot.
- Stage boundaries are explicit and logged.
- Retries are managed at step level, not hidden inside transformations. The one exception is the scraper's per-request retry of transient HTTP failures (`docs/design/http-retry.md`).
