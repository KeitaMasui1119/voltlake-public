"""power_usage (でんき予報 daily snapshot) source-to-bronze parsing and ingestion.

The source CSV (juyo_NN_YYYYMMDD.csv, the same report for every company in
``pipeline/power_usage/power_usage_common.AREAS``) is a multi-section daily snapshot
report, not a flat 1-row-per-CSV-column file, so
common.polars_utils.build_schema_exprs() cannot be used directly (see
docs/tasks/tasks.md). This module parses the snapshot into three wide rows —
daily_summary / hourly / interval5 — one per split Bronze table of the
company, before casting and appending each. The parser reads blocks by order
and values by position, never by header text, which is why one parser serves
every company (their header wording differs slightly; the layout does not).
"""

from __future__ import annotations

import logging
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import date

import polars as pl
from pyiceberg.catalog import Catalog
from pyiceberg.table import Table

from common.iceberg.catalog import get_catalog
from common.iceberg.commit_retry import retry_commit, retry_read_then_write
from common.iceberg.table_properties import ensure_manifest_merge
from common.polars_utils import add_metadata
from common.raw_ingestion_log import (
    DEFAULT_INGESTION_LOG_KEY,
    mark_raw_object_processed,
    mark_raw_objects_processed,
    resolve_latest_raw_object_by_snapshot_date,
    resolve_latest_raw_objects_by_snapshot_date,
)
from common.raw_object_io import read_object_text
from common.storage_client import ObjectStorageClient
from common.utils import gen_uuid
from pipeline.power_usage.power_usage_common import AREAS, TABLE_NAMES, PowerUsageArea

logging.basicConfig(
    level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s"
)
logger = logging.getLogger(__name__)

INGESTION_LOG_KEY = DEFAULT_INGESTION_LOG_KEY
BRONZE_NAMESPACE = "bronze"


def bronze_tables(config: PowerUsageArea) -> dict[str, str]:
    """Table name (daily_summary / hourly / interval5) -> bronze identifier."""
    return {
        name: config.table_identifier(BRONZE_NAMESPACE, name) for name in TABLE_NAMES
    }


TODAY_BLOCK_SPECS: list[list[str]] = [
    [
        "today_peak_supply_capacity",
        "today_peak_supply_time_range",
        "today_peak_supply_updated_date",
        "today_peak_supply_updated_time",
        "today_peak_supply_reserve_margin_pct",
        "today_peak_supply_usage_rate_pct",
    ],
    [
        "today_forecasted_peak_demand",
        "today_forecasted_peak_time_range",
        "today_forecasted_peak_updated_date",
        "today_forecasted_peak_updated_time",
    ],
    [
        "today_usage_rate_peak_supply_capacity",
        "today_usage_rate_peak_supply_time_range",
        "today_usage_rate_peak_supply_updated_date",
        "today_usage_rate_peak_supply_updated_time",
        "today_usage_rate_peak_supply_reserve_margin_pct",
        "today_usage_rate_peak_supply_usage_rate_pct",
    ],
    [
        "today_usage_rate_peak_forecasted_demand",
        "today_usage_rate_peak_forecasted_time_range",
        "today_usage_rate_peak_forecasted_updated_date",
        "today_usage_rate_peak_forecasted_updated_time",
    ],
]

MAX_USAGE_RATE_FIELDS = ["today_max_usage_rate_pct", "today_max_usage_rate_time_range"]

NEXT_DAY_BLOCK_SPECS: list[list[str]] = [
    [
        "next_day_peak_supply_capacity",
        "next_day_peak_supply_time_range",
        "next_day_peak_supply_updated_date",
        "next_day_peak_supply_updated_time",
        "next_day_peak_supply_reserve_margin_pct",
        "next_day_peak_supply_usage_rate_pct",
    ],
    [
        "next_day_forecasted_peak_demand",
        "next_day_forecasted_peak_time_range",
        "next_day_forecasted_peak_updated_date",
        "next_day_forecasted_peak_updated_time",
    ],
    [
        "next_day_usage_rate_peak_supply_capacity",
        "next_day_usage_rate_peak_supply_time_range",
        "next_day_usage_rate_peak_supply_updated_date",
        "next_day_usage_rate_peak_supply_updated_time",
        "next_day_usage_rate_peak_supply_reserve_margin_pct",
        "next_day_usage_rate_peak_supply_usage_rate_pct",
    ],
    [
        "next_day_usage_rate_peak_forecasted_demand",
        "next_day_usage_rate_peak_forecasted_time_range",
        "next_day_usage_rate_peak_forecasted_updated_date",
        "next_day_usage_rate_peak_forecasted_updated_time",
    ],
]

HOURLY_METRICS = [
    "actual_demand",
    "forecasted_demand",
    "usage_rate_pct",
    "supply_capacity",
]
HOURLY_ROW_COUNT = 24

INTERVAL5_METRICS = ["actual_demand", "solar_generation_actual"]
INTERVAL5_ROW_COUNT = 288
INTERVAL5_STEP_MINUTES = 5

EXPECTED_BLOCK_COUNT = len(TODAY_BLOCK_SPECS) + 1 + 1 + len(NEXT_DAY_BLOCK_SPECS) + 1


@dataclass(frozen=True)
class PowerUsageSnapshotRows:
    """One parsed daily snapshot, split by destination Bronze table."""

    daily_summary: dict[str, str]
    hourly: dict[str, str]
    interval5: dict[str, str]


def _is_blank_line(line: str) -> bool:
    """True for a truly empty line — the normal block separator."""
    return line == ""


def _is_padded_separator_line(line: str) -> bool:
    """True for a line padded to a fixed column width with only empty fields
    (e.g. ',,,,,'). Some file vintages (observed on a handful of 2023 dates)
    pad every row, including separators, to a fixed comma count instead of
    using a truly empty line.

    This is ambiguous on its own — a legitimate data line can also be
    entirely empty values (e.g. a "next day" block fetched before next day's
    figures are published, observed 2025-12-12) — so it is only used as a
    fallback when splitting on true blank lines doesn't yield the expected
    block structure (see parse_snapshot()), never as the primary rule.
    """
    return all(part == "" for part in line.split(","))


def _split_into_blocks(
    lines: list[str], is_separator: Callable[[str], bool]
) -> list[list[str]]:
    """Group lines into separator-delimited blocks, dropping empty blocks.

    Block order (not absolute line numbers) is what parse_snapshot() relies
    on, so this is tolerant of incidental blank-line-count drift between
    file vintages.
    """
    blocks: list[list[str]] = []
    current: list[str] = []
    for line in lines:
        if is_separator(line):
            if current:
                blocks.append(current)
                current = []
            continue
        current.append(line)
    if current:
        blocks.append(current)
    return blocks


def _take_expected_values(
    values: list[str], expected_count: int, context: str
) -> list[str]:
    """Return the first `expected_count` values, tolerating trailing empty
    padding fields beyond that count (see _is_separator_line); raises if
    there are too few values, or if an excess trailing value is non-empty.
    """
    if len(values) < expected_count:
        raise ValueError(
            f"Expected at least {expected_count} values, got {len(values)}: {context!r}"
        )
    extra = values[expected_count:]
    if any(v != "" for v in extra):
        raise ValueError(
            f"Expected {expected_count} values, got non-empty extras {extra!r}: "
            f"{context!r}"
        )
    return values[:expected_count]


def _parse_simple_block(block: list[str], field_names: list[str]) -> dict[str, str]:
    """A header line + one data line; zip data values to field_names by position."""
    if len(block) != 2:
        raise ValueError(
            f"Expected a 2-line block (header + data), got {len(block)} lines: "
            f"{block!r}"
        )
    values = _take_expected_values(block[1].split(","), len(field_names), block[1])
    return dict(zip(field_names, values, strict=True))


def _parse_table_block(
    block: list[str],
    row_count: int,
    metrics: list[str],
    field_name_for: Callable[[int, str], str],
    ignored_columns: int = 0,
) -> dict[str, str]:
    """A table block is a header line + `row_count` data rows (DATE,TIME,<metrics>).

    Metric values are extracted by position, not by header text — the hourly
    table's supply-capacity column label is known to drift between file
    vintages (供給力(万kW) vs 供給力想定値(万kW)).
    """
    data_lines = block[1:]
    if len(data_lines) != row_count:
        raise ValueError(
            f"Expected {row_count} data rows, got {len(data_lines)}: {block!r}"
        )

    result: dict[str, str] = {}
    for row_index, line in enumerate(data_lines):
        values = line.split(",")
        # skip DATE,TIME; the ignored columns must be there, then are dropped
        metric_values = _take_expected_values(
            values[2:], len(metrics) + ignored_columns, line
        )[: len(metrics)]
        for metric, value in zip(metrics, metric_values, strict=True):
            result[field_name_for(row_index, metric)] = value
    return result


def _hourly_field_name(row_index: int, metric: str) -> str:
    return f"hourly_{row_index:02d}_00_{metric}"


def _interval5_field_name(row_index: int, metric: str) -> str:
    total_minutes = row_index * INTERVAL5_STEP_MINUTES
    hour, minute = divmod(total_minutes, 60)
    return f"interval5_{hour:02d}_{minute:02d}_{metric}"


def _assemble_snapshot(
    blocks: list[list[str]],
    file_updated_at: str,
    target_date: date,
    interval5_ignored_columns: int = 0,
) -> PowerUsageSnapshotRows:
    if len(blocks) != EXPECTED_BLOCK_COUNT:
        raise ValueError(f"Expected {EXPECTED_BLOCK_COUNT} blocks, got {len(blocks)}")

    block_iter = iter(blocks)
    daily_summary: dict[str, str] = {}

    for field_names in TODAY_BLOCK_SPECS:
        daily_summary.update(_parse_simple_block(next(block_iter), field_names))

    hourly = _parse_table_block(
        next(block_iter), HOURLY_ROW_COUNT, HOURLY_METRICS, _hourly_field_name
    )

    daily_summary.update(_parse_simple_block(next(block_iter), MAX_USAGE_RATE_FIELDS))

    for field_names in NEXT_DAY_BLOCK_SPECS:
        daily_summary.update(_parse_simple_block(next(block_iter), field_names))

    interval5 = _parse_table_block(
        next(block_iter),
        INTERVAL5_ROW_COUNT,
        INTERVAL5_METRICS,
        _interval5_field_name,
        ignored_columns=interval5_ignored_columns,
    )

    keys = {"target_date": target_date.isoformat(), "file_updated_at": file_updated_at}
    return PowerUsageSnapshotRows(
        daily_summary={**keys, **daily_summary},
        hourly={**keys, **hourly},
        interval5={**keys, **interval5},
    )


def parse_snapshot(
    text: str, target_date: date, *, interval5_ignored_columns: int = 0
) -> PowerUsageSnapshotRows:
    """Parse one juyo_05_YYYYMMDD.csv snapshot into three wide rows.

    Fixed block order: 4 "today" summary blocks, an hourly table (24 rows), a
    max-usage-rate block, 4 "next day" summary blocks, and a 5-minute-interval
    table (288 rows), each separated by a blank line.

    Blocks are normally separated by a truly empty line, which is tried
    first. A handful of file vintages instead pad every row — including
    separators — to a fixed comma count (',,,,,' instead of ''); if blank-line
    splitting doesn't yield the expected block structure, padded-separator
    splitting is tried as a fallback. Padded splitting isn't used as the
    primary rule because it's ambiguous with a legitimate all-empty-values
    data line (e.g. a "next day" block fetched before next day's figures are
    published).

    ``interval5_ignored_columns`` is the number of values a company puts after
    demand and solar output in each 5-minute row that are not kept (Tokyo: 1).
    They must be present; any other extra value is still an error.
    """
    lines = text.splitlines()
    if not lines:
        raise ValueError("Empty snapshot text")

    file_updated_at = lines[0]
    body_lines = lines[1:]

    try:
        blocks = _split_into_blocks(body_lines, is_separator=_is_blank_line)
        return _assemble_snapshot(
            blocks, file_updated_at, target_date, interval5_ignored_columns
        )
    except ValueError:
        blocks = _split_into_blocks(body_lines, is_separator=_is_padded_separator_line)
        return _assemble_snapshot(
            blocks, file_updated_at, target_date, interval5_ignored_columns
        )


def _resolve_effective_source_file_name(
    object_key: str, source_file_name: str | None
) -> str:
    """Resolve the value to store in source_data for dedup/versioning.

    Defaults to the full snapshot object key (including its ingested_at=
    component), not just the trailing file name segment. A company republishes
    the same target_date's file multiple times per day as the snapshot
    updates, and the file name alone (juyo_05_YYYYMMDD.csv) is identical
    across those revisions, so using it as source_data would make a revision
    look like an already-ingested duplicate and silently skip it.
    """
    return source_file_name or object_key


def resolve_raw_object_from_ingestion_log(
    client: ObjectStorageClient,
    bucket_name: str,
    target_date: date,
    require_unprocessed: bool = True,
    *,
    dataset: str,
) -> tuple[str, str]:
    """Resolve latest raw snapshot object key from ingestion log metadata."""
    object_key = resolve_latest_raw_object_by_snapshot_date(
        client=client,
        bucket_name=bucket_name,
        dataset=dataset,
        snapshot_date=target_date.isoformat(),
        require_unprocessed=require_unprocessed,
        log_key=INGESTION_LOG_KEY,
    )
    return object_key, object_key


def mark_ingestion_log_processed(
    client: ObjectStorageClient,
    bucket_name: str,
    object_key: str,
    processed_at=None,
) -> bool:
    """Mark one raw snapshot as processed in the ingestion log."""
    updated = mark_raw_object_processed(
        client=client,
        bucket_name=bucket_name,
        object_key=object_key,
        processed_at=processed_at,
        log_key=INGESTION_LOG_KEY,
    )
    if updated:
        logger.info("Updated ingestion log status to processed for %s", object_key)
    else:
        logger.warning(
            "Skipping ingestion-log update because target row was not found: %s",
            object_key,
        )
    return updated


@dataclass(frozen=True)
class RawSnapshot:
    """One day's raw report and the source_data its rows are stored under."""

    target_date: date
    object_key: str
    source_file_name: str


@dataclass(frozen=True)
class PowerUsageRangeResult:
    """Rows appended per table, and the days whose snapshots were read."""

    row_counts: dict[str, int]
    target_dates: list[date]


def run_raw_to_bronze_power_usage(
    client: ObjectStorageClient,
    bucket_name: str,
    object_key: str | None,
    source_file_name: str | None,
    catalog_name: str,
    skip_if_exists: bool = True,
    target_date: date | None = None,
    use_ingestion_log: bool = False,
    require_unprocessed: bool = True,
    update_ingestion_log_status: bool = True,
    execution_id: str | None = None,
    *,
    area: str,
) -> dict[str, int]:
    """Ingest one power_usage raw snapshot of ``area`` into its 3 Bronze tables.

    Each table takes the snapshot only if it does not hold it yet, so running a
    day again completes a day that an earlier run left in only some of them,
    also when the ingestion log already says processed (leave
    ``require_unprocessed`` off for that).
    """
    config = AREAS[area]

    if use_ingestion_log and object_key is None:
        if target_date is None:
            raise ValueError(
                "target_date is required when use_ingestion_log is enabled"
            )
        object_key, source_file_name = resolve_raw_object_from_ingestion_log(
            client=client,
            bucket_name=bucket_name,
            target_date=target_date,
            require_unprocessed=require_unprocessed,
            dataset=config.dataset_name,
        )

    if object_key is None:
        raise ValueError("object_key is required")
    if target_date is None:
        raise ValueError("target_date is required")

    snapshot = RawSnapshot(
        target_date=target_date,
        object_key=object_key,
        source_file_name=_resolve_effective_source_file_name(
            object_key, source_file_name
        ),
    )
    row_counts = _ingest_snapshots(
        client,
        bucket_name,
        catalog_name,
        config,
        [snapshot],
        skip_if_exists=skip_if_exists,
        execution_id=execution_id,
    )

    if use_ingestion_log and update_ingestion_log_status:
        mark_ingestion_log_processed(
            client=client, bucket_name=bucket_name, object_key=object_key
        )

    return row_counts


def run_raw_to_bronze_power_usage_range(
    client: ObjectStorageClient,
    bucket_name: str,
    catalog_name: str,
    from_date: date,
    to_date: date,
    skip_if_exists: bool = True,
    require_unprocessed: bool = True,
    execution_id: str | None = None,
    *,
    area: str,
) -> PowerUsageRangeResult:
    """Ingest the latest snapshot of every day in the range, one commit per table.

    One commit per day gave each table as many snapshots, files and manifests
    as days (docs/design/power-usage-bronze-range-commit.md). Every report is
    read and parsed before anything is written, so a report that does not parse
    leaves the tables and the log as they were. The log is marked once, after
    all three tables; a run that dies earlier is completed by running it again.

    Raises NoSnapshotFoundError when the log lists no snapshot for the range.
    """
    config = AREAS[area]
    keys_by_day = resolve_latest_raw_objects_by_snapshot_date(
        client=client,
        bucket_name=bucket_name,
        dataset=config.dataset_name,
        from_date=from_date.isoformat(),
        to_date=to_date.isoformat(),
        require_unprocessed=require_unprocessed,
        log_key=INGESTION_LOG_KEY,
    )
    snapshots = [
        RawSnapshot(date.fromisoformat(day), object_key, object_key)
        for day, object_key in keys_by_day.items()
    ]
    row_counts = _ingest_snapshots(
        client,
        bucket_name,
        catalog_name,
        config,
        snapshots,
        skip_if_exists=skip_if_exists,
        execution_id=execution_id,
    )
    marked = mark_raw_objects_processed(
        client, bucket_name, list(keys_by_day.values()), log_key=INGESTION_LOG_KEY
    )
    logger.info("Marked %d ingestion log row(s) processed", marked)
    return PowerUsageRangeResult(
        row_counts=row_counts,
        target_dates=[snapshot.target_date for snapshot in snapshots],
    )


def _ingest_snapshots(
    client: ObjectStorageClient,
    bucket_name: str,
    catalog_name: str,
    config: PowerUsageArea,
    snapshots: Sequence[RawSnapshot],
    *,
    skip_if_exists: bool,
    execution_id: str | None,
) -> dict[str, int]:
    """Parse every snapshot, then append them to each of the three tables.

    The three appends are separate commits, so a failure in between leaves the
    tables out of step until the next run (docs/architecture/data_model.md 3.1).
    That is why each table decides for itself what it is missing: letting
    daily_summary decide for all three made such a gap permanent.
    """
    # Resolved once for all three tables, so the three parts of one run can be
    # lined up afterwards.
    execution_id = execution_id or gen_uuid()
    frames = _frames_by_table(client, bucket_name, config, snapshots, execution_id)

    catalog = get_catalog(catalog_name)
    append = _append_missing if skip_if_exists else _append_all
    row_counts: dict[str, int] = {}
    for name, table_id in bronze_tables(config).items():
        row_counts[name] = append(catalog, table_id, frames[name])
        logger.info(
            "Ingested %d of %d row(s) into %s (%s..%s)",
            row_counts[name],
            len(snapshots),
            table_id,
            min(snapshot.target_date for snapshot in snapshots),
            max(snapshot.target_date for snapshot in snapshots),
        )
    return row_counts


def _frames_by_table(
    client: ObjectStorageClient,
    bucket_name: str,
    config: PowerUsageArea,
    snapshots: Sequence[RawSnapshot],
    execution_id: str,
) -> dict[str, pl.DataFrame]:
    """One stamped row per snapshot for each of the three tables."""
    parsed = [
        _read_snapshot(client, bucket_name, config, snapshot) for snapshot in snapshots
    ]
    sources = pl.Series(
        "source_data", [snapshot.source_file_name for snapshot in snapshots]
    )
    rows_by_table = {
        "daily_summary": [rows.daily_summary for rows in parsed],
        "hourly": [rows.hourly for rows in parsed],
        "interval5": [rows.interval5 for rows in parsed],
    }
    return {
        name: add_metadata(
            # Every parsed value is text; infer nothing from the first rows.
            pl.DataFrame(rows, schema=dict.fromkeys(rows[0], pl.Utf8)).with_columns(
                sources, pl.lit("new").alias("status")
            ),
            execution_id=execution_id,
        )
        for name, rows in rows_by_table.items()
    }


def _read_snapshot(
    client: ObjectStorageClient,
    bucket_name: str,
    config: PowerUsageArea,
    snapshot: RawSnapshot,
) -> PowerUsageSnapshotRows:
    logger.info("Reading s3://%s/%s", bucket_name, snapshot.object_key)
    try:
        text = read_object_text(
            client=client,
            bucket_name=bucket_name,
            object_key=snapshot.object_key,
            encoding="cp932",
        )
        return parse_snapshot(
            text,
            snapshot.target_date,
            interval5_ignored_columns=config.interval5_ignored_columns,
        )
    except ValueError as error:
        raise ValueError(
            f"Cannot read s3://{bucket_name}/{snapshot.object_key}: {error}"
        ) from error


def _append_missing(catalog: Catalog, table_id: str, frame: pl.DataFrame) -> int:
    """Append the rows whose source_data the table does not hold yet."""

    def ingest(table: Table) -> int:
        # The check and the append share one fresh table: a retry after a lost
        # race sees what the other writer ingested (Basin P2b).
        missing = frame.filter(
            ~pl.col("source_data").is_in(_stored_sources(table, frame))
        )
        if not missing.is_empty():
            _append(table, missing)
        return missing.height

    return retry_read_then_write(catalog, table_id, ingest)


def _append_all(catalog: Catalog, table_id: str, frame: pl.DataFrame) -> int:
    """Append every row unchecked (``allow_duplicate_source``)."""
    retry_commit(
        lambda: _append(catalog.load_table(table_id), frame),
        what=table_id,
    )
    return frame.height


def _stored_sources(table: Table, frame: pl.DataFrame) -> list[str]:
    """source_data of the table's rows for the days ``frame`` covers.

    Bounded by target_date because source_data cannot skip a file: Iceberg keeps
    the first 16 characters of a string bound, and every key starts with the
    same 16 (``raw/power_usage/``), so a filter on it alone opened every file.
    """
    days = frame["target_date"]
    rows = table.scan(
        row_filter=(f"target_date >= '{days.min()}' and target_date <= '{days.max()}'"),
        selected_fields=("source_data",),
    ).to_arrow()
    return rows["source_data"].to_pylist()


def _append(table: Table, frame: pl.DataFrame) -> None:
    ensure_manifest_merge(table).append(
        frame.to_arrow().cast(table.schema().as_arrow())
    )
