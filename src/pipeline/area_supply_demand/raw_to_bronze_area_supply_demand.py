"""Area supply-demand (eria_jukyu) raw-to-bronze ingestion.

A raw snapshot is one whole month of one area. The current month's file grows
daily and a month's figures are corrected during the following month, so
appending every snapshot whole would store the same rows about thirty times.
Instead bronze keeps what changed: a row is appended only when its
(target_date, target_time) is new, or when any value differs from the latest
row bronze already holds for it. The history of a correction stays (each row
carries its ingestion_time) and silver takes the latest row per key.

The file is read by column name, not position: Hokkaido and Chubu added two
columns in 2026 while the others still have the older twenty, and a column a
file lacks is simply null. Values stay strings, as in every bronze table.

Design: docs/design/area-supply-demand.md.
"""

from __future__ import annotations

import io
import logging

import polars as pl
from pyiceberg.table import Table

from common.iceberg.catalog import get_catalog
from common.iceberg.commit_retry import retry_read_then_write
from common.polars_utils import add_metadata
from common.raw_ingestion_log import (
    list_unprocessed_raw_objects,
    mark_raw_objects_processed,
)
from common.revision_diff import rows_changed_since_latest
from common.storage_client import ObjectStorageClient
from pipeline.area_supply_demand.area_supply_demand_common import (
    AREAS,
    KEY_COLUMNS,
    SOURCE_KEY_COLUMNS,
    VALUE_COLUMN_NAMES,
    VALUE_COLUMNS,
    decode_csv,
    normalize_header,
)

logger = logging.getLogger(__name__)

BRONZE_NAMESPACE = "bronze"
HEADER_MARKER = "DATE"  # the column-name row starts with this; a unit row precedes it
_COLUMN_MAP = {**SOURCE_KEY_COLUMNS, **VALUE_COLUMNS}


def parse_month_csv(text: str) -> pl.DataFrame:
    """Read one month's file into the bronze columns, all strings.

    Skips whatever precedes the column-name row (a unit row), reads by column
    name, drops columns bronze has no place for (with a warning, since raw still
    has the file), and fills the columns the file lacks with null. DATE and TIME
    are normalized to ISO and ``HH:MM``, which absorbs the zero padding that
    differs between companies (``2024/10/1`` and ``0:00`` against
    ``2024/10/01`` and ``00:00``).
    """
    lines = text.splitlines()
    start = next(
        (i for i, line in enumerate(lines) if line.startswith(HEADER_MARKER + ",")),
        None,
    )
    if start is None:
        raise ValueError("no column-name row starting with DATE found")
    body = "\n".join(line for line in lines[start:] if line.strip(", "))
    raw = pl.read_csv(io.StringIO(body), infer_schema_length=0)

    renamed: dict[str, str] = {}
    unknown: list[str] = []
    for source in raw.columns:
        target = _COLUMN_MAP.get(normalize_header(source))
        if target is None:
            unknown.append(source)
        else:
            renamed[source] = target
    if unknown:
        logger.warning(
            "Ignoring column(s) bronze has no place for: %s (add them to the "
            "schema CSVs and area_supply_demand_common.VALUE_COLUMNS)",
            ", ".join(unknown),
        )
    frame = raw.select(list(renamed)).rename(renamed)
    for column in (*KEY_COLUMNS, *VALUE_COLUMN_NAMES):
        if column not in frame.columns:
            if column in KEY_COLUMNS:
                raise ValueError(f"the file has no {column} column")
            frame = frame.with_columns(pl.lit(None, dtype=pl.Utf8).alias(column))

    time_parts = pl.col("target_time").str.strip_chars().str.split(":")
    frame = frame.filter(pl.col("target_date").is_not_null()).with_columns(
        pl.col("target_date")
        .str.strip_chars()
        .str.to_date(format="%Y/%m/%d", strict=True)
        .dt.strftime("%Y-%m-%d"),
        (time_parts.list.get(0).str.zfill(2) + ":" + time_parts.list.get(1)).alias(
            "target_time"
        ),
        *(
            pl.when(pl.col(c).str.strip_chars() == "")
            .then(None)
            .otherwise(pl.col(c).str.strip_chars())
            .alias(c)
            for c in VALUE_COLUMN_NAMES
        ),
    )
    return frame.select([*KEY_COLUMNS, *VALUE_COLUMN_NAMES]).unique(
        subset=list(KEY_COLUMNS), keep="last", maintain_order=True
    )


def changed_rows(new: pl.DataFrame, existing: pl.DataFrame) -> pl.DataFrame:
    """The rows of ``new`` that are not already in bronze as they are.

    ``existing`` is what bronze holds for the same dates, any number of
    revisions per key, with ``ingestion_time``. A row of ``new`` is kept when
    its key has no row there, or when any value differs from the latest row of
    that key. Nulls compare equal to nulls.
    """
    return rows_changed_since_latest(
        new, existing, key_columns=KEY_COLUMNS, value_columns=VALUE_COLUMN_NAMES
    )


def _existing_rows(table, new: pl.DataFrame) -> pl.DataFrame:
    """Bronze's rows for the dates ``new`` covers (all revisions)."""
    first = new["target_date"].min()
    last = new["target_date"].max()
    scanned = table.scan(
        row_filter=f"target_date >= '{first}' AND target_date <= '{last}'",
        selected_fields=(*KEY_COLUMNS, *VALUE_COLUMN_NAMES, "ingestion_time"),
    ).to_arrow()
    return pl.from_arrow(scanned)  # pyright: ignore[reportReturnType]


def run_raw_to_bronze_area_supply_demand(
    client: ObjectStorageClient,
    bucket_name: str,
    area: str,
    catalog_name: str,
    object_key: str | None = None,
    execution_id: str | None = None,
) -> int:
    """Load raw snapshots of one area into bronze; return the rows appended.

    With ``object_key``, loads that one snapshot; otherwise every snapshot the
    ingestion log lists as pending for the area, oldest first. Each snapshot is
    compared with bronze as the previous one left it, so two snapshots of the
    same month in one run add only what the second changed. Every snapshot that
    was read is marked processed, whether or not it added rows.
    """
    config = AREAS[area]
    table_identifier = f"{BRONZE_NAMESPACE}.{config.dataset_name}"
    object_keys = (
        [object_key]
        if object_key
        else list_unprocessed_raw_objects(client, bucket_name, config.dataset_name)
    )
    if not object_keys:
        logger.info("No pending %s snapshot", config.dataset_name)
        return 0

    catalog = get_catalog(catalog_name)
    appended = 0
    done: list[str] = []
    try:
        for key in object_keys:
            payload = client.get_object(bucket_name=bucket_name, object_name=key)
            try:
                month = parse_month_csv(decode_csv(payload))
            except ValueError as error:
                raise ValueError(
                    f"Cannot read s3://{bucket_name}/{key}: {error}"
                ) from error
            if month.is_empty():
                logger.warning("No rows in s3://%s/%s", bucket_name, key)
                done.append(key)
                continue

            def ingest(
                table: Table, key: str = key, month: pl.DataFrame = month
            ) -> int:
                # The diff and the append share one fresh table, so a retry
                # after a lost race leaves out rows another writer added
                # (Basin P2b).
                rows = changed_rows(month, _existing_rows(table, month))
                if not rows.is_empty():
                    frame = add_metadata(
                        rows.with_columns(
                            pl.lit(key).alias("source_data"),
                            pl.lit("new").alias("status"),
                        ),
                        execution_id=execution_id,
                    )
                    target_schema = table.schema().as_arrow()
                    table.append(
                        frame.select(target_schema.names).to_arrow().cast(target_schema)
                    )
                logger.info(
                    "Ingested %d of %d rows into %s from %s",
                    rows.height,
                    month.height,
                    table_identifier,
                    key,
                )
                return rows.height

            appended += retry_read_then_write(catalog, table_identifier, ingest)
            done.append(key)
    finally:
        # Even when a later snapshot fails: the ones already appended are done,
        # and the log should say so.
        if done:
            marked = mark_raw_objects_processed(client, bucket_name, done)
            logger.info("Marked %d ingestion log row(s) processed", marked)
    return appended
