"""OCCTO area demand actuals (需要実績・日別) raw-to-bronze ingestion.

A raw snapshot is one download covering a range of days (D-7..D-1 on a
scheduled run). Each day is 24 hourly rows and two daily summaries, every area
plus the ten-area total; bronze keeps all of it, as strings.

OCCTO may correct a published value later, and the scheduled runs overlap by
six days, so appending every snapshot whole would store each day seven times.
Bronze keeps what changed instead: a row is appended only when its
(target_date, time_slot) is new or any value differs from the latest row
bronze holds for it. Silver takes the latest row per key.

The file is read by column name (after NFKC, so the total's full-width
``10`` matches), and a
time slot that is neither hourly nor one of the two known summaries fails the
snapshot: OCCTO may change the CSV without notice, and that should stop the
run rather than load quietly.

Design: docs/design/occto-area-demand-actuals.md.
"""

from __future__ import annotations

import io
import logging

import polars as pl
from pyiceberg.table import Table

from common.iceberg.catalog import get_catalog, provision_table
from common.iceberg.commit_retry import retry_read_then_write
from common.polars_utils import add_metadata
from common.raw_ingestion_log import (
    list_unprocessed_raw_objects,
    mark_raw_objects_processed,
)
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.revision_diff import rows_changed_since_latest
from common.storage_client import ObjectStorageClient
from pipeline.occto.occto_area_demand_common import (
    KEY_COLUMNS,
    SOURCE_COLUMNS,
    VALUE_COLUMN_NAMES,
    decode_csv,
    is_known_slot,
    normalize_text,
)
from pipeline.occto.source_to_raw_occto_area_demand_actuals import DATASET_NAME

logger = logging.getLogger(__name__)

BRONZE_NAMESPACE = "bronze"
TABLE_IDENTIFIER = f"{BRONZE_NAMESPACE}.{DATASET_NAME}"
SOURCE_DATE_FORMAT = "%Y/%m/%d"


def default_schema_path() -> str:
    return str(ICEBERG_SCHEMA_ROOT / "bronze" / DATASET_NAME / f"{DATASET_NAME}.csv")


def _rename_columns(raw: pl.DataFrame) -> pl.DataFrame:
    """Map the source headers to bronze columns; fail on a missing one."""
    renamed: dict[str, str] = {}
    unknown: list[str] = []
    for source in raw.columns:
        target = SOURCE_COLUMNS.get(normalize_text(source))
        if target is None:
            unknown.append(source)
        else:
            renamed[source] = target
    missing = [h for h, c in SOURCE_COLUMNS.items() if c not in renamed.values()]
    if missing:
        raise ValueError(f"the file has no column(s): {', '.join(missing)}")
    if unknown:
        logger.warning(
            "Ignoring column(s) bronze has no place for: %s (the CSV layout may "
            "have changed; see docs/design/occto-area-demand-actuals.md)",
            ", ".join(unknown),
        )
    return raw.select(list(renamed)).rename(renamed)


def parse_demand_csv(text: str) -> pl.DataFrame:
    """Read one download into the bronze columns, all strings.

    ``target_date`` becomes ISO, ``time_slot`` is NFKC-normalized
    (the source's full-width wave dash becomes ``~``: ``00:00~01:00``), and a
    blank value is null.
    """
    body = "\n".join(line for line in text.splitlines() if line.strip(", "))
    raw = pl.read_csv(io.StringIO(body), infer_schema_length=0)
    frame = _rename_columns(raw).filter(pl.col("target_date").is_not_null())
    frame = frame.with_columns(
        pl.col("target_date")
        .str.strip_chars()
        .str.to_date(format=SOURCE_DATE_FORMAT, strict=True)
        .dt.strftime("%Y-%m-%d"),
        pl.col("time_slot").map_elements(normalize_text, return_dtype=pl.Utf8),
        *(
            pl.when(pl.col(c).str.strip_chars() == "")
            .then(None)
            .otherwise(pl.col(c).str.strip_chars())
            .alias(c)
            for c in VALUE_COLUMN_NAMES
        ),
    )
    unknown_slots = sorted(
        {s for s in frame["time_slot"].to_list() if not is_known_slot(s or "")}
    )
    if unknown_slots:
        raise ValueError(f"unknown time slot(s): {', '.join(map(str, unknown_slots))}")
    return frame.select([*KEY_COLUMNS, *VALUE_COLUMN_NAMES]).unique(
        subset=list(KEY_COLUMNS), keep="last", maintain_order=True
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


def _append(table, rows: pl.DataFrame, key: str, execution_id: str | None) -> int:
    frame = add_metadata(
        rows.with_columns(
            pl.lit(key).alias("source_data"), pl.lit("new").alias("status")
        ),
        execution_id=execution_id,
    )
    target_schema = table.schema().as_arrow()
    table.append(frame.select(target_schema.names).to_arrow().cast(target_schema))
    return frame.height


def run_raw_to_bronze_occto_area_demand_actuals(
    client: ObjectStorageClient,
    bucket_name: str,
    catalog_name: str,
    object_key: str | None = None,
    execution_id: str | None = None,
    schema_path: str | None = None,
) -> int:
    """Load raw snapshots into bronze; return the rows appended.

    With ``object_key``, loads that one snapshot; otherwise every snapshot the
    ingestion log lists as pending, oldest first. Each is compared with bronze
    as the previous one left it. Every snapshot that was read is marked
    processed, whether or not it added rows; one that cannot be read stops the
    run and stays pending.
    """
    object_keys = (
        [object_key]
        if object_key
        else list_unprocessed_raw_objects(client, bucket_name, DATASET_NAME)
    )
    if not object_keys:
        logger.info("No pending %s snapshot", DATASET_NAME)
        return 0

    catalog = get_catalog(catalog_name)
    provision_table(catalog, TABLE_IDENTIFIER, schema_path or default_schema_path())
    appended = 0
    done: list[str] = []
    try:
        for key in object_keys:
            payload = client.get_object(bucket_name=bucket_name, object_name=key)
            try:
                parsed = parse_demand_csv(decode_csv(payload))
            except (ValueError, pl.exceptions.PolarsError) as error:
                raise ValueError(
                    f"Cannot read s3://{bucket_name}/{key}: {error}"
                ) from error
            if parsed.is_empty():
                logger.warning("No rows in s3://%s/%s", bucket_name, key)
                done.append(key)
                continue

            def ingest(
                table: Table, key: str = key, parsed: pl.DataFrame = parsed
            ) -> int:
                # The diff and the append share one fresh table, so a retry
                # after a lost race leaves out rows another writer added
                # (Basin P2b).
                rows = rows_changed_since_latest(
                    parsed,
                    _existing_rows(table, parsed),
                    key_columns=KEY_COLUMNS,
                    value_columns=VALUE_COLUMN_NAMES,
                )
                written = (
                    _append(table, rows, key, execution_id)
                    if not rows.is_empty()
                    else 0
                )
                logger.info(
                    "Ingested %d of %d rows into %s from %s",
                    rows.height,
                    parsed.height,
                    TABLE_IDENTIFIER,
                    key,
                )
                return written

            appended += retry_read_then_write(catalog, TABLE_IDENTIFIER, ingest)
            done.append(key)
    finally:
        # Even when a later snapshot fails: the ones already appended are done.
        if done:
            marked = mark_raw_objects_processed(client, bucket_name, done)
            logger.info("Marked %d ingestion log row(s) processed", marked)
    return appended
