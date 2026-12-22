"""HJKS outage list: raw-to-bronze ingestion.

Every raw snapshot is the whole outage history, so appending each one whole
would store the same sixty thousand rows again and again. Bronze keeps the rows
it has not seen: a row is appended only when its ``row_hash`` (a hash of the
fifteen published values) is not already in the table. A revision of an outage
is a row with a new 最終更新日時, so it has a new hash and is appended; nothing
already in bronze is ever changed or removed.

Values stay strings, as in every bronze table; silver gives them types.

Design: docs/design/hjks-outages.md (issue #205).
"""

from __future__ import annotations

import gzip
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
from common.storage_client import ObjectStorageClient
from pipeline.hjks_common import OUTAGES_LAYOUT, CsvLayout, decode_csv, parse_csv
from pipeline.raw.source_to_raw_hjks_outages import DATASET_NAME

logger = logging.getLogger(__name__)

BRONZE_NAMESPACE = "bronze"
TABLE_IDENTIFIER = f"{BRONZE_NAMESPACE}.{DATASET_NAME}"
DEFAULT_SCHEMA_PATH = str(
    ICEBERG_SCHEMA_ROOT / "bronze" / "hjks_outages" / "hjks_outages.csv"
)


def unseen_rows(frame: pl.DataFrame, known_hashes: set[str]) -> pl.DataFrame:
    """The rows of ``frame`` whose content bronze does not hold yet."""
    if not known_hashes:
        return frame
    return frame.filter(~pl.col("row_hash").is_in(list(known_hashes)))


def _known_hashes(table) -> set[str]:
    """Every ``row_hash`` bronze holds. Reads that one column only."""
    scanned = table.scan(selected_fields=("row_hash",)).to_arrow()
    return set(scanned.column("row_hash").to_pylist())


class _KnownHashes:
    """Bronze's row hashes, read once and kept while only this run writes.

    Reading them again for every snapshot would scan the whole column each
    time; but once another writer has committed, the set is stale, so it is
    read again whenever the table is not at the snapshot this run last wrote.
    """

    def __init__(self) -> None:
        self._at: int | None = None
        self._hashes: set[str] = set()

    @staticmethod
    def _snapshot_id(table: Table) -> int | None:
        current = table.current_snapshot()
        return current.snapshot_id if current else None

    def of(self, table: Table) -> set[str]:
        at = self._snapshot_id(table)
        if self._at is None or at != self._at:
            self._hashes = _known_hashes(table)
            self._at = at
        return self._hashes

    def appended(self, table: Table, hashes: list[str]) -> None:
        self._hashes.update(hashes)
        self._at = self._snapshot_id(table)


def _read_snapshot(
    client: ObjectStorageClient, bucket_name: str, key: str, layout: CsvLayout
) -> pl.DataFrame:
    payload = client.get_object(bucket_name=bucket_name, object_name=key)
    try:
        return parse_csv(decode_csv(gzip.decompress(payload)), layout)
    except (ValueError, OSError) as error:
        raise ValueError(f"Cannot read s3://{bucket_name}/{key}: {error}") from error


def run_source_to_bronze_hjks(
    client: ObjectStorageClient,
    bucket_name: str,
    catalog_name: str,
    *,
    dataset: str,
    table_identifier: str,
    schema_path: str,
    layout: CsvLayout,
    object_key: str | None = None,
    execution_id: str | None = None,
) -> int:
    """Load raw snapshots of one HJKS CSV into bronze; return the rows appended.

    With ``object_key``, loads that one snapshot; otherwise every snapshot the
    ingestion log lists as pending, oldest first. Each snapshot is compared with
    bronze as the previous one left it. Every snapshot that was read is marked
    processed, whether or not it added rows.
    """
    object_keys = (
        [object_key]
        if object_key
        else list_unprocessed_raw_objects(client, bucket_name, dataset)
    )
    if not object_keys:
        logger.info("No pending %s snapshot", dataset)
        return 0

    catalog = get_catalog(catalog_name)
    provision_table(catalog, table_identifier, schema_path)
    known = _KnownHashes()

    appended = 0
    done: list[str] = []
    try:
        for key in object_keys:
            snapshot = _read_snapshot(client, bucket_name, key, layout)

            def ingest(
                table: Table, key: str = key, snapshot: pl.DataFrame = snapshot
            ) -> int:
                # The hashes and the append share one fresh table, so a retry
                # after a lost race skips rows another writer added (Basin P2b).
                rows = unseen_rows(snapshot, known.of(table))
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
                    known.appended(table, rows["row_hash"].to_list())
                logger.info(
                    "Ingested %d of %d rows into %s from %s",
                    rows.height,
                    snapshot.height,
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


def run_source_to_bronze_hjks_outages(
    client: ObjectStorageClient,
    bucket_name: str,
    catalog_name: str,
    object_key: str | None = None,
    execution_id: str | None = None,
    schema_path: str = DEFAULT_SCHEMA_PATH,
) -> int:
    """Load pending outage-list snapshots into ``bronze.hjks_outages``."""
    return run_source_to_bronze_hjks(
        client,
        bucket_name,
        catalog_name,
        dataset=DATASET_NAME,
        table_identifier=TABLE_IDENTIFIER,
        schema_path=schema_path,
        layout=OUTAGES_LAYOUT,
        object_key=object_key,
        execution_id=execution_id,
    )
