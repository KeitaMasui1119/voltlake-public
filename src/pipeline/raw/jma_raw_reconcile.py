"""Add the raw snapshots the Cloudflare Worker saved to the ingestion log.

The Worker (``infra/cloudflare/jma-dispatch/``) writes JMA forecast snapshots to
R2 itself, with the Python scraper's keys and metadata, but it must not touch
``metadata/raw_ingestion_log.parquet``: every rewrite of that shared parquet
goes through ``update_ingestion_log()``'s conditional write, and keeping the
log's code in one language keeps it in one place. This module lists the
snapshots under the raw prefix and appends a row for each one the log does not
name yet, in one rewrite. Bronze calls it before it lists the pending snapshots.

Design: docs/design/jma-worker-raw-scrape.md,
docs/design/ingestion-log-conditional-write.md.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
from datetime import UTC, datetime

import polars as pl

from common.raw_ingestion_log import (
    DEFAULT_INGESTION_LOG_KEY,
    INGESTION_LOG_SCHEMA,
    load_ingestion_log,
    update_ingestion_log,
)
from common.storage_client import ObjectStorageClient
from common.timezones import JST
from common.utils import gen_uuid
from pipeline.raw.source_to_raw_jma_forecast import (
    DATASET_NAME,
    OBJECT_PREFIX,
)

logger = logging.getLogger(__name__)

# raw/jma/forecast/office=130000/ingested_at=20261128T080509/forecast.json
_SNAPSHOT_KEY = re.compile(
    rf"^{re.escape(OBJECT_PREFIX)}/office=(?P<office>\d+)/"
    r"ingested_at=(?P<stamp>\d{8}T\d{6})/forecast\.json$"
)
_STAMP_FORMAT = "%Y%m%dT%H%M%S"


def _text_or_none(value: object) -> str | None:
    return value if isinstance(value, str) else None


def _snapshot_row(
    client: ObjectStorageClient,
    bucket_name: str,
    key: str,
    stamp: str,
    execution_id: str,
) -> dict[str, object]:
    """One log row for a snapshot, from its metadata.json when it has one.

    Without metadata (a run that died between the snapshot and its metadata) the
    row is built from the snapshot itself, so a saved forecast is never left out
    of bronze for want of a sidecar file.
    """
    metadata: dict[str, object] = {}
    metadata_bytes = client.get_object_or_none(
        bucket_name, key.removesuffix("forecast.json") + "metadata.json"
    )
    if metadata_bytes is not None:
        try:
            parsed = json.loads(metadata_bytes)
            metadata = parsed if isinstance(parsed, dict) else {}
        except ValueError:
            metadata = {}

    ingested_at = datetime.strptime(stamp, _STAMP_FORMAT).replace(tzinfo=UTC)
    file_hash = metadata.get("sha256")
    content_length = metadata.get("content_length")
    if not isinstance(file_hash, str) or not isinstance(content_length, int):
        body = client.get_object(bucket_name, key)
        file_hash = hashlib.sha256(body).hexdigest()
        content_length = len(body)

    return {
        "dataset": DATASET_NAME,
        "fiscal_year": None,
        "snapshot_date": ingested_at.astimezone(JST).date().isoformat(),
        "ingested_at": _text_or_none(metadata.get("ingested_at"))
        or ingested_at.isoformat(),
        "file_hash": file_hash,
        "file_path": key,
        "content_length": content_length,
        "etag": _text_or_none(metadata.get("etag")),
        "last_modified": _text_or_none(metadata.get("last_modified")),
        "is_latest": False,
        "bronze_status": "pending",
        "bronze_processed_at": None,
        "execution_id": execution_id,
    }


def reconcile_jma_raw_log(
    client: ObjectStorageClient,
    bucket_name: str,
    execution_id: str | None = None,
    log_key: str = DEFAULT_INGESTION_LOG_KEY,
) -> int:
    """Append a log row for every snapshot the log does not name; return how many.

    Idempotent: a snapshot already in the log (whoever wrote it) is left alone,
    and the log is not rewritten when nothing is missing. ``is_latest`` is then
    recomputed per office from the snapshot stamp in the key, as the one newest
    snapshot, whichever of the Worker and the Python scraper saved it.
    """
    # The listing and the metadata reads happen once, against the log as first
    # read; a retry after a lost race only re-filters these rows.
    existing = load_ingestion_log(client, bucket_name, log_key=log_key)
    known = (
        set()
        if existing.is_empty()
        else set(
            existing.filter(pl.col("dataset") == DATASET_NAME)
            .get_column("file_path")
            .to_list()
        )
    )

    execution_id = execution_id or gen_uuid()
    missing = sorted(
        (match["stamp"], key)
        for key in client.list_keys(bucket_name, f"{OBJECT_PREFIX}/")
        if (match := _SNAPSHOT_KEY.match(key)) and key not in known
    )
    if not missing:
        return 0

    candidates = pl.DataFrame(
        [
            _snapshot_row(client, bucket_name, key, stamp, execution_id)
            for stamp, key in missing
        ],
        schema=INGESTION_LOG_SCHEMA,
    )
    added = 0

    def add_missing(log: pl.DataFrame) -> pl.DataFrame | None:
        nonlocal added
        is_jma = pl.col("dataset") == DATASET_NAME
        present = log.filter(is_jma).get_column("file_path")
        new_rows = candidates.filter(~pl.col("file_path").is_in(present.implode()))
        added = new_rows.height
        if added == 0:
            return None

        combined = pl.concat([log, new_rows], how="diagonal_relaxed")
        stamp = pl.col("file_path").str.extract(r"ingested_at=(\d{8}T\d{6})", 1)
        office = pl.col("file_path").str.extract(r"office=(\d+)/", 1)
        return combined.with_columns(
            pl.when(is_jma)
            .then(stamp == stamp.max().over(office))
            .otherwise(pl.col("is_latest"))
            .alias("is_latest")
        )

    update_ingestion_log(client, bucket_name, add_missing, log_key=log_key)
    if added:
        logger.info("Added %d JMA snapshot(s) to the ingestion log", added)
    return added
