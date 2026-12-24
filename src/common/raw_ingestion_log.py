"""Reusable helpers for raw ingestion log metadata operations.

The log is one parquet object listing every raw snapshot ever saved: which
file, from which source, with what hash, and whether bronze has consumed it.
``execution_id`` names the run that fetched it, which is the same id that run
records in ``metadata.pipeline_run_log`` and stamps on the bronze and silver
rows it goes on to write.

Each scraper used to carry its own copy of the empty-frame builder and the
append, and the copies drifted -- JEPX's scoped its is_latest flip by
fiscal_year alone, clearing the flag on every other dataset's row for that
year. There is one implementation now.

Every write goes through update_ingestion_log(): read with the ETag, change,
write only if the ETag still holds, and redo the change on a lost race. Two
writers overlapping used to mean the later upload erased the earlier one's
row (docs/design/ingestion-log-conditional-write.md, issue #210).
"""

from __future__ import annotations

import io
import random
import time
from collections.abc import Callable
from datetime import UTC, datetime

import polars as pl

from common.storage_client import ObjectStorageClient, PreconditionFailedError
from common.utils import get_logger

logger = get_logger(__name__)

DEFAULT_INGESTION_LOG_KEY = "metadata/raw_ingestion_log.parquet"

# A rewrite takes well under a second, and the log has a handful of writers a
# day, so five attempts only run out under a pile-up that deserves a failure.
LOG_WRITE_MAX_ATTEMPTS = 5
_BACKOFF_BASE_SECONDS = 0.2

# Explicit dtypes throughout: an empty frame with inferred columns comes back
# as Null-typed and will not concat with a populated row.
INGESTION_LOG_SCHEMA: dict[str, pl.DataType] = {
    "dataset": pl.Utf8(),
    "fiscal_year": pl.Int64(),
    "snapshot_date": pl.Utf8(),
    "ingested_at": pl.Utf8(),
    "file_hash": pl.Utf8(),
    "file_path": pl.Utf8(),
    "content_length": pl.Int64(),
    "etag": pl.Utf8(),
    "last_modified": pl.Utf8(),
    "is_latest": pl.Boolean(),
    "bronze_status": pl.Utf8(),
    "bronze_processed_at": pl.Utf8(),
    "execution_id": pl.Utf8(),
}


class NoSnapshotFoundError(ValueError):
    """The ingestion log holds no snapshot that matches the request.

    Its own type so a caller can treat "nothing to do" as a skip without also
    swallowing the ValueErrors that mean something is broken.
    """


def build_empty_ingestion_log() -> pl.DataFrame:
    """Return an empty log frame with every column's dtype pinned."""
    return pl.DataFrame(schema=INGESTION_LOG_SCHEMA)


def load_ingestion_log(
    client: ObjectStorageClient,
    bucket_name: str,
    log_key: str = DEFAULT_INGESTION_LOG_KEY,
) -> pl.DataFrame:
    """Load ingestion log parquet from object storage.

    Returns an empty dataframe when the object does not exist.
    """
    payload = client.get_object_or_none(bucket_name, log_key)
    if payload is None:
        return pl.DataFrame()

    return pl.read_parquet(io.BytesIO(payload))


class IngestionLogConflictError(RuntimeError):
    """Every attempt to rewrite the log lost the race to another writer."""


def _serialize(log: pl.DataFrame) -> bytes:
    buffer = io.BytesIO()
    log.write_parquet(buffer)
    return buffer.getvalue()


def update_ingestion_log(
    client: ObjectStorageClient,
    bucket_name: str,
    transform: Callable[[pl.DataFrame], pl.DataFrame | None],
    *,
    log_key: str = DEFAULT_INGESTION_LOG_KEY,
    max_attempts: int = LOG_WRITE_MAX_ATTEMPTS,
    sleep: Callable[[float], None] = time.sleep,
) -> pl.DataFrame | None:
    """Apply ``transform`` to the log and write it back without losing a row.

    ``transform`` gets the current log (a typed empty frame if there is none)
    and returns the new one, or None to leave the log as it is. The write is
    conditional on the version read; when another writer got in between, the
    log is read again and ``transform`` runs again on the newer version -- so
    it must be free of side effects. Returns the log written, or None.
    """
    for attempt in range(1, max_attempts + 1):
        found = client.get_object_with_etag_or_none(bucket_name, log_key)
        if found is None:
            current, etag = build_empty_ingestion_log(), None
        else:
            payload, etag = found
            current = pl.read_parquet(io.BytesIO(payload))
            if current.is_empty():
                current = build_empty_ingestion_log()

        updated = transform(current)
        if updated is None:
            return None

        try:
            client.put_object_if_unchanged(
                bucket_name,
                log_key,
                _serialize(updated),
                etag=etag,
                content_type="application/x-parquet",
            )
        except PreconditionFailedError:
            if attempt == max_attempts:
                break
            delay = _BACKOFF_BASE_SECONDS * 2 ** (attempt - 1)
            delay *= 1 + random.random() / 2  # noqa: S311 - jitter, not crypto
            logger.warning(
                "Ingestion log changed while it was being rewritten "
                "(attempt %d/%d); retrying in %.2fs",
                attempt,
                max_attempts,
                delay,
            )
            sleep(delay)
        else:
            return updated

    raise IngestionLogConflictError(
        f"s3://{bucket_name}/{log_key}: another writer won the race "
        f"{max_attempts} times in a row; nothing was written"
    )


def append_ingestion_log_entry(
    client: ObjectStorageClient,
    bucket_name: str,
    *,
    dataset: str,
    ingested_at: datetime,
    file_hash: str,
    file_path: str,
    content_length: int,
    execution_id: str,
    fiscal_year: int | None = None,
    snapshot_date: str | None = None,
    etag: str | None = None,
    last_modified: str | None = None,
    scope_prefix: str | None = None,
    log_key: str = DEFAULT_INGESTION_LOG_KEY,
) -> None:
    """Record one saved snapshot and demote the entry it supersedes.

    "Supersedes" is scoped by the column that keys the dataset: fiscal year
    for the sources published as one file per year (JEPX, supply_demand), and
    snapshot date for the ones published per day (OCCTO, power_usage). JEPX
    sets both -- its snapshot_date is informational -- so a fiscal year wins
    the scope whenever one is given. The scope is always narrowed by dataset
    as well, so one source's snapshot never clears another's latest flag.

    A dataset that publishes several independent series under one dataset name
    (the JMA forecast has one per office) passes ``scope_prefix``, the
    file_path prefix of the series. That replaces the fiscal year / snapshot
    date scope: the newest snapshot of a series is its latest whichever day it
    was fetched, and another series' snapshot never clears it.
    """
    if fiscal_year is None and snapshot_date is None:
        raise ValueError(
            f"An ingestion log entry for {dataset!r} needs a fiscal_year or "
            "snapshot_date to scope which entry it supersedes"
        )

    if scope_prefix is not None:
        in_scope = pl.col("file_path").str.starts_with(scope_prefix)
    elif fiscal_year is not None:
        in_scope = pl.col("fiscal_year") == fiscal_year
    else:
        in_scope = pl.col("snapshot_date") == snapshot_date

    new_row = pl.DataFrame(
        {
            "dataset": [dataset],
            "fiscal_year": [fiscal_year],
            "snapshot_date": [snapshot_date],
            "ingested_at": [ingested_at.isoformat()],
            "file_hash": [file_hash],
            "file_path": [file_path],
            "content_length": [content_length],
            "etag": [etag],
            "last_modified": [last_modified],
            "is_latest": [True],
            "bronze_status": ["pending"],
            "bronze_processed_at": [None],
            "execution_id": [execution_id],
        },
        schema=INGESTION_LOG_SCHEMA,
    )

    def add_entry(existing_log: pl.DataFrame) -> pl.DataFrame:
        demoted = existing_log.with_columns(
            pl.when((pl.col("dataset") == dataset) & in_scope)
            .then(pl.lit(False))
            .otherwise(pl.col("is_latest"))
            .alias("is_latest")
        )
        # diagonal_relaxed: a log written before execution_id existed has no
        # such column, and this is the only migration the parquet blob gets.
        return pl.concat([demoted, new_row], how="diagonal_relaxed")

    update_ingestion_log(client, bucket_name, add_entry, log_key=log_key)


def resolve_latest_raw_object(
    client: ObjectStorageClient,
    bucket_name: str,
    dataset: str,
    fiscal_year: int,
    require_unprocessed: bool = True,
    log_key: str = DEFAULT_INGESTION_LOG_KEY,
) -> str:
    """Resolve latest raw object key for a dataset/year from ingestion log."""
    ingestion_log = load_ingestion_log(client, bucket_name, log_key=log_key)
    if ingestion_log.is_empty():
        raise ValueError(
            f"Ingestion log not found or empty: s3://{bucket_name}/{log_key}"
        )

    filtered = ingestion_log.filter(
        (pl.col("dataset") == dataset)
        & (pl.col("fiscal_year") == fiscal_year)
        & pl.col("is_latest")
    )

    if require_unprocessed:
        filtered = filtered.filter(pl.col("bronze_status") != "processed")

    if filtered.is_empty():
        state_label = "unprocessed latest" if require_unprocessed else "latest"
        raise NoSnapshotFoundError(
            f"No {state_label} snapshot found in ingestion log "
            f"for fiscal_year={fiscal_year}"
        )

    latest = filtered.sort("ingested_at", descending=True).head(1)
    object_key = latest.item(0, "file_path")
    if not isinstance(object_key, str) or not object_key:
        raise ValueError("Invalid file_path in ingestion log")

    return object_key


def resolve_latest_raw_object_by_snapshot_date(
    client: ObjectStorageClient,
    bucket_name: str,
    dataset: str,
    snapshot_date: str,
    require_unprocessed: bool = True,
    log_key: str = DEFAULT_INGESTION_LOG_KEY,
) -> str:
    """Resolve latest raw object key for a dataset/snapshot_date from ingestion log.

    Counterpart to resolve_latest_raw_object() for datasets keyed by a
    calendar date (e.g. OCCTO unit generation) rather than a fiscal year
    (e.g. JEPX spot price).
    """
    return resolve_latest_raw_objects_by_snapshot_date(
        client,
        bucket_name,
        dataset,
        snapshot_date,
        snapshot_date,
        require_unprocessed=require_unprocessed,
        log_key=log_key,
    )[snapshot_date]


def resolve_latest_raw_objects_by_snapshot_date(
    client: ObjectStorageClient,
    bucket_name: str,
    dataset: str,
    from_date: str,
    to_date: str,
    require_unprocessed: bool = True,
    log_key: str = DEFAULT_INGESTION_LOG_KEY,
) -> dict[str, str]:
    """Latest raw object key of each day in ``from_date..to_date`` (ISO dates).

    Days in date order, from one read of the log. A day without a matching
    snapshot is left out; NoSnapshotFoundError when no day has one.
    """
    ingestion_log = load_ingestion_log(client, bucket_name, log_key=log_key)
    if ingestion_log.is_empty():
        raise ValueError(
            f"Ingestion log not found or empty: s3://{bucket_name}/{log_key}"
        )

    # ISO dates compare as strings in date order.
    filtered = ingestion_log.filter(
        (pl.col("dataset") == dataset)
        & pl.col("snapshot_date").is_between(pl.lit(from_date), pl.lit(to_date))
        & pl.col("is_latest")
    )

    if require_unprocessed:
        filtered = filtered.filter(pl.col("bronze_status") != "processed")

    if filtered.is_empty():
        state_label = "unprocessed latest" if require_unprocessed else "latest"
        days = from_date if from_date == to_date else f"{from_date}..{to_date}"
        raise NoSnapshotFoundError(
            f"No {state_label} snapshot found in ingestion log for snapshot_date={days}"
        )

    # Sorted by ingested_at, so the newest key of a day is the one kept.
    latest = dict(
        filtered.sort("snapshot_date", "ingested_at")
        .select("snapshot_date", "file_path")
        .iter_rows()
    )
    if not all(isinstance(key, str) and key for key in latest.values()):
        raise ValueError("Invalid file_path in ingestion log")

    return latest


def list_unprocessed_raw_objects(
    client: ObjectStorageClient,
    bucket_name: str,
    dataset: str,
    log_key: str = DEFAULT_INGESTION_LOG_KEY,
) -> list[str]:
    """Return every snapshot of a dataset that bronze has not consumed yet.

    Oldest first, each key once, and regardless of ``is_latest``: for a
    dataset whose scrapes supersede one another several times between bronze
    runs (the JMA forecast's three issuances a day), the latest flag names
    only the newest, and filtering on it would drop the rest for good.
    A missing log is an empty result, not an error -- nothing is pending.
    """
    ingestion_log = load_ingestion_log(client, bucket_name, log_key=log_key)
    if ingestion_log.is_empty():
        return []

    pending = (
        ingestion_log.filter(
            (pl.col("dataset") == dataset)
            & pl.col("bronze_status").ne_missing("processed")
        )
        .sort("ingested_at")
        .get_column("file_path")
    )
    return pending.unique(maintain_order=True).to_list()


def newest_processed_raw_object(
    client: ObjectStorageClient,
    bucket_name: str,
    dataset: str,
    log_key: str = DEFAULT_INGESTION_LOG_KEY,
) -> str:
    """Return the newest snapshot of a dataset that bronze has consumed.

    For a dataset whose every snapshot is the whole source, this is the state
    bronze is up to date with. A newer snapshot still pending is passed over
    with a warning: it can hold rows bronze does not have yet. Raises
    NoSnapshotFoundError when nothing has been processed.
    """
    ingestion_log = load_ingestion_log(client, bucket_name, log_key=log_key)
    if ingestion_log.is_empty():
        raise NoSnapshotFoundError(
            f"Ingestion log not found or empty: s3://{bucket_name}/{log_key}, "
            f"so no processed {dataset} snapshot is known"
        )

    snapshots = ingestion_log.filter(pl.col("dataset") == dataset).sort("ingested_at")
    processed = snapshots.filter(pl.col("bronze_status").eq_missing("processed"))
    if processed.is_empty():
        raise NoSnapshotFoundError(
            f"No processed {dataset} snapshot in the ingestion log"
        )

    object_key = processed.item(-1, "file_path")
    if not isinstance(object_key, str) or not object_key:
        raise ValueError("Invalid file_path in ingestion log")

    newest_key = snapshots.item(-1, "file_path")
    if newest_key != object_key:
        logger.warning(
            "%s: %s is not in bronze yet; using %s", dataset, newest_key, object_key
        )
    return object_key


def mark_raw_objects_processed(
    client: ObjectStorageClient,
    bucket_name: str,
    object_keys: list[str],
    processed_at: datetime | None = None,
    log_key: str = DEFAULT_INGESTION_LOG_KEY,
) -> int:
    """Mark raw object rows as processed in one rewrite of the ingestion log.

    One rewrite per batch rather than per key: every rewrite is a full read
    and write of the shared log, and a lost race repeats both. Returns the
    number of rows marked (counted on the version written); the log is not
    rewritten when that is zero.
    """
    processed_at_iso = (processed_at or datetime.now(UTC)).isoformat()
    is_target = pl.col("file_path").is_in(object_keys)
    marked = 0

    def mark(ingestion_log: pl.DataFrame) -> pl.DataFrame | None:
        nonlocal marked
        marked = ingestion_log.filter(is_target).height
        if marked == 0:
            return None
        return ingestion_log.with_columns(
            pl.when(is_target)
            .then(pl.lit("processed"))
            .otherwise(pl.col("bronze_status"))
            .alias("bronze_status"),
            pl.when(is_target)
            .then(pl.lit(processed_at_iso))
            .otherwise(pl.col("bronze_processed_at"))
            .alias("bronze_processed_at"),
        )

    update_ingestion_log(client, bucket_name, mark, log_key=log_key)
    return marked


def mark_raw_object_processed(
    client: ObjectStorageClient,
    bucket_name: str,
    object_key: str,
    processed_at: datetime | None = None,
    log_key: str = DEFAULT_INGESTION_LOG_KEY,
) -> bool:
    """Mark one raw object row as processed in ingestion log."""
    return (
        mark_raw_objects_processed(
            client,
            bucket_name,
            [object_key],
            processed_at=processed_at,
            log_key=log_key,
        )
        > 0
    )
