import functools
import io
import logging
import sys
from datetime import datetime
from pathlib import Path

import polars as pl
from pyiceberg.table import Table

sys.path.append(str(Path(__file__).resolve().parent.parent.parent))

from common.iceberg.catalog import get_catalog
from common.iceberg.commit_retry import retry_read_then_write
from common.polars_utils import add_metadata, build_schema_exprs
from common.raw_ingestion_log import (
    DEFAULT_INGESTION_LOG_KEY,
    mark_raw_object_processed,
    resolve_latest_raw_object,
)
from common.raw_object_io import read_object_text
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.revision_diff import rows_changed_since_latest
from common.storage_client import ObjectStorageClient
from common.target_env import target_catalog
from pipeline.jepx.jepx_common import (
    resolve_spot_summary_file_name,
    resolve_spot_summary_object_key,
)
from pipeline.jepx.source_to_raw_jepx_spot_price import DATASET_NAME

# ログ設定
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s | %(levelname)s | %(message)s"
)
logger = logging.getLogger(__name__)

SCHEMA_PATH = str(
    ICEBERG_SCHEMA_ROOT / "bronze" / "jepx_spot_price" / "jepx_spot_price.csv"
)
INGESTION_LOG_KEY = DEFAULT_INGESTION_LOG_KEY
KEY_COLUMNS = ("delivery_date", "time_code")


def resolve_default_raw_object(target_at: datetime) -> tuple[str, str]:
    return (
        resolve_spot_summary_object_key(target_at),
        resolve_spot_summary_file_name(target_at),
    )


def source_data_exists(table, source_file_name: str) -> bool:
    row_filter = f"source_data == '{source_file_name}'"
    existing = table.scan(row_filter=row_filter).to_arrow()
    return existing.num_rows > 0


def changed_rows(new: pl.DataFrame, existing: pl.DataFrame) -> pl.DataFrame:
    """The rows of ``new`` that bronze does not already hold as they are.

    JEPX publishes one cumulative file per fiscal year, so every new snapshot
    repeats all earlier rows. A row is kept when its (delivery_date, time_code)
    is new to bronze or any value differs from the latest row bronze holds for
    it; nulls compare equal to nulls.
    """
    value_columns = [c for c in new.columns if c not in KEY_COLUMNS]
    return rows_changed_since_latest(
        new, existing, key_columns=KEY_COLUMNS, value_columns=value_columns
    )


def _existing_rows(table, new: pl.DataFrame) -> pl.DataFrame:
    """Bronze's rows (all revisions) for the delivery dates ``new`` covers."""
    first = new["delivery_date"].min()
    last = new["delivery_date"].max()
    scanned = table.scan(
        row_filter=f"delivery_date >= '{first}' AND delivery_date <= '{last}'",
        selected_fields=(*new.columns, "ingestion_time"),
    ).to_arrow()
    return pl.from_arrow(scanned)  # pyright: ignore[reportReturnType]


def resolve_raw_object_from_ingestion_log(
    client: ObjectStorageClient,
    bucket_name: str,
    fiscal_year: int,
    require_unprocessed: bool = True,
) -> tuple[str, str]:
    """Resolve latest raw snapshot object key from ingestion log metadata."""
    object_key = resolve_latest_raw_object(
        client=client,
        bucket_name=bucket_name,
        dataset=DATASET_NAME,
        fiscal_year=fiscal_year,
        require_unprocessed=require_unprocessed,
        log_key=INGESTION_LOG_KEY,
    )

    source_file_name = object_key

    return object_key, source_file_name


def mark_ingestion_log_processed(
    client: ObjectStorageClient,
    bucket_name: str,
    object_key: str,
    processed_at: datetime | None = None,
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


def run_raw_to_bronze_jepx_spot_price(
    client: ObjectStorageClient,
    bucket_name: str,
    object_key: str | None,
    source_file_name: str | None,
    catalog_name: str | None = None,
    table_identifier: str = "bronze.jepx_spot_price",
    schema_path: str = SCHEMA_PATH,
    skip_if_exists: bool = True,
    fiscal_year: int | None = None,
    use_ingestion_log: bool = False,
    require_unprocessed: bool = True,
    update_ingestion_log_status: bool = True,
    execution_id: str | None = None,
) -> int:
    if use_ingestion_log and object_key is None:
        if fiscal_year is None:
            raise ValueError(
                "fiscal_year is required when use_ingestion_log is enabled"
            )
        object_key, source_file_name = resolve_raw_object_from_ingestion_log(
            client=client,
            bucket_name=bucket_name,
            fiscal_year=fiscal_year,
            require_unprocessed=require_unprocessed,
        )

    if object_key is None:
        raise ValueError("object_key is required")

    if source_file_name is None:
        source_file_name = Path(object_key).name

    logger.info("Starting raw-to-bronze ingestion: s3://%s/%s", bucket_name, object_key)

    catalog = get_catalog(catalog_name or target_catalog())
    # Read and cast the raw file once, and only if a try needs it: the
    # source_data check comes first, as before.
    prepare = functools.cache(
        lambda: _read_cast(client, bucket_name, object_key, schema_path)
    )

    def ingest(table: Table) -> int | None:
        # Both reads (source_data, the rows bronze holds) and the append share
        # one fresh table, so a retry after a lost race decides again (Basin P2b).
        if skip_if_exists and source_data_exists(table, source_file_name):
            return None
        raw_height, cast_df = prepare()
        # Append only what bronze does not hold yet: the file is cumulative.
        new_rows = changed_rows(cast_df, _existing_rows(table, cast_df)).with_columns(
            pl.lit(source_file_name).alias("source_data"),
            pl.lit("new").alias("status"),
        )
        df_with_metadata = add_metadata(new_rows, execution_id=execution_id)
        if not df_with_metadata.is_empty():
            target_schema = table.schema().as_arrow()
            table.append(df_with_metadata.to_arrow().cast(target_schema))
        logger.info(
            "Ingested %s of %s rows into %s from source_data=%s",
            len(df_with_metadata),
            raw_height,
            table_identifier,
            source_file_name,
        )
        return len(df_with_metadata)

    row_count = retry_read_then_write(catalog, table_identifier, ingest)
    if row_count is None:
        logger.info(
            "Skipped ingestion because source_data already exists: %s",
            source_file_name,
        )
        row_count = 0

    if use_ingestion_log and update_ingestion_log_status:
        mark_ingestion_log_processed(
            client=client,
            bucket_name=bucket_name,
            object_key=object_key,
        )

    return row_count


def _read_cast(
    client: ObjectStorageClient, bucket_name: str, object_key: str, schema_path: str
) -> tuple[int, pl.DataFrame]:
    """The raw file's row count and its rows cast through the schema CSV."""
    try:
        decoded = read_object_text(
            client=client,
            bucket_name=bucket_name,
            object_key=object_key,
            encoding="cp932",
        )
    except UnicodeDecodeError as error:
        raise ValueError(
            f"Failed to decode object with cp932: s3://{bucket_name}/{object_key}"
        ) from error
    raw_df = pl.read_csv(io.StringIO(decoded), infer_schema_length=0)
    return raw_df.height, raw_df.select(build_schema_exprs(schema_path))
