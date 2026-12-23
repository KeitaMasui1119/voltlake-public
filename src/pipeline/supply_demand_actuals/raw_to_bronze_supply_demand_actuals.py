"""supply_demand_actuals raw-to-bronze ingestion (Tohoku / Chugoku / Shikoku).

The source is a flat DATE,TIME,実績(万kW) CSV (Shikoku adds 供給力想定値) --
build_schema_exprs() can cast it directly (unlike power_usage_hokuriku's
multi-section report, which needs a custom parser).

The raw object is a whole calendar year, growing by one day daily, so
ingestion filters to exactly one target_date's rows (default: yesterday)
before appending. Because every run's raw snapshot has a fresh, unique
object key, dedup can't be "does this source_data already exist" the way
power_usage_hokuriku/OCCTO do it -- instead it checks whether bronze
already holds rows for this target_date.
"""

from __future__ import annotations

import functools
import io
import logging
from datetime import date

import polars as pl
from pyiceberg.table import Table

from common.iceberg.catalog import get_catalog
from common.iceberg.commit_retry import retry_read_then_write
from common.polars_utils import add_metadata, build_schema_exprs
from common.raw_object_io import read_object_text
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.storage_client import ObjectStorageClient
from common.target_env import target_catalog
from pipeline.supply_demand_actuals.supply_demand_actuals_common import (
    SdaCompany,
    get_company,
)

logger = logging.getLogger(__name__)


def schema_path(company: str) -> str:
    return str(
        ICEBERG_SCHEMA_ROOT
        / "bronze"
        / "supply_demand_actuals"
        / f"supply_demand_actuals_{company}.csv"
    )


def parse_year_csv(text: str, header_skip_rows: int) -> pl.DataFrame:
    """Skip the leading UPDATE/blank line(s) and read the rest as CSV."""
    lines = text.splitlines()
    body = "\n".join(lines[header_skip_rows:])
    return pl.read_csv(io.StringIO(body), infer_schema_length=0)


def extract_target_date_rows(df: pl.DataFrame, target_date: date) -> pl.DataFrame:
    """Filter to one target_date's rows and normalize DATE/TIME formatting.

    Source DATE is '2026/1/1' (Shikoku: '2026/01/01'); TIME is unpadded
    ('0:00'..'23:00'). Both are normalized (ISO date, zero-padded HH:MM) so
    bronze's target_date/target_time match power_usage_hokuriku's
    convention.
    """
    parsed = df.with_columns(
        pl.col("DATE").str.to_date(format="%Y/%m/%d", strict=True).alias("_date_parsed")
    )
    filtered = parsed.filter(pl.col("_date_parsed") == target_date)
    return filtered.with_columns(
        pl.col("_date_parsed").dt.strftime("%Y-%m-%d").alias("DATE"),
        (
            pl.col("TIME")
            .str.split(":")
            .list.get(0)
            .cast(pl.Int64)
            .cast(pl.Utf8)
            .str.zfill(2)
            + ":"
            + pl.col("TIME").str.split(":").list.get(1)
        ).alias("TIME"),
    ).drop("_date_parsed")


def target_date_exists(table, target_date: date) -> bool:
    row_filter = f"target_date == '{target_date.isoformat()}'"
    existing = table.scan(row_filter=row_filter).to_arrow()
    return existing.num_rows > 0


def run_raw_to_bronze_supply_demand_actuals(
    client: ObjectStorageClient,
    bucket_name: str,
    object_key: str,
    target_date: date,
    company: str,
    source_file_name: str | None = None,
    catalog_name: str | None = None,
    skip_if_exists: bool = True,
    execution_id: str | None = None,
) -> int:
    """Ingest one target_date's rows from a company's year-CSV raw snapshot."""
    spec = get_company(company)
    source_file_name = source_file_name or object_key

    logger.info(
        "Starting raw-to-bronze ingestion: company=%s, target_date=%s, s3://%s/%s",
        spec.key,
        target_date,
        bucket_name,
        object_key,
    )

    catalog = get_catalog(catalog_name or target_catalog())
    # Read and cast the raw file once, and only if a try needs it: the
    # existence check comes first, as before.
    prepare = functools.cache(
        lambda: _prepare_rows(
            client,
            spec,
            bucket_name,
            object_key,
            target_date,
            source_file_name,
            execution_id,
        )
    )

    def ingest(table: Table) -> int:
        # The check and the append share one fresh table, so a retry after a
        # lost race sees the rows the other writer added (Basin P2b).
        if skip_if_exists and target_date_exists(table, target_date):
            logger.info(
                "Skipped ingestion because target_date already exists: "
                "company=%s, target_date=%s",
                spec.key,
                target_date,
            )
            return 0
        rows = prepare()
        if rows.is_empty():
            logger.warning(
                "No rows found for target_date=%s in company=%s snapshot; "
                "nothing to ingest",
                target_date,
                spec.key,
            )
            return 0
        table.append(rows.to_arrow().cast(table.schema().as_arrow()))
        logger.info(
            "Ingested %s rows into %s from source_data=%s",
            len(rows),
            spec.bronze_table,
            source_file_name,
        )
        return len(rows)

    return retry_read_then_write(catalog, spec.bronze_table, ingest)


def _prepare_rows(
    client: ObjectStorageClient,
    spec: SdaCompany,
    bucket_name: str,
    object_key: str,
    target_date: date,
    source_file_name: str,
    execution_id: str | None,
) -> pl.DataFrame:
    """One target_date's rows from the raw year CSV, cast and stamped."""
    text = read_object_text(
        client=client, bucket_name=bucket_name, object_key=object_key, encoding="cp932"
    )
    year_df = parse_year_csv(text, spec.header_skip_rows)
    day_df = extract_target_date_rows(year_df, target_date)
    if day_df.is_empty():
        return day_df
    cast_df = day_df.select(build_schema_exprs(schema_path(spec.key))).with_columns(
        pl.lit(source_file_name).alias("source_data"),
        pl.lit("new").alias("status"),
    )
    return add_metadata(cast_df, execution_id=execution_id)
