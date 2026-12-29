"""Publish a mart that dbt built and tested as an Iceberg gold table.

The whole table is replaced in one commit. A gold build reads every day of its
silver tables (seconds, even for the 20 million OCCTO rows), so late corrections
need no window bookkeeping and the first run is also the backfill. What a whole
replace adds is the risk of publishing a build that lost rows, hence the checks
here: the model's columns must be exactly the schema CSV's, the key must be
unique, and the table must not shrink. Design: docs/design/gold-dbt.md.
"""

from __future__ import annotations

from pathlib import Path

import polars as pl
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import AlwaysTrue

from common.iceberg.schema import build_table_schema
from common.iceberg_window_write import WindowWriteResult, write_window_replace
from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.utils import get_logger

logger = get_logger(__name__)

GOLD_NAMESPACE = "gold"
GOLD_SCHEMA_ROOT = ICEBERG_SCHEMA_ROOT / GOLD_NAMESPACE
# Filled in on write (common/iceberg_window_write.py), not by the model.
AUDIT_COLUMNS = frozenset(
    {"source_data", "status", "ingestion_time", "ingestion_date", "execution_id"}
)
# A rebuild below this share of the rows already published is refused: history
# only grows, so a big drop means an input was missing, not that days vanished.
MIN_ROW_RATIO = 0.9


class GoldPublishError(ValueError):
    """The built mart must not replace the published table."""


def gold_schema_path(dataset: str, table: str) -> Path:
    """The schema CSV of ``gold.<table>``."""
    return GOLD_SCHEMA_ROOT / dataset / f"{table}.csv"


def key_columns(schema_path: Path) -> tuple[str, ...]:
    """The columns the CSV marks ``is_identifier``: one row per combination."""
    names = build_table_schema(str(schema_path)).identifier_field_names()
    if not names:
        raise GoldPublishError(f"{schema_path.name} marks no is_identifier column")
    return tuple(sorted(names))


def check_columns(frame: pl.DataFrame, schema_path: Path) -> None:
    """Refuse a mart whose columns differ from its schema CSV.

    The window write fills a missing column with nulls and drops an extra one,
    which would hide a model and a CSV that have drifted apart.
    """
    declared = {
        field.name for field in build_table_schema(str(schema_path)).fields
    } - AUDIT_COLUMNS
    built = set(frame.columns)
    if built != declared:
        raise GoldPublishError(
            f"The dbt model and {schema_path.name} disagree: "
            f"only in the model {sorted(built - declared)}, "
            f"only in the CSV {sorted(declared - built)}"
        )


def published_row_count(catalog: Catalog, table_identifier: str) -> int:
    """Rows the table holds now; 0 when it does not exist yet."""
    try:
        return catalog.load_table(table_identifier).scan().count()
    except NoSuchTableError:
        return 0


def check_not_shrinking(
    *, table_identifier: str, built_rows: int, published_rows: int
) -> None:
    """Refuse an empty build, or one well below what is published."""
    if built_rows == 0:
        raise GoldPublishError(f"The build of {table_identifier} is empty")
    if built_rows < published_rows * MIN_ROW_RATIO:
        raise GoldPublishError(
            f"The build of {table_identifier} has {built_rows} rows but the table "
            f"holds {published_rows}; check the silver tables it reads, or pass "
            "--allow-shrink if the drop is intended"
        )


def publish_gold_table(
    catalog: Catalog,
    *,
    dataset: str,
    table: str,
    frame: pl.DataFrame,
    source_data: str,
    execution_id: str,
    allow_shrink: bool = False,
) -> WindowWriteResult:
    """Replace ``gold.<table>`` with ``frame``, creating the table if needed."""
    table_identifier = f"{GOLD_NAMESPACE}.{table}"
    schema_path = gold_schema_path(dataset, table)
    check_columns(frame, schema_path)
    check_not_shrinking(
        table_identifier=table_identifier,
        built_rows=frame.height,
        published_rows=(
            0 if allow_shrink else published_row_count(catalog, table_identifier)
        ),
    )
    return write_window_replace(
        catalog,
        table_identifier=table_identifier,
        schema_path=str(schema_path),
        frame=frame.with_columns(pl.lit(source_data).alias("source_data")),
        key_cols=key_columns(schema_path),
        overwrite_filter=AlwaysTrue(),
        execution_id=execution_id,
    )
