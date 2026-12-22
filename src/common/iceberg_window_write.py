"""Shared Iceberg write helpers: window-replace with schema alignment.

The silver transforms and the gold build replace an Iceberg
table's affected window with a freshly staged frame rather than perform a
row-level upsert. ``upsert()`` builds a match predicate holding every join
key in the source frame and scans the target table with it, so its cost
grows with both the batch and the table; at JEPX's row counts that scan
exhausted memory. The staging frame already holds the complete,
deduplicated set of rows for the window being loaded, so replacing that
window reaches the same result without ever building that predicate.
"""

from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import date

import polars as pl
from pyiceberg.catalog import Catalog
from pyiceberg.expressions import (
    And,
    BooleanExpression,
    GreaterThanOrEqual,
    LessThanOrEqual,
    LiteralPredicate,
)

from common.iceberg.catalog import provision_table
from common.iceberg.commit_retry import retry_commit
from common.polars_utils import add_metadata

logger = logging.getLogger(__name__)

STATUS_LOADED = "loaded"


@dataclass(frozen=True)
class WindowWriteResult:
    """Outcome of writing one table."""

    table_identifier: str
    rows_written: int


def column_bound(
    column_name: str, predicate: type[LiteralPredicate], boundary: date | str
) -> BooleanExpression:
    """Build one column comparison against ``boundary``.

    PyIceberg predicates accept a column name and a plain Python value at
    runtime, but pyright type-checks the ``__init__`` Pydantic synthesizes
    from the model fields rather than the hand-written one, and rejects both
    arguments. Wrapping the call keeps that suppression to a single site.
    """
    return predicate(column_name, boundary)  # pyright: ignore[reportCallIssue]


def date_window(
    column_name: str,
    staged: pl.DataFrame,
    *,
    from_date: date | None = None,
    to_date: date | None = None,
) -> BooleanExpression | None:
    """The window a silver write replaces: ``column_name`` between two dates.

    The requested range when there is one (``to_date`` defaults to
    ``from_date``), else the dates the staged frame holds, else None (nothing
    requested and nothing staged: no window to replace). A requested range
    wins so that a backfill can clear dates that produced no valid staged
    rows; without one, a run touches nothing it did not rebuild.
    """
    if from_date is not None:
        low, high = from_date, to_date or from_date
    elif staged.is_empty():
        return None
    else:
        column = staged[column_name]
        low, high = column.min(), column.max()
    return And(
        left=column_bound(column_name, GreaterThanOrEqual, low),  # pyright: ignore[reportArgumentType]
        right=column_bound(column_name, LessThanOrEqual, high),  # pyright: ignore[reportArgumentType]
    )


def _align_to_target_schema(frame: pl.DataFrame, target_field_names: list[str]):
    """Add any missing target columns as nulls and order columns to match."""
    aligned = frame
    for field_name in target_field_names:
        if field_name not in aligned.columns:
            aligned = aligned.with_columns(pl.lit(None).alias(field_name))
    return aligned.select(target_field_names)


def ensure_unique_keys(
    frame: pl.DataFrame,
    *,
    key_cols: tuple[str, ...],
    table_identifier: str,
) -> None:
    """Reject frames holding more than one row per business key.

    ``upsert()`` refused duplicate source keys outright. Replacing a window
    would instead write them straight through, so the guard has to be
    explicit now that the write no longer performs the match itself.
    """
    duplicate_count = frame.height - frame.select(key_cols).n_unique()
    if duplicate_count:
        raise ValueError(
            f"Refusing to write {table_identifier}: found {duplicate_count} "
            f"duplicate rows for key {key_cols}"
        )


def write_window_replace(
    catalog: Catalog,
    *,
    table_identifier: str,
    schema_path: str,
    frame: pl.DataFrame,
    key_cols: tuple[str, ...],
    overwrite_filter: BooleanExpression | None,
    execution_id: str,
    replace_when_empty: bool = False,
) -> WindowWriteResult:
    """Replace one table's target window, stamping the audit columns.

    An empty frame normally leaves the table alone: for a dense table it means
    the run staged nothing, and clearing the window would wipe good rows. A
    sparse table (one whose rows are events, not a full grid) is different --
    an empty frame is a legitimate result, and the rows an earlier run wrote
    into the window are now stale. Such a caller passes ``replace_when_empty``
    and the window is cleared; with no window there is nothing to clear.
    """
    provision_table(catalog, table_identifier, schema_path)

    if frame.is_empty():
        if replace_when_empty and overwrite_filter is not None:
            window = overwrite_filter

            def clear() -> None:
                catalog.load_table(table_identifier).delete(delete_filter=window)

            retry_commit(clear, what=table_identifier)
            logger.info(
                "Cleared the target window of %s: the run produced no rows",
                table_identifier,
            )
        else:
            logger.info("Skipped %s because there are no valid rows", table_identifier)
        return WindowWriteResult(table_identifier, rows_written=0)

    ensure_unique_keys(frame, key_cols=key_cols, table_identifier=table_identifier)

    if overwrite_filter is None:
        raise ValueError(
            f"Refusing to write {table_identifier} without a delivery window; "
            "a non-empty frame must always resolve to one"
        )
    window = overwrite_filter

    stamped = add_metadata(
        frame.with_columns(pl.lit(STATUS_LOADED).alias("status")),
        execution_id=execution_id,
    )

    # The staged frame is the whole window, recomputed from the source, so a
    # retry only has to load the table again and re-align to its schema.
    def replace() -> pl.DataFrame:
        table = catalog.load_table(table_identifier)
        target_schema = table.schema().as_arrow()
        aligned = _align_to_target_schema(
            stamped, [field.name for field in target_schema]
        )
        table.overwrite(aligned.to_arrow().cast(target_schema), overwrite_filter=window)
        return aligned

    aligned = retry_commit(replace, what=table_identifier)

    row_count = aligned.height
    logger.info(
        "Replaced the target window of %s with %s rows",
        table_identifier,
        row_count,
    )
    return WindowWriteResult(
        table_identifier=table_identifier,
        rows_written=row_count,
    )
