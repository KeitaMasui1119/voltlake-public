"""Keep only the rows of a newly published file that bronze does not already hold.

For sources that republish corrected figures under the same key (a month of
eria_jukyu, a day of OCCTO's area demand), bronze appends a row when its key is
new or when any value differs from the latest revision it holds for that key.
The history of a correction stays in bronze; silver takes the latest row.
"""

from __future__ import annotations

from collections.abc import Sequence

import polars as pl

_PRESENT = "__present"
_OLD_SUFFIX = "__old"


def rows_changed_since_latest(
    new: pl.DataFrame,
    existing: pl.DataFrame,
    *,
    key_columns: Sequence[str],
    value_columns: Sequence[str],
    version_column: str = "ingestion_time",
) -> pl.DataFrame:
    """The rows of ``new`` that are not already in bronze as they are.

    ``existing`` is what bronze holds for the same keys, any number of
    revisions per key, with ``version_column``. A row of ``new`` is kept when
    its key has no row there, or when any value differs from the latest row of
    that key. Nulls compare equal to nulls. The result has ``new``'s columns.
    """
    if existing.is_empty():
        return new
    keys = list(key_columns)
    latest = (
        existing.sort(version_column)
        .unique(subset=keys, keep="last")
        .select([*keys, *value_columns])
        .rename({c: f"{c}{_OLD_SUFFIX}" for c in value_columns})
        .with_columns(pl.lit(True).alias(_PRESENT))
    )
    joined = new.join(latest, on=keys, how="left")
    differs = pl.any_horizontal(
        pl.col(c).ne_missing(pl.col(f"{c}{_OLD_SUFFIX}")) for c in value_columns
    )
    return joined.filter(pl.col(_PRESENT).is_null() | differs).select(new.columns)
