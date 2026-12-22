"""Unit tests for the shared window-replace write helpers.

Extracted from bronze_to_silver_jepx_spot_price.py (Phase 4 Step 4-7 of
docs/tasks/plan_occto_pipeline.md): write_window_replace(), ensure_unique_keys()
and the overwrite-filter column_bound() helper have nothing JEPX-specific in
them, so OCCTO's bronze-to-silver reuses them instead of duplicating the
window-replace logic.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from types import SimpleNamespace
from typing import cast

import polars as pl
import pyarrow as pa
import pytest
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.expressions import (
    And,
    BooleanExpression,
    GreaterThanOrEqual,
    LessThan,
    LessThanOrEqual,
)

from common.iceberg_window_write import (
    STATUS_LOADED,
    column_bound,
    date_window,
    ensure_unique_keys,
    write_window_replace,
)
from common.polars_utils import add_metadata


class _FakeTable:
    """Iceberg table stand-in that records how it was written to."""

    def __init__(self, schema: pa.Schema) -> None:
        self._schema = schema
        self.overwrite_calls: list[tuple[pa.Table, object]] = []
        self.delete_calls: list[object] = []

    def schema(self) -> SimpleNamespace:
        return SimpleNamespace(as_arrow=lambda: self._schema)

    def overwrite(self, df: pa.Table, overwrite_filter: object = None, **_: object):
        self.overwrite_calls.append((df, overwrite_filter))

    def delete(self, delete_filter: object = None, **_: object):
        self.delete_calls.append(delete_filter)

    def upsert(self, *_: object, **__: object):
        raise AssertionError("upsert must not be used by the window-replace write path")


class _FakeCatalog:
    def __init__(self, table: _FakeTable) -> None:
        self._table = table

    def load_table(self, _identifier: str) -> _FakeTable:
        return self._table


def _generic_frame(rows: int = 2) -> pl.DataFrame:
    """Build a silver-shaped frame the way an extract_* helper would."""
    return pl.DataFrame(
        {
            "business_date": [date(2026, 4, 1)] * rows,
            "slot": list(range(1, rows + 1)),
            "value": [Decimal("10.000")] * rows,
            "source_data": ["raw/example.csv"] * rows,
        }
    )


def _target_schema_for(frame: pl.DataFrame) -> pa.Schema:
    """Derive the schema the silver table would expose for this frame."""
    stamped = add_metadata(
        frame.with_columns(pl.lit(STATUS_LOADED).alias("status")),
        execution_id="exec-1",
    )
    return stamped.to_arrow().schema


@pytest.fixture(autouse=True)
def _stub_provision_table(monkeypatch) -> None:
    """provision_table talks to a real catalog, which unit tests must not do."""
    monkeypatch.setattr(
        "common.iceberg_window_write.provision_table",
        lambda *_, **__: None,
    )


def test_column_bound_builds_the_same_predicate_as_calling_it_directly() -> None:
    # Direct construction hits the same pyright/pydantic false positive that
    # column_bound() exists to suppress in one place; see its docstring.
    boundary = date(2026, 8, 7)

    assert column_bound("business_date", GreaterThanOrEqual, boundary) == (
        GreaterThanOrEqual("business_date", boundary)  # pyright: ignore[reportCallIssue]
    )
    assert column_bound("business_date", LessThan, boundary) == (
        LessThan("business_date", boundary)  # pyright: ignore[reportCallIssue]
    )


def test_write_window_replace_replaces_the_target_window() -> None:
    """The write path overwrites the target window rather than upserting."""
    frame = _generic_frame()
    table = _FakeTable(_target_schema_for(frame))
    window = column_bound("business_date", GreaterThanOrEqual, date(2026, 4, 1))

    result = write_window_replace(
        cast(Catalog, _FakeCatalog(table)),
        table_identifier="silver.example",
        schema_path="/unused.csv",
        frame=frame,
        key_cols=("business_date", "slot"),
        overwrite_filter=window,
        execution_id="exec-1",
    )

    assert len(table.overwrite_calls) == 1
    written, overwrite_filter = table.overwrite_calls[0]
    assert overwrite_filter == window
    assert written.num_rows == 2
    assert result.rows_written == 2


def test_write_window_replace_stamps_status_and_execution_id() -> None:
    frame = _generic_frame()
    table = _FakeTable(_target_schema_for(frame))
    window = column_bound("business_date", GreaterThanOrEqual, date(2026, 4, 1))

    write_window_replace(
        cast(Catalog, _FakeCatalog(table)),
        table_identifier="silver.example",
        schema_path="/unused.csv",
        frame=frame,
        key_cols=("business_date", "slot"),
        overwrite_filter=window,
        execution_id="exec-42",
    )

    written = table.overwrite_calls[0][0].to_pydict()
    assert set(written["status"]) == {STATUS_LOADED}
    assert set(written["execution_id"]) == {"exec-42"}


def test_write_window_replace_skips_empty_frame_without_deleting() -> None:
    """An empty frame must not wipe the window it would have replaced."""
    frame = _generic_frame(rows=0)
    table = _FakeTable(_target_schema_for(_generic_frame()))
    window = column_bound("business_date", GreaterThanOrEqual, date(2026, 4, 1))

    result = write_window_replace(
        cast(Catalog, _FakeCatalog(table)),
        table_identifier="silver.example",
        schema_path="/unused.csv",
        frame=frame,
        key_cols=("business_date", "slot"),
        overwrite_filter=window,
        execution_id="exec-1",
    )

    assert table.overwrite_calls == []
    assert result.rows_written == 0


def test_write_window_replace_deletes_the_window_for_an_empty_frame_when_asked() -> (
    None
):
    """A sparse table whose window now holds no rows must not keep stale ones."""
    # Arrange
    frame = _generic_frame(rows=0)
    table = _FakeTable(_target_schema_for(_generic_frame()))
    window = column_bound("business_date", GreaterThanOrEqual, date(2026, 4, 1))

    # Act
    result = write_window_replace(
        cast(Catalog, _FakeCatalog(table)),
        table_identifier="silver.example",
        schema_path="/unused.csv",
        frame=frame,
        key_cols=("business_date", "slot"),
        overwrite_filter=window,
        execution_id="exec-1",
        replace_when_empty=True,
    )

    # Assert
    assert table.delete_calls == [window]
    assert table.overwrite_calls == []
    assert result.rows_written == 0


def test_write_window_replace_leaves_the_table_alone_without_a_window_when_empty() -> (
    None
):
    """No window means nothing was scanned, so there is nothing to clear."""
    # Arrange
    table = _FakeTable(_target_schema_for(_generic_frame()))

    # Act
    result = write_window_replace(
        cast(Catalog, _FakeCatalog(table)),
        table_identifier="silver.example",
        schema_path="/unused.csv",
        frame=_generic_frame(rows=0),
        key_cols=("business_date", "slot"),
        overwrite_filter=None,
        execution_id="exec-1",
        replace_when_empty=True,
    )

    # Assert
    assert table.delete_calls == []
    assert result.rows_written == 0


def test_write_window_replace_raises_without_a_window_for_a_nonempty_frame() -> None:
    frame = _generic_frame()
    table = _FakeTable(_target_schema_for(frame))

    with pytest.raises(ValueError, match="without a delivery window"):
        write_window_replace(
            cast(Catalog, _FakeCatalog(table)),
            table_identifier="silver.example",
            schema_path="/unused.csv",
            frame=frame,
            key_cols=("business_date", "slot"),
            overwrite_filter=None,
            execution_id="exec-1",
        )


def test_write_window_replace_rejects_duplicate_business_keys() -> None:
    """upsert() used to reject duplicate keys; overwrite must keep that guard."""
    frame = pl.DataFrame(
        {
            "business_date": [date(2026, 4, 1), date(2026, 4, 1)],
            "slot": [1, 1],
            "value": [Decimal("10.000"), Decimal("11.000")],
            "source_data": ["raw/a.csv", "raw/a.csv"],
        }
    )
    table = _FakeTable(_target_schema_for(frame))
    window = column_bound("business_date", GreaterThanOrEqual, date(2026, 4, 1))

    with pytest.raises(ValueError, match="duplicate"):
        write_window_replace(
            cast(Catalog, _FakeCatalog(table)),
            table_identifier="silver.example",
            schema_path="/unused.csv",
            frame=frame,
            key_cols=("business_date", "slot"),
            overwrite_filter=window,
            execution_id="exec-1",
        )
    assert table.overwrite_calls == []


def test_ensure_unique_keys_accepts_distinct_keys() -> None:
    frame = _generic_frame()

    ensure_unique_keys(
        frame, key_cols=("business_date", "slot"), table_identifier="silver.t"
    )


def test_ensure_unique_keys_rejects_duplicate_keys() -> None:
    frame = pl.DataFrame(
        {
            "business_date": [date(2026, 4, 1), date(2026, 4, 1)],
            "slot": [1, 1],
        }
    )

    with pytest.raises(ValueError, match="duplicate"):
        ensure_unique_keys(
            frame, key_cols=("business_date", "slot"), table_identifier="silver.t"
        )


# --- date_window() ----------------------------------------------------------


def _between(column: str, low: date, high: date) -> BooleanExpression:
    return And(
        column_bound(column, GreaterThanOrEqual, low),
        column_bound(column, LessThanOrEqual, high),
    )


def test_date_window_uses_the_requested_range_when_given() -> None:
    staged = pl.DataFrame({"d": [date(2026, 1, 1)]})

    window = date_window(
        "d", staged, from_date=date(2026, 12, 7), to_date=date(2026, 12, 13)
    )

    assert window == _between("d", date(2026, 12, 7), date(2026, 12, 13))


def test_date_window_without_to_date_is_the_one_day() -> None:
    window = date_window("d", pl.DataFrame({"d": []}), from_date=date(2026, 12, 7))

    assert window == _between("d", date(2026, 12, 7), date(2026, 12, 7))


def test_date_window_falls_back_to_the_staged_dates() -> None:
    staged = pl.DataFrame({"d": [date(2026, 12, 9), date(2026, 12, 7)]})

    assert date_window("d", staged) == _between(
        "d", date(2026, 12, 7), date(2026, 12, 9)
    )


def test_date_window_is_none_with_no_range_and_nothing_staged() -> None:
    empty = pl.DataFrame({"d": []}, schema={"d": pl.Date})

    assert date_window("d", empty) is None


class _ConflictingTable(_FakeTable):
    """Refuses its first write as another writer's commit would on Basin."""

    def __init__(self, schema: pa.Schema, error: Exception) -> None:
        super().__init__(schema)
        self._error: Exception | None = error

    def _refuse_once(self) -> None:
        if self._error is not None:
            error, self._error = self._error, None
            raise error

    def overwrite(self, df: pa.Table, overwrite_filter: object = None, **_: object):
        self._refuse_once()
        super().overwrite(df, overwrite_filter)

    def delete(self, delete_filter: object = None, **_: object):
        self._refuse_once()
        super().delete(delete_filter)


class _CountingCatalog(_FakeCatalog):
    def __init__(self, table: _FakeTable) -> None:
        super().__init__(table)
        self.loads = 0

    def load_table(self, _identifier: str) -> _FakeTable:
        self.loads += 1
        return super().load_table(_identifier)


@pytest.fixture
def _no_backoff(monkeypatch) -> None:
    monkeypatch.setattr("common.iceberg.commit_retry._BACKOFF_BASE_SECONDS", 0.0)


@pytest.mark.usefixtures("_no_backoff")
@pytest.mark.parametrize(
    "error",
    [CommitFailedException("stale metadata"), ValidationException("window changed")],
)
def test_a_window_replace_that_lost_a_race_loads_the_table_again(
    error: Exception,
) -> None:
    # Basin migration P2: another writer committed first, so the replace runs
    # again from a fresh load instead of failing the run.
    frame = _generic_frame()
    table = _ConflictingTable(_target_schema_for(frame), error)
    catalog = _CountingCatalog(table)
    window = column_bound("business_date", GreaterThanOrEqual, date(2026, 4, 1))

    result = write_window_replace(
        cast(Catalog, catalog),
        table_identifier="silver.example",
        schema_path="/unused.csv",
        frame=frame,
        key_cols=("business_date", "slot"),
        overwrite_filter=window,
        execution_id="exec-1",
    )

    assert catalog.loads == 2
    assert [f for _, f in table.overwrite_calls] == [window]
    assert result.rows_written == 2


@pytest.mark.usefixtures("_no_backoff")
def test_clearing_an_empty_window_is_retried_too() -> None:
    table = _ConflictingTable(
        _target_schema_for(_generic_frame()), CommitFailedException("stale")
    )
    catalog = _CountingCatalog(table)
    window = column_bound("business_date", GreaterThanOrEqual, date(2026, 4, 1))

    write_window_replace(
        cast(Catalog, catalog),
        table_identifier="silver.example",
        schema_path="/unused.csv",
        frame=_generic_frame(rows=0),
        key_cols=("business_date", "slot"),
        overwrite_filter=window,
        execution_id="exec-1",
        replace_when_empty=True,
    )

    assert catalog.loads == 2
    assert table.delete_calls == [window]
