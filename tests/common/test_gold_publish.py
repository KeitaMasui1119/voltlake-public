from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace
from typing import Any

import polars as pl
import pytest
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import AlwaysTrue

from common import gold_publish
from common.gold_publish import (
    GoldPublishError,
    check_columns,
    key_columns,
    publish_gold_table,
)

HEADER = (
    "field_id,name,type,is_identifier,required,doc,"
    "partition_transform,source_name,comment\n"
)


@pytest.fixture
def schema_root(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    (tmp_path / "demand").mkdir()
    (tmp_path / "demand" / "demand_daily.csv").write_text(
        HEADER
        + "1,target_date,date,TRUE,TRUE,Date,,,\n"
        + "2,area_name,string,TRUE,TRUE,Area,,,\n"
        + "3,demand_mwh,double,FALSE,FALSE,Demand,,,\n",
        encoding="utf-8",
    )
    monkeypatch.setattr(gold_publish, "GOLD_SCHEMA_ROOT", tmp_path)
    return tmp_path


class _Catalog:
    """A catalog whose only table holds ``rows`` rows (None: no such table)."""

    def __init__(self, rows: int | None) -> None:
        self._rows = rows

    def load_table(self, identifier: str) -> Any:
        if self._rows is None:
            raise NoSuchTableError(identifier)
        return SimpleNamespace(scan=lambda: SimpleNamespace(count=lambda: self._rows))


@pytest.fixture
def writes(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(
        gold_publish, "write_window_replace", lambda _catalog, **kw: calls.append(kw)
    )
    return calls


def _frame(rows: int) -> pl.DataFrame:
    return pl.DataFrame(
        {
            "target_date": ["2026-12-28"] * rows,
            "area_name": [f"area{n}" for n in range(rows)],
            "demand_mwh": [1.0] * rows,
        }
    )


def _publish(published: int | None, built: int, **options: Any) -> None:
    publish_gold_table(
        _Catalog(published),  # type: ignore[arg-type]
        dataset="demand",
        table="demand_daily",
        frame=_frame(built),
        source_data="silver.demand",
        execution_id="run",
        **options,
    )


def test_the_whole_table_is_replaced_under_the_csvs_key(schema_root, writes) -> None:
    _publish(published=10, built=10)

    [call] = writes
    assert call["table_identifier"] == "gold.demand_daily"
    assert call["overwrite_filter"] == AlwaysTrue()
    assert call["key_cols"] == ("area_name", "target_date")
    assert call["execution_id"] == "run"
    assert call["frame"]["source_data"].unique().to_list() == ["silver.demand"]


@pytest.mark.parametrize(("published", "built"), [(None, 1), (0, 1), (100, 90)])
def test_a_new_or_barely_smaller_table_is_published(
    schema_root, writes, published, built
) -> None:
    _publish(published=published, built=built)

    assert len(writes) == 1


@pytest.mark.parametrize(("published", "built"), [(None, 0), (100, 89)])
def test_an_empty_or_shrunken_build_is_refused(
    schema_root, writes, published, built
) -> None:
    with pytest.raises(GoldPublishError):
        _publish(published=published, built=built)

    assert writes == []


def test_allow_shrink_publishes_a_smaller_table_but_never_an_empty_one(
    schema_root, writes
) -> None:
    _publish(published=100, built=1, allow_shrink=True)
    with pytest.raises(GoldPublishError, match="empty"):
        _publish(published=100, built=0, allow_shrink=True)

    assert len(writes) == 1


def test_a_model_that_drifted_from_its_csv_is_refused(schema_root) -> None:
    drifted = _frame(1).rename({"demand_mwh": "demand"})

    with pytest.raises(GoldPublishError) as error:
        check_columns(drifted, schema_root / "demand" / "demand_daily.csv")

    assert "only in the model ['demand']" in str(error.value)
    assert "only in the CSV ['demand_mwh']" in str(error.value)


def test_a_csv_without_identifiers_is_refused(tmp_path: Path) -> None:
    path = tmp_path / "keyless.csv"
    path.write_text(HEADER + "1,a,int,FALSE,FALSE,A,,,\n", encoding="utf-8")

    with pytest.raises(GoldPublishError, match="is_identifier"):
        key_columns(path)
