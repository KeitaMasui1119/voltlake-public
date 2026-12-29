"""The gold orchestrator's control flow, with dbt and the catalog replaced.

tests/e2e/test_gold_e2e.py runs the same path for real.
"""

from __future__ import annotations

from collections.abc import Sequence
from datetime import date
from types import SimpleNamespace
from typing import Any

import polars as pl
import pytest

from common.dbt_project import DbtWorkspace
from common.iceberg_window_write import WindowWriteResult
from orchestration import pipeline_run_log
from orchestration import pl_gold as pipeline

SOURCE_ID = "source.v.silver.demand"


def _mart(name: str) -> dict[str, Any]:
    return {
        "resource_type": "model",
        "name": name,
        "fqn": ["voltlake", "marts", "demand", name],
        "schema": "gold",
    }


MANIFEST = {
    "nodes": {"model.v.a": _mart("a"), "model.v.b": _mart("b")},
    "sources": {
        SOURCE_ID: {
            "source_name": "silver",
            "identifier": "demand",
            "schema": "silver",
        }
    },
    "parent_map": {"model.v.a": [SOURCE_ID], "model.v.b": [SOURCE_ID]},
}


@pytest.fixture
def state(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    state = SimpleNamespace(
        dbt=[],
        mounted=[],
        published=[],
        run_log=[],
        exit_codes={"parse": 0, "build": 0},
        statuses={"model.v.a": "success", "test.v.t": "pass"},
        publish_error=None,
    )

    def run_dbt(
        _workspace: DbtWorkspace, command: str, *arguments: str, variables: Any
    ) -> int:
        state.dbt.append((command, arguments, dict(variables)))
        return state.exit_codes[command]

    def read_artifact(_workspace: DbtWorkspace, name: str) -> Any:
        if name == "manifest":
            return MANIFEST
        return {
            "results": [
                {"unique_id": key, "status": value}
                for key, value in state.statuses.items()
            ]
        }

    def mount(_database: Any, sources: Sequence[Any], catalog_name: str) -> None:
        state.mounted.append(([s.table for s in sources], catalog_name))

    def publish(_catalog: Any, **kw: Any) -> WindowWriteResult:
        if state.publish_error is not None:
            raise state.publish_error
        state.published.append(kw)
        return WindowWriteResult(f"gold.{kw['table']}", kw["frame"].height)

    monkeypatch.setattr(pipeline, "run_dbt", run_dbt)
    monkeypatch.setattr(DbtWorkspace, "read_artifact", read_artifact)
    monkeypatch.setattr(pipeline, "_mount_into_file", mount)
    monkeypatch.setattr(
        pipeline, "read_mart", lambda _db, _mart: pl.DataFrame({"x": [1, 2]})
    )
    monkeypatch.setattr(pipeline, "get_catalog", lambda name: name)
    monkeypatch.setattr(pipeline, "publish_gold_table", publish)
    monkeypatch.setattr(
        pipeline_run_log,
        "record_pipeline_run",
        lambda **kw: state.run_log.append(kw) or len(kw["results"]),
    )
    return state


def _run(**options: Any) -> list[Any]:
    return pipeline.run_gold_orchestrated_pipeline(
        dataset="demand",
        catalog_name="catalog",
        as_of_date=date(2026, 12, 30),
        **options,
    )


def test_builds_the_dataset_then_publishes_every_mart(state) -> None:
    results = _run()

    assert [r.name for r in results] == ["dbt_build", "publish_a", "publish_b"]
    assert all(r.status == "success" for r in results)
    assert state.mounted == [(["demand"], "catalog")]
    variables = {"as_of_date": "2026-12-30"}
    assert state.dbt == [
        ("parse", (), variables),
        ("build", ("--select", "+marts.demand"), variables),
    ]


def test_the_rows_and_the_run_log_carry_the_same_run_id(state) -> None:
    _run()

    [logged] = state.run_log
    assert logged["pipeline_name"] == "gold_demand"
    assert {kw["execution_id"] for kw in state.published} == {logged["run_id"]}
    assert {kw["source_data"] for kw in state.published} == {"silver.demand"}


def test_a_failing_test_publishes_nothing_and_is_named(state) -> None:
    state.exit_codes["build"] = 1
    state.statuses["test.v.t"] = "fail"

    [result] = _run()

    assert result.status == "failed"
    assert "t: fail" in result.detail
    assert state.published == []
    assert len(state.run_log) == 1


def test_a_warning_is_reported_and_still_publishes(state) -> None:
    state.statuses["test.v.t"] = "warn"

    results = _run()

    assert results[0].status == "success"
    assert "warned: t" in results[0].detail
    assert len(state.published) == 2


def test_a_project_that_does_not_parse_is_recorded_and_raised(state) -> None:
    state.exit_codes["parse"] = 2

    with pytest.raises(RuntimeError, match="dbt parse failed"):
        _run()

    assert state.run_log[0]["results"][0].status == "failed"
    assert state.published == []


def test_a_refused_publish_is_recorded_against_its_mart_and_raised(state) -> None:
    state.publish_error = ValueError("shrunk")

    with pytest.raises(ValueError, match="shrunk"):
        _run()

    steps = state.run_log[0]["results"]
    assert [(s.name, s.status) for s in steps] == [
        ("dbt_build", "success"),
        ("publish_a", "failed"),
    ]


def test_allow_shrink_reaches_the_publisher(state) -> None:
    _run(allow_shrink=True)

    assert all(kw["allow_shrink"] is True for kw in state.published)
