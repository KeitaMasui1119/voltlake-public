from __future__ import annotations

from typing import Any

import pytest

from orchestration import pipeline_run_log
from orchestration.pipeline_result import PipelineStepResult
from orchestration.recorded_run import RecordedRun


@pytest.fixture
def run_log(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(
        pipeline_run_log,
        "record_pipeline_run",
        lambda **kw: calls.append(kw) or len(kw["results"]),
    )
    return calls


def _run() -> RecordedRun:
    return RecordedRun(
        pipeline_name="hjks_outages", catalog_name="catalog", target_scope="scope"
    )


def test_each_run_gets_its_own_id() -> None:
    assert _run().run_id != _run().run_id


def test_a_finished_step_is_timed_from_its_start(run_log) -> None:
    run = _run()
    run.start("source_to_raw")
    run.finish(PipelineStepResult(name="source_to_raw", status="success", detail=""))

    step = run.results[0]
    assert step.started_at is not None
    assert step.ended_at is not None
    assert step.started_at <= step.ended_at


def test_a_failure_is_recorded_against_the_step_in_flight(run_log) -> None:
    run = _run()
    run.start("raw_to_bronze")
    run.fail(RuntimeError("boom"))

    assert run.results[0].name == "raw_to_bronze"
    assert run.results[0].status == "failed"
    assert run.results[0].detail == "RuntimeError: boom"


def test_record_writes_the_run_under_its_id(run_log) -> None:
    run = _run()
    run.start("source_to_raw")
    run.finish(PipelineStepResult(name="source_to_raw", status="success", detail=""))

    assert run.record() == 1
    assert run_log[0]["run_id"] == run.run_id
    assert run_log[0]["pipeline_name"] == "hjks_outages"
    assert run_log[0]["catalog_name"] == "catalog"
    assert run_log[0]["target_scope"] == "scope"


def test_a_run_with_no_step_writes_nothing(run_log) -> None:
    assert _run().record() == 0
    assert run_log == []
