from __future__ import annotations

import argparse
from typing import Any

import pytest

from cli.commands import gold
from orchestration.pipeline_result import PipelineStepResult


@pytest.fixture
def parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser()
    gold._configure(parser)
    return parser


def _run(
    monkeypatch: pytest.MonkeyPatch,
    parser: argparse.ArgumentParser,
    outcomes: dict[str, str | Exception],
) -> tuple[list[dict[str, Any]], int]:
    """The orchestrator calls made for the datasets, and the exit code."""
    calls: list[dict[str, Any]] = []

    def orchestrate(**kw: Any) -> list[PipelineStepResult]:
        calls.append(kw)
        outcome = outcomes[kw["dataset"]]
        if isinstance(outcome, Exception):
            raise outcome
        return [PipelineStepResult(name="dbt_build", status=outcome, detail="")]

    monkeypatch.setattr(gold, "run_gold_orchestrated_pipeline", orchestrate)
    args = parser.parse_args(["--dataset", "occto_area_demand", "--catalog", "c"])
    # The names used here need not exist: the parser's choices are tested below.
    args.dataset = list(outcomes)
    try:
        gold._handle(args, parser)
    except SystemExit as stop:
        assert isinstance(stop.code, int)
        return calls, stop.code
    return calls, 0


def test_an_unknown_dataset_is_refused(parser: argparse.ArgumentParser) -> None:
    with pytest.raises(SystemExit):
        parser.parse_args(["--dataset", "nope"])


def test_every_dataset_runs_on_the_given_catalog(monkeypatch, parser) -> None:
    calls, exit_code = _run(monkeypatch, parser, {"one": "success", "two": "success"})

    assert [call["dataset"] for call in calls] == ["one", "two"]
    assert {call["catalog_name"] for call in calls} == {"c"}
    assert {call["allow_shrink"] for call in calls} == {False}
    assert exit_code == 0


@pytest.mark.parametrize("failure", ["failed", RuntimeError("boom")])
def test_a_failed_dataset_does_not_stop_the_next_but_fails_the_command(
    monkeypatch, parser, failure
) -> None:
    calls, exit_code = _run(monkeypatch, parser, {"one": failure, "two": "success"})

    assert [call["dataset"] for call in calls] == ["one", "two"]
    assert exit_code == 1
