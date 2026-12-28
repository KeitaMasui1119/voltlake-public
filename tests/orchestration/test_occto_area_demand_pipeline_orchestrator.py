from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from common.iceberg_window_write import WindowWriteResult
from orchestration import pipeline_run_log
from orchestration import pl_occto_area_demand_actuals as pipeline


class _Scraper:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


def _days(from_date: date | None, to_date: date | None) -> frozenset[date]:
    """Every day of a silver window; the stub's healthy answer."""
    if from_date is None or to_date is None:
        return frozenset({date(2026, 12, 1)})
    count = (to_date - from_date).days + 1
    return frozenset(from_date + timedelta(days=n) for n in range(count))


@pytest.fixture(autouse=True)
def run_log(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(
        pipeline_run_log,
        "record_pipeline_run",
        lambda **kw: calls.append(kw) or len(kw["results"]),
    )
    return calls


@pytest.fixture
def steps(monkeypatch: pytest.MonkeyPatch) -> SimpleNamespace:
    state = SimpleNamespace(
        scraper=_Scraper(),
        raw_calls=[],
        bronze_calls=[],
        silver_calls=[],
        rows=240,
        raw_error=None,
        missing=set(),
    )

    def to_raw(client: Any, scraper: Any, bucket: str, **kw: Any) -> Any:
        state.raw_calls.append(kw)
        if state.raw_error is not None:
            raise state.raw_error
        return SimpleNamespace(
            object_key="raw/occto/area_demand_actuals/x.csv",
            sha256="abc",
            content_length=1000,
        )

    def to_bronze(**kw: Any) -> int:
        state.bronze_calls.append(kw)
        return state.rows

    def to_silver(**kw: Any) -> Any:
        state.silver_calls.append(kw)
        return SimpleNamespace(
            execution_id=kw["execution_id"],
            write=WindowWriteResult("silver.occto_area_demand_actuals", 1680),
            written_dates=_days(kw["from_date"], kw["to_date"]) - state.missing,
        )

    monkeypatch.setattr(pipeline, "run_source_to_raw_occto_area_demand_actuals", to_raw)
    monkeypatch.setattr(
        pipeline, "run_raw_to_bronze_occto_area_demand_actuals", to_bronze
    )
    monkeypatch.setattr(
        pipeline, "run_bronze_to_silver_occto_area_demand_actuals", to_silver
    )
    monkeypatch.setattr(pipeline, "OcctoAreaDemandScraper", lambda: state.scraper)
    monkeypatch.setattr(pipeline, "ObjectStorageClient", lambda: "client")
    return state


def _run(
    from_date: date = date(2026, 12, 20), to_date: date = date(2026, 12, 26)
) -> list[Any]:
    return pipeline.run_occto_area_demand_orchestrated_pipeline(
        from_date=from_date,
        to_date=to_date,
        bucket_name="bucket",
        catalog_name="catalog",
    )


def test_runs_raw_bronze_silver_over_the_same_dates(steps) -> None:
    results = _run()

    assert [r.name for r in results] == [
        "source_to_raw",
        "raw_to_bronze",
        "bronze_to_silver",
    ]
    assert all(r.status == "success" for r in results)
    assert steps.raw_calls[0]["from_date"] == date(2026, 12, 20)
    assert steps.silver_calls[0]["from_date"] == date(2026, 12, 20)
    assert steps.silver_calls[0]["to_date"] == date(2026, 12, 26)
    assert steps.scraper.closed is True


def test_every_layer_gets_the_run_id_the_run_log_records(steps, run_log) -> None:
    _run()

    run_id = run_log[0]["run_id"]
    assert run_log[0]["pipeline_name"] == "occto_area_demand_actuals"
    assert run_log[0]["target_scope"] == "target_date=2026-12-20..2026-12-26"
    assert steps.raw_calls[0]["execution_id"] == run_id
    assert steps.bronze_calls[0]["execution_id"] == run_id
    assert steps.silver_calls[0]["execution_id"] == run_id


@pytest.mark.parametrize(
    ("missing", "status"),
    [(date(2026, 12, 25), "failed"), (date(2026, 12, 26), "success")],
)
def test_only_yesterday_may_be_missing_from_the_download(
    monkeypatch, steps, missing, status
) -> None:
    """05:40 JST on 12-27. An unpublished day is left out of the CSV, no error."""
    now = datetime(2026, 12, 26, 20, 40, tzinfo=UTC)
    monkeypatch.setattr(pipeline, "get_now_utc", lambda: now)
    steps.missing = {missing}

    results = _run()

    assert results[-1].status == status
    reason = f"for {missing.isoformat()}"
    assert (reason in results[-1].detail) == (status == "failed")


def test_no_changed_row_is_a_skip(steps) -> None:
    steps.rows = 0

    results = _run()

    assert [r.status for r in results] == ["success", "skipped", "success"]


def test_a_download_that_raises_is_recorded_and_re_raised(steps, run_log) -> None:
    steps.raw_error = ConnectionError("occto down")

    with pytest.raises(ConnectionError):
        _run()

    assert [r.status for r in run_log[0]["results"]] == ["failed"]
    assert steps.scraper.closed is True
    assert steps.bronze_calls == []


def test_more_than_31_days_is_refused_before_any_request(steps) -> None:
    with pytest.raises(ValueError):
        _run(date(2026, 11, 1), date(2026, 12, 26))
    assert steps.raw_calls == []
