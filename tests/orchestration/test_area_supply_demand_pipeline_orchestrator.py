from __future__ import annotations

from datetime import UTC, date, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from common.iceberg_window_write import WindowWriteResult
from orchestration import pipeline_run_log
from orchestration import pl_area_supply_demand as pipeline
from pipeline.area_supply_demand.source_to_raw_area_supply_demand import MonthResult


class _Scraper:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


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
        statuses={"202611": "saved", "202612": "skipped"},
        silver_rows=2880,
        newest_value_date=date(2026, 12, 27),
    )

    def to_raw(**kw: Any) -> list[MonthResult]:
        state.raw_calls.append(kw)
        return [
            MonthResult(kw["area"], ym, state.statuses[ym])  # type: ignore[arg-type]
            for ym in kw["months"]
        ]

    def to_bronze(**kw: Any) -> int:
        state.bronze_calls.append(kw)
        return 1440

    def to_silver(**kw: Any) -> Any:
        state.silver_calls.append(kw)
        return SimpleNamespace(
            execution_id=kw["execution_id"],
            write=WindowWriteResult(
                "silver.area_supply_demand_tokyo", state.silver_rows
            ),
            newest_value_date=state.newest_value_date,
        )

    monkeypatch.setattr(pipeline, "run_source_to_raw_area_supply_demand", to_raw)
    monkeypatch.setattr(pipeline, "run_raw_to_bronze_area_supply_demand", to_bronze)
    monkeypatch.setattr(pipeline, "run_bronze_to_silver_area_supply_demand", to_silver)
    monkeypatch.setattr(pipeline, "AreaSupplyDemandScraper", lambda: state.scraper)
    monkeypatch.setattr(pipeline, "ObjectStorageClient", lambda: "client")
    # 09:13 JST on Monday 2026-12-28, when that day's run really started.
    now = datetime(2026, 12, 28, 0, 13, tzinfo=UTC)
    monkeypatch.setattr(pipeline, "get_now_utc", lambda: now)
    return state


def _run(
    months: tuple[str, ...] = ("202611", "202612"), area: str = "tokyo"
) -> list[Any]:
    return pipeline.run_area_supply_demand_orchestrated_pipeline(
        area=area, months=months, bucket_name="bucket", catalog_name="catalog"
    )


def test_one_raw_step_per_month_then_bronze_and_silver(steps) -> None:
    results = _run()

    assert [r.name for r in results] == [
        "source_to_raw",
        "source_to_raw",
        "raw_to_bronze",
        "bronze_to_silver",
    ]
    assert [r.status for r in results] == ["success", "skipped", "success", "success"]
    assert steps.scraper.closed is True


def test_every_layer_gets_the_run_id_the_run_log_records(steps, run_log) -> None:
    _run()

    run_id = run_log[0]["run_id"]
    assert run_log[0]["pipeline_name"] == "area_supply_demand_tokyo"
    assert run_log[0]["target_scope"] == "months=202611..202612, silver=all dates"
    assert steps.raw_calls[0]["execution_id"] == run_id
    assert steps.bronze_calls[0]["execution_id"] == run_id
    assert steps.silver_calls[0]["execution_id"] == run_id


def test_a_month_not_published_yet_is_not_a_failure(steps) -> None:
    steps.statuses["202612"] = "not_published"

    results = _run()

    assert not any(r.status == "failed" for r in results)
    assert len(steps.silver_calls) == 1


def test_a_failed_month_stops_before_bronze_and_is_recorded(steps, run_log) -> None:
    steps.statuses["202611"] = "failed"

    results = _run()

    assert [r.status for r in results] == ["failed", "skipped"]
    assert steps.bronze_calls == []
    assert steps.silver_calls == []
    assert run_log[0]["results"] == results


def test_a_silver_rebuild_that_wrote_nothing_fails_the_step(steps) -> None:
    steps.silver_rows = 0

    results = _run()

    assert results[-1].status == "failed"
    assert "no rows reached silver.area_supply_demand_tokyo" in results[-1].detail


@pytest.mark.parametrize(
    ("area", "newest", "status"),
    [
        ("tokyo", date(2026, 12, 25), "success"),
        ("tokyo", date(2026, 12, 24), "failed"),
        # Hokkaido's file is updated on Mondays, after this run.
        ("hokkaido", date(2026, 12, 20), "success"),
        ("hokkaido", date(2026, 12, 13), "success"),
        ("hokkaido", date(2026, 12, 12), "failed"),
        ("tohoku", date(2026, 10, 31), "success"),
        ("tokyo", None, "failed"),
    ],
)
def test_values_older_than_the_areas_limit_fail_the_step(
    steps, area, newest, status
) -> None:
    """Every row can be there, blank to the month's end; only values tell."""
    steps.newest_value_date = newest

    results = _run(area=area)

    assert results[-1].status == status


def test_a_backfill_of_older_months_is_not_judged_for_freshness(steps) -> None:
    steps.newest_value_date = date(2026, 11, 30)
    steps.statuses = {"202610": "saved", "202611": "saved"}

    results = _run(("202610", "202611"))

    assert results[-1].status == "success"


def test_no_month_is_refused() -> None:
    with pytest.raises(ValueError, match="at least one month"):
        _run(())
