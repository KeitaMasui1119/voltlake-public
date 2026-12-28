from __future__ import annotations

from datetime import date, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from common.iceberg_window_write import WindowWriteResult
from common.raw_ingestion_log import NoSnapshotFoundError
from orchestration import pl_power_usage as pipeline
from pipeline.power_usage.raw_to_bronze_power_usage import PowerUsageRangeResult

TABLES = ("daily_summary", "hourly", "interval5")
SLOTS = {"hourly": 24, "interval5": 288}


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


def _kwargs(**overrides: Any) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "area": "hokuriku",
        "bucket_name": "bucket",
        "from_date": date(2026, 12, 1),
        "to_date": None,
        "catalog_name": "catalog",
        "allow_duplicate_source": False,
        "silver_from_date": None,
        "silver_to_date": None,
        "silver_all_dates": False,
    }
    kwargs.update(overrides)
    return kwargs


@pytest.fixture(autouse=True)
def run_log(monkeypatch) -> list[dict[str, Any]]:
    """Capture run log writes so no test reaches a live catalog."""
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(
        pipeline, "record_pipeline_run", lambda **kw: calls.append(kw) or len(kw)
    )
    return calls


@pytest.fixture
def steps(monkeypatch) -> SimpleNamespace:
    """Stub every layer; the namespace records what each one was called with."""
    state = SimpleNamespace(
        scraper=_Scraper(),
        raw_calls=[],
        bronze_calls=[],
        silver_calls=[],
        raw_skipped=False,
        bronze_error=None,
        missing={},
        demand={},
    )
    monkeypatch.setattr(pipeline, "ObjectStorageClient", lambda: "client")
    monkeypatch.setattr(pipeline, "PowerUsageScraper", lambda _config: state.scraper)

    def raw(**kw: Any) -> Any:
        state.raw_calls.append(kw)
        return SimpleNamespace(
            skipped=state.raw_skipped,
            target_date=kw["target_date"],
            sha256="abcdef0123",
            snapshot_prefix=None if state.raw_skipped else "raw/prefix",
        )

    def bronze(**kw: Any) -> PowerUsageRangeResult:
        state.bronze_calls.append(kw)
        if state.bronze_error is not None:
            raise state.bronze_error
        return PowerUsageRangeResult(
            row_counts=dict.fromkeys(TABLES, 1), target_dates=[kw["from_date"]]
        )

    def silver(**kw: Any) -> Any:
        state.silver_calls.append(kw)
        return SimpleNamespace(
            execution_id=kw["execution_id"],
            writes={t: WindowWriteResult(f"silver.{t}", 5) for t in TABLES},
            written_dates={
                t: _days(kw["from_date"], kw["to_date"]) - state.missing.get(t, set())
                for t in TABLES
            },
            demand_counts={
                t: {
                    day: state.demand.get((t, day), slots)
                    for day in _days(kw["from_date"], kw["to_date"])
                    - state.missing.get(t, set())
                }
                for t, slots in SLOTS.items()
            },
        )

    monkeypatch.setattr(pipeline, "run_source_to_raw_power_usage", raw)
    monkeypatch.setattr(pipeline, "run_raw_to_bronze_power_usage_range", bronze)
    monkeypatch.setattr(pipeline, "run_bronze_to_silver_power_usage", silver)
    return state


def test_runs_raw_bronze_silver_for_one_day_and_closes_the_scraper(steps) -> None:
    results = pipeline.run_power_usage_orchestrated_pipeline(**_kwargs())

    assert [r.name for r in results] == [
        "source_to_raw",
        "raw_to_bronze",
        "bronze_to_silver",
    ]
    assert all(r.status == "success" for r in results)
    assert steps.scraper.closed is True


def test_bronze_reads_the_ingestion_log_for_the_area(steps) -> None:
    pipeline.run_power_usage_orchestrated_pipeline(**_kwargs(area="chubu"))

    call = steps.bronze_calls[0]
    assert call["area"] == "chubu"
    assert call["skip_if_exists"] is True
    assert call["from_date"] == date(2026, 12, 1)
    assert call["to_date"] == date(2026, 12, 1)


def test_allow_duplicate_source_turns_off_the_bronze_skip(steps) -> None:
    pipeline.run_power_usage_orchestrated_pipeline(
        **_kwargs(allow_duplicate_source=True)
    )

    assert steps.bronze_calls[0]["skip_if_exists"] is False


def test_a_multi_day_range_loops_raw_but_runs_bronze_and_silver_once(steps) -> None:
    results = pipeline.run_power_usage_orchestrated_pipeline(
        **_kwargs(from_date=date(2026, 12, 1), to_date=date(2026, 12, 3))
    )

    assert [c["target_date"] for c in steps.raw_calls] == [
        date(2026, 12, 1),
        date(2026, 12, 2),
        date(2026, 12, 3),
    ]
    assert len(steps.bronze_calls) == 1
    assert steps.bronze_calls[0]["from_date"] == date(2026, 12, 1)
    assert steps.bronze_calls[0]["to_date"] == date(2026, 12, 3)
    assert len(steps.silver_calls) == 1
    assert steps.silver_calls[0]["from_date"] == date(2026, 12, 1)
    assert steps.silver_calls[0]["to_date"] == date(2026, 12, 3)
    assert [r.name for r in results] == [
        *["source_to_raw"] * 3,
        "raw_to_bronze",
        "bronze_to_silver",
    ]


def test_a_raw_failure_partway_leaves_bronze_untouched(monkeypatch, steps) -> None:
    """The days already saved stay pending, so a rerun ingests them together."""
    original = pipeline.run_source_to_raw_power_usage

    def fails_on_the_second_day(**kw: Any) -> Any:
        if kw["target_date"] == date(2026, 12, 2):
            raise ConnectionError("source unreachable")
        return original(**kw)

    monkeypatch.setattr(
        pipeline, "run_source_to_raw_power_usage", fails_on_the_second_day
    )

    with pytest.raises(ConnectionError):
        pipeline.run_power_usage_orchestrated_pipeline(
            **_kwargs(to_date=date(2026, 12, 3))
        )

    assert steps.bronze_calls == []
    assert steps.scraper.closed is True


def test_unchanged_raw_snapshot_is_reported_as_skipped(steps) -> None:
    steps.raw_skipped = True

    results = pipeline.run_power_usage_orchestrated_pipeline(**_kwargs())

    assert results[0].name == "source_to_raw"
    assert results[0].status == "skipped"


def test_no_unprocessed_snapshot_skips_bronze_and_still_runs_silver(steps) -> None:
    steps.bronze_error = NoSnapshotFoundError("No unprocessed latest snapshot found")

    results = pipeline.run_power_usage_orchestrated_pipeline(**_kwargs())

    assert results[1].name == "raw_to_bronze"
    assert results[1].status == "skipped"
    assert len(steps.silver_calls) == 1


def test_silver_detail_reports_rows_written_per_table(steps) -> None:
    results = pipeline.run_power_usage_orchestrated_pipeline(**_kwargs())

    detail = results[-1].detail
    assert all(f"silver.{t}=5" in detail for t in TABLES)


def test_a_day_missing_from_one_table_fails_the_silver_step(steps) -> None:
    """The other tables and days hide it from any total."""
    steps.missing = {TABLES[1]: {date(2026, 12, 2)}}

    results = pipeline.run_power_usage_orchestrated_pipeline(
        **_kwargs(to_date=date(2026, 12, 3))
    )

    assert results[-1].status == "failed"
    assert f"no rows reached silver.{TABLES[1]} for 2026-12-02" in results[-1].detail
    assert f"silver.{TABLES[0]} for" not in results[-1].detail


@pytest.mark.parametrize("table", ["hourly", "interval5"])
def test_a_day_without_any_demand_value_fails_the_silver_step(steps, table) -> None:
    """Its rows are all there: the unpivot writes blank slots too."""
    steps.demand = {(table, date(2026, 12, 2)): 0}

    results = pipeline.run_power_usage_orchestrated_pipeline(
        **_kwargs(to_date=date(2026, 12, 3))
    )

    assert results[-1].status == "failed"
    assert f"no demand value in silver.{table} for 2026-12-02" in results[-1].detail
    assert "for 2026-12-01" not in results[-1].detail


def test_a_partly_blank_day_is_reported_but_does_not_fail(steps) -> None:
    steps.demand = {("interval5", date(2026, 12, 1)): 287}

    results = pipeline.run_power_usage_orchestrated_pipeline(**_kwargs())

    assert results[-1].status == "success"
    assert "silver.interval5 for 2026-12-01 (287 of 288)" in results[-1].detail


def test_a_blank_day_outside_the_download_does_not_fail(steps) -> None:
    """A wide rebuild may pass over old days this run did not fetch."""
    steps.demand = {("hourly", date(2026, 11, 20)): 0}

    results = pipeline.run_power_usage_orchestrated_pipeline(
        **_kwargs(silver_from_date=date(2026, 11, 1), silver_to_date=date(2026, 12, 1))
    )

    assert results[-1].status == "success"


def test_all_dates_rebuilds_every_date(steps, run_log) -> None:
    pipeline.run_power_usage_orchestrated_pipeline(**_kwargs(silver_all_dates=True))

    assert steps.silver_calls[0]["from_date"] is None
    assert steps.silver_calls[0]["to_date"] is None
    assert run_log[0]["target_scope"] == "all dates"


def test_one_run_id_is_shared_by_every_layer_and_the_run_log(steps, run_log) -> None:
    results = pipeline.run_power_usage_orchestrated_pipeline(**_kwargs())

    run_id = run_log[0]["run_id"]
    assert run_id
    assert steps.raw_calls[0]["execution_id"] == run_id
    assert steps.bronze_calls[0]["execution_id"] == run_id
    assert steps.silver_calls[0]["execution_id"] == run_id
    assert run_log[0]["pipeline_name"] == "power_usage_hokuriku"
    assert run_log[0]["results"] == results
    assert all(r.duration_seconds is not None for r in results)


def test_default_from_date_is_yesterday_in_jst(monkeypatch, steps) -> None:
    monkeypatch.setattr(
        pipeline, "resolve_default_target_date", lambda _now: date(2026, 12, 9)
    )

    pipeline.run_power_usage_orchestrated_pipeline(**_kwargs(from_date=None))

    assert steps.raw_calls[0]["target_date"] == date(2026, 12, 9)


def test_unknown_area_is_rejected_before_any_step_runs(steps) -> None:
    with pytest.raises(ValueError, match="Unknown power_usage area"):
        pipeline.run_power_usage_orchestrated_pipeline(**_kwargs(area="nowhere"))

    assert steps.raw_calls == []


def test_a_raw_failure_is_recorded_in_the_run_log_and_reraised(
    monkeypatch, steps, run_log
) -> None:
    def boom(**_: Any) -> Any:
        raise ConnectionError("source unreachable")

    monkeypatch.setattr(pipeline, "run_source_to_raw_power_usage", boom)

    with pytest.raises(ConnectionError, match="source unreachable"):
        pipeline.run_power_usage_orchestrated_pipeline(**_kwargs())

    assert len(run_log) == 1
    failed = run_log[0]["results"][-1]
    assert failed.name == "source_to_raw"
    assert failed.status == "failed"
    assert "ConnectionError" in failed.detail
    assert failed.duration_seconds is not None
    assert steps.scraper.closed is True


def test_a_silver_failure_keeps_the_earlier_steps_in_the_run_log(
    monkeypatch, steps, run_log
) -> None:
    def boom(**_: Any) -> Any:
        raise RuntimeError("catalog down")

    monkeypatch.setattr(pipeline, "run_bronze_to_silver_power_usage", boom)

    with pytest.raises(RuntimeError, match="catalog down"):
        pipeline.run_power_usage_orchestrated_pipeline(**_kwargs())

    names = [r.name for r in run_log[0]["results"]]
    statuses = [r.status for r in run_log[0]["results"]]
    assert names == ["source_to_raw", "raw_to_bronze", "bronze_to_silver"]
    assert statuses == ["success", "success", "failed"]


def test_a_bronze_parse_error_fails_the_run_instead_of_skipping(steps, run_log) -> None:
    steps.bronze_error = ValueError("Expected 9 blocks, got 3")

    with pytest.raises(ValueError, match="Expected 9 blocks"):
        pipeline.run_power_usage_orchestrated_pipeline(**_kwargs())

    failed = run_log[0]["results"][-1]
    assert failed.name == "raw_to_bronze"
    assert failed.status == "failed"
    assert steps.silver_calls == []
