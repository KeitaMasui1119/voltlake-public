from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from common.iceberg_window_write import WindowWriteResult
from common.raw_ingestion_log import NoSnapshotFoundError
from orchestration import pl_supply_demand_actuals as pipeline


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
        "company": "tohoku",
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
    """Replace the three layer entrypoints with fakes that record their calls."""
    state = SimpleNamespace(
        scraper=_Scraper(),
        scrape_calls=[],
        ingest_calls=[],
        silver_calls=[],
        log_lookups=[],
        raw_skipped=False,
        ingested_rows=48,
        key_error=None,
        missing=set(),
    )

    def scrape(**kw: Any) -> Any:
        state.scrape_calls.append(kw)
        return SimpleNamespace(
            skipped=state.raw_skipped,
            year=kw["year"],
            sha256="abcdef0123",
            snapshot_prefix=None if state.raw_skipped else "raw/prefix",
        )

    def ingest(**kw: Any) -> int:
        state.ingest_calls.append(kw)
        return state.ingested_rows

    def to_silver(**kw: Any) -> Any:
        state.silver_calls.append(kw)
        return SimpleNamespace(
            execution_id=kw["execution_id"],
            write=WindowWriteResult("silver.sda_tohoku", 96),
            written_dates=_days(kw["from_date"], kw["to_date"]) - state.missing,
        )

    monkeypatch.setattr(pipeline, "run_source_to_raw_supply_demand_actuals", scrape)
    monkeypatch.setattr(pipeline, "run_raw_to_bronze_supply_demand_actuals", ingest)
    monkeypatch.setattr(
        pipeline, "run_bronze_to_silver_supply_demand_actuals", to_silver
    )
    monkeypatch.setattr(
        pipeline, "SupplyDemandActualsScraper", lambda key: state.scraper
    )
    monkeypatch.setattr(pipeline, "ObjectStorageClient", lambda: "client")

    def latest_key(
        client: Any, bucket_name: str, dataset: str, fiscal_year: int, **kw: Any
    ):
        state.log_lookups.append({"dataset": dataset, "fiscal_year": fiscal_year, **kw})
        if state.key_error is not None:
            raise state.key_error
        return f"raw/sda/year={fiscal_year}/file.csv"

    monkeypatch.setattr(pipeline, "resolve_latest_raw_object", latest_key)
    return state


def test_runs_raw_bronze_silver_and_closes_the_scraper(steps) -> None:
    results = pipeline.run_supply_demand_actuals_orchestrated_pipeline(**_kwargs())

    assert [r.name for r in results] == [
        "source_to_raw",
        "raw_to_bronze",
        "bronze_to_silver",
    ]
    assert all(r.status == "success" for r in results)
    assert steps.scraper.closed is True


def test_bronze_gets_the_key_the_ingestion_log_resolves_for_that_year(steps) -> None:
    pipeline.run_supply_demand_actuals_orchestrated_pipeline(**_kwargs())

    assert steps.log_lookups[0]["dataset"] == "supply_demand_actuals_tohoku"
    assert steps.log_lookups[0]["fiscal_year"] == 2026
    assert steps.log_lookups[0]["require_unprocessed"] is False
    call = steps.ingest_calls[0]
    assert call["object_key"] == "raw/sda/year=2026/file.csv"
    assert call["target_date"] == date(2026, 12, 1)
    assert call["skip_if_exists"] is True


def test_the_year_csv_is_fetched_once_per_year_not_once_per_day(steps) -> None:
    pipeline.run_supply_demand_actuals_orchestrated_pipeline(
        **_kwargs(from_date=date(2026, 12, 30), to_date=date(2027, 1, 2))
    )

    assert [c["year"] for c in steps.scrape_calls] == [2026, 2027]
    assert len(steps.ingest_calls) == 4
    assert [c["target_date"] for c in steps.ingest_calls] == [
        date(2026, 12, 30),
        date(2026, 12, 31),
        date(2027, 1, 1),
        date(2027, 1, 2),
    ]
    assert len(steps.silver_calls) == 1


def test_an_unchanged_year_csv_is_skipped_but_bronze_still_runs(steps) -> None:
    steps.raw_skipped = True

    results = pipeline.run_supply_demand_actuals_orchestrated_pipeline(**_kwargs())

    assert results[0].status == "skipped"
    assert len(steps.ingest_calls) == 1


def test_a_day_with_no_rows_is_skipped(steps) -> None:
    steps.ingested_rows = 0

    results = pipeline.run_supply_demand_actuals_orchestrated_pipeline(**_kwargs())

    assert results[1].name == "raw_to_bronze"
    assert results[1].status == "skipped"
    assert len(steps.silver_calls) == 1


def test_a_day_that_never_reached_silver_fails_the_step(steps) -> None:
    steps.missing = {date(2026, 12, 2)}

    results = pipeline.run_supply_demand_actuals_orchestrated_pipeline(
        **_kwargs(to_date=date(2026, 12, 3))
    )

    assert results[-1].status == "failed"
    assert "no rows reached silver.sda_tohoku for 2026-12-02" in results[-1].detail


def test_yesterday_may_not_be_in_the_year_file_yet(monkeypatch, steps) -> None:
    """05:40 JST on 12-04: 12-03 may be unpublished, 12-02 must be there."""
    now = datetime(2026, 12, 3, 20, 40, tzinfo=UTC)
    monkeypatch.setattr(pipeline, "get_now_utc", lambda: now)
    steps.missing = {date(2026, 12, 3)}

    results = pipeline.run_supply_demand_actuals_orchestrated_pipeline(
        **_kwargs(to_date=date(2026, 12, 3))
    )

    assert results[-1].status == "success"


def test_a_missing_snapshot_skips_bronze_and_still_runs_silver(steps) -> None:
    steps.key_error = NoSnapshotFoundError("No latest snapshot found")

    results = pipeline.run_supply_demand_actuals_orchestrated_pipeline(**_kwargs())

    assert results[1].status == "skipped"
    assert steps.ingest_calls == []
    assert len(steps.silver_calls) == 1


def test_allow_duplicate_source_turns_off_the_bronze_skip(steps) -> None:
    pipeline.run_supply_demand_actuals_orchestrated_pipeline(
        **_kwargs(allow_duplicate_source=True)
    )

    assert steps.ingest_calls[0]["skip_if_exists"] is False


def test_silver_defaults_to_the_ingested_range(steps, run_log) -> None:
    pipeline.run_supply_demand_actuals_orchestrated_pipeline(
        **_kwargs(from_date=date(2026, 12, 1), to_date=date(2026, 12, 3))
    )

    assert steps.silver_calls[0]["from_date"] == date(2026, 12, 1)
    assert steps.silver_calls[0]["to_date"] == date(2026, 12, 3)
    assert run_log[0]["target_scope"] == "target_date=2026-12-01..2026-12-03"


def test_one_run_id_is_shared_by_every_layer_and_the_run_log(steps, run_log) -> None:
    results = pipeline.run_supply_demand_actuals_orchestrated_pipeline(**_kwargs())

    run_id = run_log[0]["run_id"]
    assert run_id
    assert steps.scrape_calls[0]["execution_id"] == run_id
    assert steps.ingest_calls[0]["execution_id"] == run_id
    assert steps.silver_calls[0]["execution_id"] == run_id
    assert run_log[0]["pipeline_name"] == "supply_demand_actuals_tohoku"
    assert run_log[0]["results"] == results
    assert all(r.duration_seconds is not None for r in results)


def test_default_from_date_is_yesterday_in_jst(monkeypatch, steps) -> None:
    monkeypatch.setattr(
        pipeline, "resolve_default_target_date", lambda _now: date(2026, 12, 9)
    )

    pipeline.run_supply_demand_actuals_orchestrated_pipeline(**_kwargs(from_date=None))

    assert steps.scrape_calls[0]["year"] == 2026
    assert steps.ingest_calls[0]["target_date"] == date(2026, 12, 9)


def test_unknown_company_is_rejected_before_any_step_runs(steps) -> None:
    with pytest.raises(ValueError, match="Unknown supply_demand_actuals company"):
        pipeline.run_supply_demand_actuals_orchestrated_pipeline(
            **_kwargs(company="nowhere")
        )

    assert steps.scrape_calls == []


def test_a_scrape_failure_is_recorded_in_the_run_log_and_reraised(
    monkeypatch, steps, run_log
) -> None:
    def boom(**_: Any) -> Any:
        raise ConnectionError("source unreachable")

    monkeypatch.setattr(pipeline, "run_source_to_raw_supply_demand_actuals", boom)

    with pytest.raises(ConnectionError, match="source unreachable"):
        pipeline.run_supply_demand_actuals_orchestrated_pipeline(**_kwargs())

    failed = run_log[0]["results"][-1]
    assert failed.name == "source_to_raw"
    assert failed.status == "failed"
    assert "ConnectionError" in failed.detail
    assert steps.scraper.closed is True


def test_a_bronze_failure_keeps_the_earlier_steps_in_the_run_log(
    monkeypatch, steps, run_log
) -> None:
    def boom(**_: Any) -> int:
        raise RuntimeError("catalog down")

    monkeypatch.setattr(pipeline, "run_raw_to_bronze_supply_demand_actuals", boom)

    with pytest.raises(RuntimeError, match="catalog down"):
        pipeline.run_supply_demand_actuals_orchestrated_pipeline(**_kwargs())

    results = run_log[0]["results"]
    assert [r.name for r in results] == ["source_to_raw", "raw_to_bronze"]
    assert [r.status for r in results] == ["success", "failed"]


def test_a_broken_ingestion_log_fails_the_run_instead_of_skipping(
    steps, run_log
) -> None:
    steps.key_error = ValueError("Ingestion log not found or empty")

    with pytest.raises(ValueError, match="not found or empty"):
        pipeline.run_supply_demand_actuals_orchestrated_pipeline(**_kwargs())

    failed = run_log[0]["results"][-1]
    assert failed.name == "raw_to_bronze"
    assert failed.status == "failed"
    assert steps.silver_calls == []
