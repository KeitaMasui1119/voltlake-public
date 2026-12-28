from __future__ import annotations

from datetime import date
from types import SimpleNamespace
from typing import Any

import pytest

from common.iceberg_window_write import WindowWriteResult
from common.raw_ingestion_log import NoSnapshotFoundError
from orchestration import pl_occto_unit_generation_actuals as occto_pipeline
from pipeline.occto.bronze_to_silver_occto_unit_generation_actuals import (
    DEFAULT_SILVER_TABLE,
    TIMESLOT_COLUMNS,
    OcctoBronzeToSilverResult,
)

BRONZE_SCHEMA_PATH = (
    "/workspace/configuration/iceberg/schema/bronze/occto_unit_generation_actuals/"
    "occto_unit_generation_actuals.csv"
)
SILVER_SCHEMA_DIR = (
    "/workspace/configuration/iceberg/schema/silver/occto_unit_generation_actuals"
)


def _pipeline_kwargs(**overrides: Any) -> dict[str, Any]:
    """Build the orchestrator arguments with per-test overrides."""
    kwargs: dict[str, Any] = {
        "bucket_name": "jp-power-grid-dev",
        "from_date": date(2026, 8, 7),
        "to_date": None,
        "catalog_name": "dlh_dev",
        "bronze_table_identifier": "bronze.occto_unit_generation_actuals",
        "bronze_schema_path": BRONZE_SCHEMA_PATH,
        "allow_duplicate_source": False,
        "bronze_location": "s3://jp-power-grid-dev/bronze/occto_unit_generation_actuals",
        "silver_schema_dir": SILVER_SCHEMA_DIR,
        "silver_from_date": None,
        "silver_to_date": None,
        "silver_all_dates": False,
    }
    kwargs.update(overrides)
    return kwargs


def _patch_raw_step(
    monkeypatch,
    scraper: object,
    *,
    skipped: bool = False,
    from_date: date = date(2026, 8, 7),
    to_date: date = date(2026, 8, 7),
) -> None:
    """Stub out everything the source-to-raw step touches."""
    monkeypatch.setattr(occto_pipeline, "ObjectStorageClient", lambda: "storage-client")
    monkeypatch.setattr(occto_pipeline, "OCCTOUnitGenerationScraper", lambda: scraper)
    monkeypatch.setattr(
        occto_pipeline,
        "run_source_to_raw_occto_unit_generation_actuals",
        lambda **_: SimpleNamespace(
            skipped=skipped,
            from_date=from_date,
            to_date=to_date,
            sha256="abc12345",
            snapshot_prefix=(
                None
                if skipped
                else (
                    f"raw/occto/unit_generation/target_date={from_date.isoformat()}/"
                    "ingested_at=20260807T153000"
                )
            ),
        ),
    )


@pytest.fixture(autouse=True)
def captured_run_log(monkeypatch) -> list[dict[str, object]]:
    """Capture run log writes instead of letting them reach a live catalog.

    ``record_pipeline_run`` reports rather than raises, so without this every
    orchestrator test would quietly attempt a catalog connection and log the
    failure. Autouse keeps that out of the tests that are about something
    else; the tests below assert against what it captured.
    """
    calls: list[dict[str, object]] = []
    monkeypatch.setattr(
        occto_pipeline,
        "record_pipeline_run",
        lambda **kwargs: calls.append(kwargs) or len(kwargs),
    )
    return calls


def test_resolve_silver_target_date_window_defaults_to_snapshot_range() -> None:
    """A daily run must scope silver to the range it just ingested."""
    window = occto_pipeline.resolve_silver_target_date_window(
        silver_from_date=None,
        silver_to_date=None,
        silver_all_dates=False,
        snapshot_from_date=date(2026, 8, 7),
        snapshot_to_date=date(2026, 8, 7),
    )

    assert window == (date(2026, 8, 7), date(2026, 8, 7))


def test_resolve_silver_target_date_window_honours_explicit_range() -> None:
    window = occto_pipeline.resolve_silver_target_date_window(
        silver_from_date=date(2026, 1, 1),
        silver_to_date=date(2026, 1, 31),
        silver_all_dates=False,
        snapshot_from_date=date(2026, 8, 7),
        snapshot_to_date=date(2026, 8, 7),
    )

    assert window == (date(2026, 1, 1), date(2026, 1, 31))


def test_resolve_silver_target_date_window_defaults_to_date_range_end() -> None:
    """An explicit --silver-from-date without --silver-to-date is a single day."""
    window = occto_pipeline.resolve_silver_target_date_window(
        silver_from_date=date(2026, 1, 1),
        silver_to_date=None,
        silver_all_dates=False,
        snapshot_from_date=date(2026, 8, 7),
        snapshot_to_date=date(2026, 8, 7),
    )

    assert window == (date(2026, 1, 1), date(2026, 1, 1))


def test_resolve_silver_target_date_window_can_rebuild_every_date() -> None:
    """Full refresh stays available, but only when asked for explicitly."""
    window = occto_pipeline.resolve_silver_target_date_window(
        silver_from_date=None,
        silver_to_date=None,
        silver_all_dates=True,
        snapshot_from_date=date(2026, 8, 7),
        snapshot_to_date=date(2026, 8, 7),
    )

    assert window == (None, None)


def _transform_result(
    *,
    staged: int,
    dropped: int = 0,
    rows_written: int | None = None,
    written_dates: frozenset[date] = frozenset({date(2026, 8, 7)}),
) -> OcctoBronzeToSilverResult:
    """Build the transform's result with the row counts a real run reports.

    ``rows_written`` defaults to one row per timeslot for every staged row
    that passed validation, which is what the table receives when nothing
    goes wrong -- the unpivot is INCLUDE NULLS, so the factor is exact.
    """
    valid = staged - dropped
    written = valid * len(TIMESLOT_COLUMNS) if rows_written is None else rows_written
    return OcctoBronzeToSilverResult(
        execution_id="exec-1",
        write=WindowWriteResult(DEFAULT_SILVER_TABLE, written),
        dropped_row_count=dropped,
        daily_amount_mismatch={"mismatch_count": 0, "max_deviation": 0},
        staged_row_count=staged,
        written_dates=written_dates,
    )


def _run_silver_step(monkeypatch, transform_result: OcctoBronzeToSilverResult):
    """Run the silver step against a stubbed transform."""
    monkeypatch.setattr(
        occto_pipeline,
        "run_bronze_to_silver_occto_unit_generation_actuals",
        lambda **_: transform_result,
    )
    return occto_pipeline.run_bronze_to_silver_step(
        catalog_name="dlh_dev",
        bronze_location="s3://bucket/bronze/occto_unit_generation_actuals",
        silver_schema_dir=SILVER_SCHEMA_DIR,
        from_date=date(2026, 8, 7),
        to_date=date(2026, 8, 7),
    )


def test_run_bronze_to_silver_step_reports_written_and_dropped(monkeypatch) -> None:
    captured: dict[str, object] = {}

    def fake_run(**kwargs: object) -> object:
        captured.update(kwargs)
        return _transform_result(staged=6, dropped=5)

    monkeypatch.setattr(
        occto_pipeline, "run_bronze_to_silver_occto_unit_generation_actuals", fake_run
    )

    result = occto_pipeline.run_bronze_to_silver_step(
        catalog_name="dlh_dev",
        bronze_location="s3://bucket/bronze/occto_unit_generation_actuals",
        silver_schema_dir=SILVER_SCHEMA_DIR,
        from_date=date(2026, 8, 7),
        to_date=date(2026, 8, 7),
    )

    assert captured["from_date"] == date(2026, 8, 7)
    assert result.name == "bronze_to_silver"
    assert result.status == "success"
    assert "written=48" in result.detail
    assert "dropped=5" in result.detail


# --- Step result verification (docs/tasks/tasks.md section 8.4) ---------------
#
# Same three failure shapes JEPX guards against; OCCTO's staging relation can
# go silently empty the same way when target_date stops parsing.


def test_silver_step_reports_expected_and_actual_row_counts(monkeypatch) -> None:
    """A healthy run records both counts so the numbers are auditable."""
    # Arrange / Act
    result = _run_silver_step(monkeypatch, _transform_result(staged=3))

    # Assert
    assert result.status == "success"
    assert result.expected_row_count == 3 * len(TIMESLOT_COLUMNS)
    assert result.actual_row_count == 3 * len(TIMESLOT_COLUMNS)


def test_silver_step_fails_when_nothing_reached_the_staging_relation(
    monkeypatch,
) -> None:
    """An unparseable target_date is dropped by the scope filter, not flagged."""
    # Arrange / Act
    result = _run_silver_step(monkeypatch, _transform_result(staged=0))

    # Assert
    assert result.status == "failed"
    assert "no bronze rows" in result.detail


def test_silver_step_fails_when_every_staged_row_failed_validation(monkeypatch) -> None:
    """Staged rows that all fail validation leave the window holding stale rows."""
    # Arrange / Act
    result = _run_silver_step(monkeypatch, _transform_result(staged=4, dropped=4))

    # Assert
    assert result.status == "failed"
    assert "dropped=4" in result.detail


def test_silver_step_fails_when_written_rows_diverge_from_the_unpivot_factor(
    monkeypatch,
) -> None:
    """Every validated row must produce exactly one row per timeslot."""
    # Arrange / Act
    result = _run_silver_step(
        monkeypatch, _transform_result(staged=3, rows_written=47 * 3)
    )

    # Assert
    assert result.status == "failed"
    assert result.expected_row_count == 3 * len(TIMESLOT_COLUMNS)
    assert result.actual_row_count == 47 * 3


def test_silver_step_fails_when_one_fetched_day_has_no_rows(monkeypatch) -> None:
    """The totals look healthy; only the per-day check sees the hole."""
    monkeypatch.setattr(
        occto_pipeline,
        "run_bronze_to_silver_occto_unit_generation_actuals",
        lambda **_: _transform_result(
            staged=6, written_dates=frozenset({date(2026, 8, 5), date(2026, 8, 7)})
        ),
    )

    result = occto_pipeline.run_bronze_to_silver_step(
        catalog_name="dlh_dev",
        bronze_location=None,
        silver_schema_dir=SILVER_SCHEMA_DIR,
        from_date=date(2026, 8, 5),
        to_date=date(2026, 8, 7),
        required_dates=[date(2026, 8, 5), date(2026, 8, 6), date(2026, 8, 7)],
    )

    assert result.status == "failed"
    assert "2026-08-06" in result.detail
    assert "2026-08-05," not in result.detail


@pytest.mark.parametrize(
    ("silver_window", "expected"),
    [
        ((date(2026, 8, 5), date(2026, 8, 7)), [5, 6, 7]),
        ((None, None), [5, 6, 7]),
        # wider than the fetch: only the fetched days are required
        ((date(2026, 7, 1), date(2026, 8, 31)), [5, 6, 7]),
        ((date(2026, 8, 6), date(2026, 8, 6)), [6]),
        ((date(2026, 1, 1), date(2026, 1, 31)), []),
    ],
)
def test_required_dates_are_the_fetched_days_inside_the_silver_window(
    silver_window, expected
) -> None:
    days = occto_pipeline.resolve_required_dates(
        from_date=date(2026, 8, 5),
        to_date=date(2026, 8, 7),
        silver_window=silver_window,
    )

    assert days == [date(2026, 8, day) for day in expected]


def test_the_orchestrator_requires_every_day_it_fetched(monkeypatch) -> None:
    class DummyScraper:
        def close(self) -> None:
            return None

    silver_calls: list[dict[str, Any]] = []
    _patch_raw_step(monkeypatch, DummyScraper())
    monkeypatch.setattr(
        occto_pipeline, "run_raw_to_bronze_occto_unit_generation_actuals", lambda **_: 1
    )

    def fake_silver_step(**kwargs: Any) -> object:
        silver_calls.append(kwargs)
        return occto_pipeline.PipelineStepResult(
            name="bronze_to_silver", status="success", detail="ok"
        )

    monkeypatch.setattr(occto_pipeline, "run_bronze_to_silver_step", fake_silver_step)

    occto_pipeline.run_occto_orchestrated_pipeline(
        **_pipeline_kwargs(from_date=date(2026, 8, 5), to_date=date(2026, 8, 7))
    )

    assert silver_calls[0]["required_dates"] == [
        date(2026, 8, 5),
        date(2026, 8, 6),
        date(2026, 8, 7),
    ]


def test_run_occto_orchestrated_pipeline_runs_all_three_steps(monkeypatch) -> None:
    """Pipeline should execute source_to_raw, raw_to_bronze, bronze_to_silver."""

    class DummyScraper:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

    scraper_instance = DummyScraper()
    ingest_calls: list[dict[str, object]] = []
    silver_calls: list[dict[str, object]] = []

    _patch_raw_step(monkeypatch, scraper_instance)

    def fake_ingest(**kwargs: object) -> int:
        ingest_calls.append(kwargs)
        return 471

    def fake_silver_step(**kwargs: object) -> object:
        silver_calls.append(kwargs)
        return occto_pipeline.PipelineStepResult(
            name="bronze_to_silver", status="success", detail="ok"
        )

    monkeypatch.setattr(
        occto_pipeline,
        "run_raw_to_bronze_occto_unit_generation_actuals",
        fake_ingest,
    )
    monkeypatch.setattr(occto_pipeline, "run_bronze_to_silver_step", fake_silver_step)

    results = occto_pipeline.run_occto_orchestrated_pipeline(**_pipeline_kwargs())

    assert scraper_instance.closed is True
    assert len(ingest_calls) == 1
    assert ingest_calls[0]["skip_if_exists"] is True
    assert ingest_calls[0]["use_ingestion_log"] is True
    assert ingest_calls[0]["require_unprocessed"] is True
    assert ingest_calls[0]["target_date"] == date(2026, 8, 7)

    assert len(silver_calls) == 1
    assert silver_calls[0]["from_date"] == date(2026, 8, 7)
    assert silver_calls[0]["to_date"] == date(2026, 8, 7)

    assert [result.name for result in results] == [
        "source_to_raw",
        "raw_to_bronze",
        "bronze_to_silver",
    ]
    assert results[0].status == "success"
    assert results[1].status == "success"


def test_run_occto_orchestrated_pipeline_skips_raw_to_bronze_when_no_unprocessed(
    monkeypatch,
) -> None:
    """Pipeline should continue when bronze step has no unprocessed latest snapshot."""

    class DummyScraper:
        def close(self) -> None:
            return None

    silver_calls: list[dict[str, object]] = []

    _patch_raw_step(monkeypatch, DummyScraper(), skipped=True)

    def fake_ingest(**_: object) -> int:
        raise NoSnapshotFoundError("No unprocessed latest snapshot found")

    def fake_silver_step(**kwargs: object) -> object:
        silver_calls.append(kwargs)
        return occto_pipeline.PipelineStepResult(
            name="bronze_to_silver", status="success", detail="ok"
        )

    monkeypatch.setattr(
        occto_pipeline,
        "run_raw_to_bronze_occto_unit_generation_actuals",
        fake_ingest,
    )
    monkeypatch.setattr(occto_pipeline, "run_bronze_to_silver_step", fake_silver_step)

    results = occto_pipeline.run_occto_orchestrated_pipeline(**_pipeline_kwargs())

    assert results[0].name == "source_to_raw"
    assert results[0].status == "skipped"
    assert results[1].name == "raw_to_bronze"
    assert results[1].status == "skipped"
    assert len(silver_calls) == 1


def test_run_occto_orchestrated_pipeline_loops_per_day_for_multi_day_range(
    monkeypatch,
) -> None:
    """For a 3-day range each day should trigger its own scrape and bronze call;
    silver runs once at the end covering the full from..to window."""

    class DummyScraper:
        def close(self) -> None:
            return None

    scrape_calls: list[dict[str, object]] = []
    ingest_calls: list[dict[str, object]] = []
    silver_calls: list[dict[str, object]] = []

    monkeypatch.setattr(occto_pipeline, "ObjectStorageClient", lambda: "storage-client")
    monkeypatch.setattr(
        occto_pipeline, "OCCTOUnitGenerationScraper", lambda: DummyScraper()
    )

    def fake_scrape(**kwargs: object) -> object:
        scrape_calls.append(kwargs)
        d = kwargs["from_date"]
        return SimpleNamespace(
            skipped=False,
            from_date=d,
            to_date=d,
            sha256="abc12345",
            snapshot_prefix=f"raw/.../target_date={d}/ingested_at=...",
        )

    def fake_ingest(**kwargs: object) -> int:
        ingest_calls.append(kwargs)
        return 48

    def fake_silver_step(**kwargs: object) -> object:
        silver_calls.append(kwargs)
        return occto_pipeline.PipelineStepResult(
            name="bronze_to_silver", status="success", detail="ok"
        )

    monkeypatch.setattr(
        occto_pipeline, "run_source_to_raw_occto_unit_generation_actuals", fake_scrape
    )
    monkeypatch.setattr(
        occto_pipeline,
        "run_raw_to_bronze_occto_unit_generation_actuals",
        fake_ingest,
    )
    monkeypatch.setattr(occto_pipeline, "run_bronze_to_silver_step", fake_silver_step)

    results = occto_pipeline.run_occto_orchestrated_pipeline(
        **_pipeline_kwargs(from_date=date(2026, 8, 7), to_date=date(2026, 8, 9))
    )

    # scrape called once per day, each with a single-day window
    assert len(scrape_calls) == 3
    assert [c["from_date"] for c in scrape_calls] == [
        date(2026, 8, 7),
        date(2026, 8, 8),
        date(2026, 8, 9),
    ]
    assert all(c["to_date"] == c["from_date"] for c in scrape_calls)

    # bronze called once per day
    assert len(ingest_calls) == 3
    assert [c["target_date"] for c in ingest_calls] == [
        date(2026, 8, 7),
        date(2026, 8, 8),
        date(2026, 8, 9),
    ]

    # silver called once with the full ingested range
    assert len(silver_calls) == 1
    assert silver_calls[0]["from_date"] == date(2026, 8, 7)
    assert silver_calls[0]["to_date"] == date(2026, 8, 9)

    # result list: 3×(source_to_raw + raw_to_bronze) + 1×bronze_to_silver
    result_names = [r.name for r in results]
    assert result_names.count("source_to_raw") == 3
    assert result_names.count("raw_to_bronze") == 3
    assert result_names.count("bronze_to_silver") == 1


def test_run_occto_orchestrated_pipeline_defaults_from_date_to_yesterday_jst(
    monkeypatch,
) -> None:
    """No --target-date given should fall back to yesterday in JST."""

    class DummyScraper:
        def close(self) -> None:
            return None

    scrape_calls: list[dict[str, object]] = []

    monkeypatch.setattr(occto_pipeline, "ObjectStorageClient", lambda: "storage-client")
    monkeypatch.setattr(
        occto_pipeline, "OCCTOUnitGenerationScraper", lambda: DummyScraper()
    )
    monkeypatch.setattr(
        occto_pipeline, "resolve_default_target_date", lambda _now: date(2026, 8, 9)
    )

    def fake_scrape(**kwargs: object) -> object:
        scrape_calls.append(kwargs)
        return SimpleNamespace(
            skipped=False,
            from_date=date(2026, 8, 9),
            to_date=date(2026, 8, 9),
            sha256="abc12345",
            snapshot_prefix="raw/occto/unit_generation/target_date=2026-08-09/...",
        )

    monkeypatch.setattr(
        occto_pipeline, "run_source_to_raw_occto_unit_generation_actuals", fake_scrape
    )
    monkeypatch.setattr(
        occto_pipeline,
        "run_raw_to_bronze_occto_unit_generation_actuals",
        lambda **_: 1,
    )
    monkeypatch.setattr(
        occto_pipeline,
        "run_bronze_to_silver_step",
        lambda **_: occto_pipeline.PipelineStepResult(
            name="bronze_to_silver", status="success", detail="ok"
        ),
    )

    occto_pipeline.run_occto_orchestrated_pipeline(
        **_pipeline_kwargs(from_date=None, to_date=None)
    )

    assert len(scrape_calls) == 1
    assert scrape_calls[0]["from_date"] == date(2026, 8, 9)
    assert scrape_calls[0]["to_date"] == date(2026, 8, 9)


# --- The module's own CLI entrypoint ------------------------------------------
#
# src/cli/commands/occto.py carries a second copy of the silver-scope
# validation for `python src/main.py run-occto-orchestrator`;
# tests/test_main_cli.py covers that one. These cover running this module
# directly, mirroring the JEPX orchestrator's tests.


# ---------------------------------------------------------------------------
# Run log wiring — metadata.pipeline_run_log is the only durable record a run
# leaves behind, so the orchestrator has to reach it on every path
# ---------------------------------------------------------------------------


class _ClosableScraper:
    """Scraper stub for the run log tests, which never reach the source."""

    def close(self) -> None:
        return None


def _run_with_stubbed_steps(monkeypatch, **overrides: Any) -> list[Any]:
    """Run the orchestrator with raw, bronze and silver all stubbed out."""
    _patch_raw_step(monkeypatch, _ClosableScraper())
    monkeypatch.setattr(
        occto_pipeline,
        "run_raw_to_bronze_occto_unit_generation_actuals",
        lambda **_: 48,
    )
    monkeypatch.setattr(
        occto_pipeline,
        "run_bronze_to_silver_step",
        lambda **_: occto_pipeline.PipelineStepResult(
            "bronze_to_silver", "success", "written=48"
        ),
    )
    return occto_pipeline.run_occto_orchestrated_pipeline(
        **_pipeline_kwargs(**overrides)
    )


def test_orchestrated_run_records_every_step_under_one_run_id(
    monkeypatch, captured_run_log
) -> None:
    # Act
    results = _run_with_stubbed_steps(monkeypatch)

    # Assert
    assert len(captured_run_log) == 1
    logged = captured_run_log[0]
    assert logged["pipeline_name"] == "occto_unit_generation_actuals"
    assert logged["results"] == results
    assert logged["run_id"]


def test_orchestrated_run_passes_its_run_id_down_to_silver(
    monkeypatch, captured_run_log
) -> None:
    """The silver rows must carry the run id the run log records, or the two
    cannot be joined."""
    # Arrange
    silver_calls: list[dict[str, object]] = []
    _patch_raw_step(monkeypatch, _ClosableScraper())
    monkeypatch.setattr(
        occto_pipeline,
        "run_raw_to_bronze_occto_unit_generation_actuals",
        lambda **_: 48,
    )

    def fake_silver_step(**kwargs: object) -> object:
        silver_calls.append(kwargs)
        return occto_pipeline.PipelineStepResult("bronze_to_silver", "success", "ok")

    monkeypatch.setattr(occto_pipeline, "run_bronze_to_silver_step", fake_silver_step)

    # Act
    occto_pipeline.run_occto_orchestrated_pipeline(**_pipeline_kwargs())

    # Assert
    assert silver_calls[0]["execution_id"] == captured_run_log[0]["run_id"]


def test_orchestrated_run_records_the_scope_silver_actually_rebuilt(
    monkeypatch, captured_run_log
) -> None:
    """The run log's scope has to match what ran, not what was requested."""
    # Act
    _run_with_stubbed_steps(monkeypatch, silver_all_dates=True)

    # Assert
    assert captured_run_log[0]["target_scope"] == "all dates"


def test_orchestrated_run_stamps_every_step_with_a_timing_window(
    monkeypatch, captured_run_log
) -> None:
    """A step with no window logs a null duration, which reads as untimed."""
    # Act
    results = _run_with_stubbed_steps(monkeypatch)

    # Assert
    assert all(result.duration_seconds is not None for result in results)


def test_a_multi_day_run_records_every_days_steps_under_one_run_id(
    monkeypatch, captured_run_log
) -> None:
    """OCCTO loops raw+bronze per day; all of it is still one run."""
    # Act
    results = _run_with_stubbed_steps(
        monkeypatch, from_date=date(2026, 8, 7), to_date=date(2026, 8, 9)
    )

    # Assert
    # 3 days x (source_to_raw + raw_to_bronze) + one bronze_to_silver
    assert len(results) == 7
    assert captured_run_log[0]["results"] == results


def test_a_broken_snapshot_fails_the_run_and_is_recorded(
    monkeypatch, captured_run_log
) -> None:
    class DummyScraper:
        def close(self) -> None:
            return None

    silver_calls: list[dict[str, object]] = []
    _patch_raw_step(monkeypatch, DummyScraper())

    def broken_ingest(**_: object) -> int:
        raise ValueError("Failed to decode object")

    monkeypatch.setattr(
        occto_pipeline,
        "run_raw_to_bronze_occto_unit_generation_actuals",
        broken_ingest,
    )
    monkeypatch.setattr(
        occto_pipeline,
        "run_bronze_to_silver_step",
        lambda **kw: silver_calls.append(kw),
    )

    with pytest.raises(ValueError, match="Failed to decode"):
        occto_pipeline.run_occto_orchestrated_pipeline(**_pipeline_kwargs())

    failed = captured_run_log[0]["results"][-1]
    assert failed.name == "raw_to_bronze"
    assert failed.status == "failed"
    assert failed.duration_seconds is not None
    assert silver_calls == []


def test_a_raw_failure_is_recorded_in_the_run_log_and_reraised(
    monkeypatch, captured_run_log
) -> None:
    class DummyScraper:
        closed = False

        def close(self) -> None:
            self.closed = True

    scraper = DummyScraper()
    _patch_raw_step(monkeypatch, scraper)

    def unreachable(**_: object) -> object:
        raise ConnectionError("source unreachable")

    monkeypatch.setattr(
        occto_pipeline, "run_source_to_raw_occto_unit_generation_actuals", unreachable
    )

    with pytest.raises(ConnectionError, match="source unreachable"):
        occto_pipeline.run_occto_orchestrated_pipeline(**_pipeline_kwargs())

    results = captured_run_log[0]["results"]
    assert [(r.name, r.status) for r in results] == [("source_to_raw", "failed")]
    assert scraper.closed is True
