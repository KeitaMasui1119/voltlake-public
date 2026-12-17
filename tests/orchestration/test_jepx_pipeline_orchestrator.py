from __future__ import annotations

import importlib.util
import sys
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import ClassVar

import pytest

ROOT = Path(__file__).resolve().parents[2]
SRC = ROOT / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

from common.iceberg_window_write import (  # noqa: E402 -- SRC first
    WindowWriteResult,
)
from common.raw_ingestion_log import NoSnapshotFoundError  # noqa: E402 -- SRC first
from orchestration.pipeline_result import (  # noqa: E402 -- same
    PipelineStepResult,
    has_failed_step,
)
from pipeline.gold.silver_to_gold_jepx_spot_price import (  # noqa: E402 -- same
    GoldTableResult,
    SilverToGoldResult,
)
from pipeline.silver.bronze_to_silver_jepx_spot_price import (  # noqa: E402 -- same
    BronzeToSilverResult,
)

ORCHESTRATOR_PATH = SRC / "orchestration/pl_jepx_spot_price.py"
SPEC = importlib.util.spec_from_file_location("jepx_pipeline", ORCHESTRATOR_PATH)
assert SPEC is not None
assert SPEC.loader is not None
jepx_pipeline = importlib.util.module_from_spec(SPEC)
sys.modules[SPEC.name] = jepx_pipeline
SPEC.loader.exec_module(jepx_pipeline)

BRONZE_SCHEMA_PATH = (
    "/workspace/configuration/iceberg/schema/bronze/jepx_spot_price/jepx_spot_price.csv"
)
SILVER_SCHEMA_DIR = "/workspace/configuration/iceberg/schema/silver/jepx_spot_price"
GOLD_SCHEMA_DIR = "/workspace/configuration/iceberg/schema/gold/jepx_spot_price"


def _pipeline_kwargs(**overrides: object) -> dict[str, object]:
    """Build the orchestrator arguments with per-test overrides."""
    kwargs: dict[str, object] = {
        "bucket_name": "jp-power-grid-dev",
        "timestamp_ms": 123,
        "catalog_name": "dlh_dev",
        "bronze_table_identifier": "bronze.jepx_spot_price",
        "bronze_schema_path": BRONZE_SCHEMA_PATH,
        "allow_duplicate_source": False,
        "bronze_location": "s3://jp-power-grid-dev/bronze/jepx_spot_price",
        "silver_schema_dir": SILVER_SCHEMA_DIR,
        "silver_fiscal_year": None,
        "silver_all_fiscal_years": False,
        "gold_schema_dir": GOLD_SCHEMA_DIR,
        "run_gold_step": False,
    }
    kwargs.update(overrides)
    return kwargs


def _patch_raw_step(monkeypatch, scraper: object, *, skipped: bool = False) -> None:
    """Stub out everything the source-to-raw step touches."""
    monkeypatch.setattr(jepx_pipeline, "resolve_target_at", lambda _: "target-datetime")
    monkeypatch.setattr(jepx_pipeline, "ObjectStorageClient", lambda: "storage-client")
    monkeypatch.setattr(jepx_pipeline, "JEPXSpotSummaryScraper", lambda: scraper)
    monkeypatch.setattr(
        jepx_pipeline,
        "run_source_to_raw_jepx_spot_price",
        lambda **_: SimpleNamespace(
            skipped=skipped,
            year=2026,
            sha256="abc12345",
            snapshot_prefix=(
                None
                if skipped
                else "raw/jepx/spot_price/year=2026/ingested_at=20260524T010203"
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
        jepx_pipeline,
        "record_pipeline_run",
        lambda **kwargs: calls.append(kwargs) or len(kwargs),
    )
    return calls


def _transform_result(
    *,
    staged: int,
    dropped: int = 0,
    base_written: int | None = None,
) -> BronzeToSilverResult:
    """Build the transform's result with the row counts a real run reports.

    ``base_written`` defaults to the number of rows that passed validation,
    which is what the base table receives when nothing goes wrong.
    """
    written = staged - dropped if base_written is None else base_written
    return BronzeToSilverResult(
        execution_id="exec-1",
        writes=[
            WindowWriteResult("silver.jepx_spot_price_base", written),
            WindowWriteResult("silver.jepx_spot_price_block", written),
            WindowWriteResult("silver.jepx_spot_price_area", written * 9),
        ],
        dropped_row_count=dropped,
        staged_row_count=staged,
    )


def _run_silver_step(monkeypatch, transform_result: BronzeToSilverResult, **overrides):
    """Run the silver step against a stubbed transform."""
    monkeypatch.setattr(
        jepx_pipeline,
        "run_bronze_to_silver_jepx_spot_price",
        lambda **_: transform_result,
    )
    kwargs: dict[str, object] = {
        "catalog_name": "dlh_dev",
        "bronze_location": "s3://bucket/bronze/jepx_spot_price",
        "silver_schema_dir": SILVER_SCHEMA_DIR,
        "fiscal_year": 2026,
    }
    kwargs.update(overrides)
    return jepx_pipeline.run_bronze_to_silver_step(**kwargs)


def test_run_bronze_to_silver_step_summarizes_written_rows(monkeypatch) -> None:
    """The silver step should total the per-table written row counts."""
    # Arrange
    captured: dict[str, object] = {}

    def fake_run(**kwargs: object) -> object:
        captured.update(kwargs)
        return _transform_result(staged=12, dropped=2)

    monkeypatch.setattr(jepx_pipeline, "run_bronze_to_silver_jepx_spot_price", fake_run)

    # Act
    result = jepx_pipeline.run_bronze_to_silver_step(
        catalog_name="dlh_dev",
        bronze_location="s3://bucket/bronze/jepx_spot_price",
        silver_schema_dir=SILVER_SCHEMA_DIR,
        fiscal_year=2026,
    )

    # Assert
    assert captured["fiscal_year"] == 2026
    assert result.name == "bronze_to_silver"
    assert result.status == "success"
    assert "written=110" in result.detail
    assert "dropped=2" in result.detail


# --- Step result verification (docs/tasks/tasks.md section 8.4) ---------------
#
# Both backfill incidents looked like clean exits. The step now carries the
# row counts it expected against the ones it observed so a run that quietly
# wrote nothing cannot report success.


def test_silver_step_reports_expected_and_actual_row_counts(monkeypatch) -> None:
    """A healthy run records both counts so the numbers are auditable."""
    # Arrange / Act
    result = _run_silver_step(monkeypatch, _transform_result(staged=12, dropped=2))

    # Assert
    assert result.status == "success"
    assert result.expected_row_count == 10
    assert result.actual_row_count == 10


def test_silver_step_fails_when_nothing_reached_the_staging_relation(
    monkeypatch,
) -> None:
    """The silent no-op that hid the backfill incident must not read as success.

    An unparseable delivery_date is discarded by the fiscal year filter before
    validation ever runs, so the step reported dropped=0, written=0 and
    status=success while silver was left untouched.
    """
    # Arrange / Act
    result = _run_silver_step(monkeypatch, _transform_result(staged=0))

    # Assert
    assert result.status == "failed"
    assert result.expected_row_count == 0
    assert result.actual_row_count == 0
    assert "no bronze rows" in result.detail


def test_silver_step_fails_when_every_staged_row_failed_validation(monkeypatch) -> None:
    """Staging rows that all fail validation leave the window holding stale rows."""
    # Arrange / Act
    result = _run_silver_step(monkeypatch, _transform_result(staged=8, dropped=8))

    # Assert
    assert result.status == "failed"
    assert "dropped=8" in result.detail


def test_silver_step_fails_when_written_rows_diverge_from_valid_rows(
    monkeypatch,
) -> None:
    """Losing rows between the staging relation and the table is a failure."""
    # Arrange / Act
    result = _run_silver_step(
        monkeypatch, _transform_result(staged=12, dropped=2, base_written=7)
    )

    # Assert
    assert result.status == "failed"
    assert result.expected_row_count == 10
    assert result.actual_row_count == 7


def test_run_jepx_orchestrated_pipeline_skips_gold_step(monkeypatch) -> None:
    """Pipeline should execute source/raw/bronze/silver and skip gold by default."""

    # Arrange
    class DummyScraper:
        def __init__(self) -> None:
            self.closed = False

        def close(self) -> None:
            self.closed = True

    scraper_instance = DummyScraper()
    gold_calls: list[dict[str, object]] = []
    ingest_calls: list[dict[str, object]] = []
    silver_calls: list[dict[str, object]] = []

    _patch_raw_step(monkeypatch, scraper_instance)

    def fake_ingest(**kwargs: object) -> int:
        ingest_calls.append(kwargs)
        return 12

    def fake_gold_step(**kwargs: object) -> object:
        gold_calls.append(kwargs)
        return jepx_pipeline.PipelineStepResult(
            name="silver_to_gold", status="success", detail="ok"
        )

    def fake_silver_step(**kwargs: object) -> object:
        silver_calls.append(kwargs)
        return jepx_pipeline.PipelineStepResult(
            name="bronze_to_silver",
            status="success",
            detail="ok",
        )

    monkeypatch.setattr(
        jepx_pipeline, "run_source_to_bronze_jepx_spot_price", fake_ingest
    )
    monkeypatch.setattr(jepx_pipeline, "run_silver_to_gold_step", fake_gold_step)
    monkeypatch.setattr(jepx_pipeline, "run_bronze_to_silver_step", fake_silver_step)

    # Act
    results = jepx_pipeline.run_jepx_orchestrated_pipeline(**_pipeline_kwargs())

    # Assert
    assert scraper_instance.closed is True
    assert len(ingest_calls) == 1
    assert ingest_calls[0]["skip_if_exists"] is True
    assert ingest_calls[0]["use_ingestion_log"] is True
    assert ingest_calls[0]["require_unprocessed"] is True
    assert ingest_calls[0]["fiscal_year"] == 2026

    assert len(silver_calls) == 1
    assert silver_calls[0]["fiscal_year"] == 2026
    assert gold_calls == []

    assert [result.name for result in results] == [
        "source_to_raw",
        "raw_to_bronze",
        "bronze_to_silver",
        "silver_to_gold",
    ]
    assert results[-1].status == "skipped"


def test_run_jepx_orchestrated_pipeline_runs_gold_step(monkeypatch) -> None:
    """The gold step runs the Python gold build over the silver scope, same run id."""

    # Arrange
    class DummyScraper:
        def close(self) -> None:
            return None

    gold_calls: list[dict[str, object]] = []
    silver_calls: list[dict[str, object]] = []
    _patch_raw_step(monkeypatch, DummyScraper())
    monkeypatch.setattr(
        jepx_pipeline, "run_source_to_bronze_jepx_spot_price", lambda **_: 34
    )

    def fake_silver_step(**kwargs: object) -> object:
        silver_calls.append(kwargs)
        return jepx_pipeline.PipelineStepResult(
            name="bronze_to_silver", status="success", detail="ok"
        )

    def fake_gold_step(**kwargs: object) -> object:
        gold_calls.append(kwargs)
        return jepx_pipeline.PipelineStepResult(
            name="silver_to_gold", status="success", detail="ok"
        )

    monkeypatch.setattr(jepx_pipeline, "run_bronze_to_silver_step", fake_silver_step)
    monkeypatch.setattr(jepx_pipeline, "run_silver_to_gold_step", fake_gold_step)

    # Act
    results = jepx_pipeline.run_jepx_orchestrated_pipeline(
        **_pipeline_kwargs(run_gold_step=True, silver_fiscal_year=2020)
    )

    # Assert
    assert len(gold_calls) == 1
    assert gold_calls[0]["fiscal_year"] == 2020
    assert gold_calls[0]["fiscal_year"] == silver_calls[0]["fiscal_year"]
    assert gold_calls[0]["execution_id"] == silver_calls[0]["execution_id"]
    assert gold_calls[0]["gold_schema_dir"] == GOLD_SCHEMA_DIR
    assert [result.name for result in results] == [
        "source_to_raw",
        "raw_to_bronze",
        "bronze_to_silver",
        "silver_to_gold",
    ]
    assert results[-1].status == "success"


def test_a_gold_failure_is_recorded_against_the_gold_step(
    monkeypatch, captured_run_log
) -> None:
    """An exception from the gold build is logged as a failed silver_to_gold."""

    # Arrange
    class DummyScraper:
        def close(self) -> None:
            return None

    _patch_raw_step(monkeypatch, DummyScraper())
    monkeypatch.setattr(
        jepx_pipeline, "run_source_to_bronze_jepx_spot_price", lambda **_: 1
    )
    monkeypatch.setattr(
        jepx_pipeline,
        "run_bronze_to_silver_step",
        lambda **_: jepx_pipeline.PipelineStepResult("bronze_to_silver", "success", ""),
    )

    def boom(**_: object) -> object:
        raise RuntimeError("gold exploded")

    monkeypatch.setattr(jepx_pipeline, "run_silver_to_gold_step", boom)

    # Act
    with pytest.raises(RuntimeError, match="gold exploded"):
        jepx_pipeline.run_jepx_orchestrated_pipeline(
            **_pipeline_kwargs(run_gold_step=True)
        )

    # Assert
    recorded = captured_run_log[-1]["results"]
    assert (recorded[-1].name, recorded[-1].status) == ("silver_to_gold", "failed")


def _gold_result(*tables: tuple[str, int, int], dates: int = 5) -> SilverToGoldResult:
    return SilverToGoldResult(
        execution_id="run-1",
        delivery_date_count=dates,
        tables=[
            GoldTableResult(name, staged, written) for name, staged, written in tables
        ],
    )


def _run_gold_step(monkeypatch, result: SilverToGoldResult) -> PipelineStepResult:
    calls: list[dict[str, object]] = []

    def fake_gold(**kwargs: object) -> object:
        calls.append(kwargs)
        return result

    monkeypatch.setattr(jepx_pipeline, "run_silver_to_gold_jepx_spot_price", fake_gold)
    step = jepx_pipeline.run_silver_to_gold_step(
        catalog_name="dlh_dev",
        gold_schema_dir=GOLD_SCHEMA_DIR,
        fiscal_year=2026,
        execution_id="run-1",
    )
    assert calls[0]["fiscal_year"] == 2026
    assert calls[0]["execution_id"] == "run-1"
    assert calls[0]["schema_dir"] == GOLD_SCHEMA_DIR
    return step


def test_gold_step_succeeds_when_every_table_received_its_rows(monkeypatch) -> None:
    # Arrange / Act
    step = _run_gold_step(
        monkeypatch,
        _gold_result(("gold.a", 10, 10), ("gold.events", 0, 0)),
    )

    # Assert
    assert step.name == "silver_to_gold"
    assert step.status == "success"
    assert "gold.a=10" in step.detail


def test_gold_step_fails_when_no_delivery_date_reached_gold(monkeypatch) -> None:
    """Zero joined dates means gold wrote nothing; that is not a success."""
    # Arrange / Act
    step = _run_gold_step(monkeypatch, _gold_result(dates=0))

    # Assert
    assert step.status == "failed"
    assert "no delivery dates" in step.detail


def test_gold_step_fails_when_a_table_lost_rows(monkeypatch) -> None:
    # Arrange / Act
    step = _run_gold_step(
        monkeypatch, _gold_result(("gold.a", 10, 10), ("gold.b", 8, 5))
    )

    # Assert
    assert step.status == "failed"
    assert "gold.b" in step.detail


def _run_pipeline_capturing_silver(
    monkeypatch, **overrides: object
) -> dict[str, object]:
    """Run the orchestrator with every step stubbed and return the silver kwargs."""

    class DummyScraper:
        def close(self) -> None:
            return None

    silver_calls: list[dict[str, object]] = []

    _patch_raw_step(monkeypatch, DummyScraper())
    monkeypatch.setattr(
        jepx_pipeline, "run_source_to_bronze_jepx_spot_price", lambda **_: 12
    )

    def fake_silver_step(**kwargs: object) -> object:
        silver_calls.append(kwargs)
        return jepx_pipeline.PipelineStepResult(
            name="bronze_to_silver", status="success", detail="ok"
        )

    monkeypatch.setattr(jepx_pipeline, "run_bronze_to_silver_step", fake_silver_step)

    jepx_pipeline.run_jepx_orchestrated_pipeline(**_pipeline_kwargs(**overrides))

    assert len(silver_calls) == 1
    return silver_calls[0]


def test_silver_step_defaults_to_the_fiscal_year_being_processed(monkeypatch) -> None:
    """A daily run must scope silver to its own fiscal year, not every year.

    Rebuilding every fiscal year on each run is what made the silver step
    unusable once the tables held two decades of data.
    """
    # Arrange / Act
    silver_kwargs = _run_pipeline_capturing_silver(monkeypatch)

    # Assert
    assert silver_kwargs["fiscal_year"] == 2026


def test_silver_step_honours_an_explicit_fiscal_year(monkeypatch) -> None:
    """An explicit fiscal year overrides the snapshot's own year."""
    # Arrange / Act
    silver_kwargs = _run_pipeline_capturing_silver(monkeypatch, silver_fiscal_year=2020)

    # Assert
    assert silver_kwargs["fiscal_year"] == 2020


def test_silver_step_can_rebuild_every_fiscal_year_on_request(monkeypatch) -> None:
    """Full refresh stays available, but only when asked for explicitly."""
    # Arrange / Act
    silver_kwargs = _run_pipeline_capturing_silver(
        monkeypatch, silver_all_fiscal_years=True
    )

    # Assert
    assert silver_kwargs["fiscal_year"] is None


def test_run_jepx_orchestrated_pipeline_skips_raw_to_bronze_when_no_unprocessed(
    monkeypatch,
) -> None:
    """Pipeline should continue when bronze step has no unprocessed latest snapshot."""

    # Arrange
    class DummyScraper:
        def close(self) -> None:
            return None

    silver_calls: list[dict[str, object]] = []

    _patch_raw_step(monkeypatch, DummyScraper(), skipped=True)

    def fake_ingest(**_: object) -> int:
        raise NoSnapshotFoundError("No unprocessed latest snapshot found")

    def fake_silver_step(**kwargs: object) -> object:
        silver_calls.append(kwargs)
        return jepx_pipeline.PipelineStepResult(
            name="bronze_to_silver",
            status="success",
            detail="ok",
        )

    monkeypatch.setattr(
        jepx_pipeline, "run_source_to_bronze_jepx_spot_price", fake_ingest
    )
    monkeypatch.setattr(jepx_pipeline, "run_bronze_to_silver_step", fake_silver_step)

    # Act
    results = jepx_pipeline.run_jepx_orchestrated_pipeline(**_pipeline_kwargs())

    # Assert
    assert results[0].name == "source_to_raw"
    assert results[0].status == "skipped"
    assert results[1].name == "raw_to_bronze"
    assert results[1].status == "skipped"
    assert len(silver_calls) == 1


# --- Fiscal-year backfill (docs/tasks/tasks.md section 8.5) -------------------
#
# The FY2005-FY2026 backfill ran as a throwaway shell loop, so the rebuild
# procedure docs/architecture/replay_strategy.md defines was not executable.
# These pin down the loop: one raw+bronze pass per fiscal year, then a single
# silver rebuild covering every year.


def _backfill_kwargs(**overrides: object) -> dict[str, object]:
    """Build the backfill arguments with per-test overrides."""
    kwargs: dict[str, object] = {
        "bucket_name": "jp-power-grid-dev",
        "from_fiscal_year": 2005,
        "to_fiscal_year": 2007,
        "catalog_name": "dlh_dev",
        "bronze_table_identifier": "bronze.jepx_spot_price",
        "bronze_schema_path": BRONZE_SCHEMA_PATH,
        "allow_duplicate_source": False,
        "bronze_location": "s3://jp-power-grid-dev/bronze/jepx_spot_price",
        "silver_schema_dir": SILVER_SCHEMA_DIR,
        "from_raw": False,
        "request_delay_seconds": 3.0,
    }
    kwargs.update(overrides)
    return kwargs


class _RecordingScraper:
    """Scraper stand-in that records whether it was closed."""

    instances: ClassVar[list[_RecordingScraper]] = []

    def __init__(self) -> None:
        self.closed = False
        _RecordingScraper.instances.append(self)

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def backfill_calls(monkeypatch):
    """Stub every step the backfill drives and record how it called them."""
    _RecordingScraper.instances = []
    calls: dict[str, list] = {"raw": [], "bronze": [], "silver": [], "sleep": []}

    monkeypatch.setattr(jepx_pipeline, "ObjectStorageClient", lambda: "storage-client")
    monkeypatch.setattr(jepx_pipeline, "JEPXSpotSummaryScraper", _RecordingScraper)
    monkeypatch.setattr(jepx_pipeline.time, "sleep", lambda s: calls["sleep"].append(s))

    def fake_raw_step(*, target_at: datetime, **kwargs: object):
        calls["raw"].append({"target_at": target_at, **kwargs})
        return (
            jepx_pipeline.PipelineStepResult("source_to_raw", "success", "ok"),
            # Every backfill target is April 1, so the year names the fiscal year.
            target_at.year,
        )

    def fake_bronze_step(**kwargs: object):
        calls["bronze"].append(kwargs)
        return jepx_pipeline.PipelineStepResult("raw_to_bronze", "success", "ok")

    def fake_silver_step(**kwargs: object):
        calls["silver"].append(kwargs)
        return jepx_pipeline.PipelineStepResult("bronze_to_silver", "success", "ok")

    monkeypatch.setattr(jepx_pipeline, "run_source_to_raw_step", fake_raw_step)
    monkeypatch.setattr(jepx_pipeline, "run_raw_to_bronze_step", fake_bronze_step)
    monkeypatch.setattr(jepx_pipeline, "run_bronze_to_silver_step", fake_silver_step)
    return calls


def test_backfill_runs_one_raw_and_bronze_pass_per_fiscal_year(
    monkeypatch, backfill_calls
) -> None:
    """Every year in the range is scraped and ingested exactly once."""
    # Arrange / Act
    jepx_pipeline.run_jepx_backfill_pipeline(**_backfill_kwargs())

    # Assert
    scraped_years = [call["target_at"].year for call in backfill_calls["raw"]]
    assert scraped_years == [2005, 2006, 2007]
    assert [call["fiscal_year"] for call in backfill_calls["bronze"]] == [
        2005,
        2006,
        2007,
    ]


def test_backfill_targets_the_first_day_of_each_fiscal_year(
    monkeypatch, backfill_calls
) -> None:
    """The scrape target follows scrape-jepx --fiscal-year's own convention."""
    # Arrange / Act
    jepx_pipeline.run_jepx_backfill_pipeline(**_backfill_kwargs(to_fiscal_year=2005))

    # Assert
    assert backfill_calls["raw"][0]["target_at"] == datetime(2005, 4, 1, tzinfo=UTC)


def test_backfill_builds_silver_once_for_every_fiscal_year(
    monkeypatch, backfill_calls
) -> None:
    """Silver runs once at the end, not per year.

    A scoped run re-scans the whole bronze table, so 22 of them would repeat
    that scan 22 times; one unscoped pass rebuilds every year in a single scan.
    """
    # Arrange / Act
    results = jepx_pipeline.run_jepx_backfill_pipeline(**_backfill_kwargs())

    # Assert
    assert len(backfill_calls["silver"]) == 1
    assert backfill_calls["silver"][0]["fiscal_year"] is None
    assert [result.name for result in results][-1] == "bronze_to_silver"


def test_backfill_waits_between_years_but_not_after_the_last(
    monkeypatch, backfill_calls
) -> None:
    """Three years means two waits; the source is hit once per year."""
    # Arrange / Act
    jepx_pipeline.run_jepx_backfill_pipeline(**_backfill_kwargs())

    # Assert
    assert backfill_calls["sleep"] == [3.0, 3.0]


def test_backfill_from_raw_never_touches_the_source(
    monkeypatch, backfill_calls
) -> None:
    """Replaying from raw must not scrape, wait, or open a session."""
    # Arrange / Act
    results = jepx_pipeline.run_jepx_backfill_pipeline(
        **_backfill_kwargs(from_raw=True)
    )

    # Assert
    assert backfill_calls["raw"] == []
    assert backfill_calls["sleep"] == []
    assert _RecordingScraper.instances == []
    assert [call["fiscal_year"] for call in backfill_calls["bronze"]] == [
        2005,
        2006,
        2007,
    ]
    assert "source_to_raw" not in [result.name for result in results]


def test_backfill_from_raw_reingests_already_processed_snapshots(
    monkeypatch, backfill_calls
) -> None:
    """The ingestion log marks replayed snapshots processed, so the filter must go.

    With require_unprocessed left on, every already-ingested year resolves to
    no snapshot and the whole replay silently does nothing.
    """
    # Arrange / Act
    jepx_pipeline.run_jepx_backfill_pipeline(**_backfill_kwargs(from_raw=True))

    # Assert
    assert all(
        call["require_unprocessed"] is False for call in backfill_calls["bronze"]
    )


def test_backfill_keeps_require_unprocessed_when_scraping(
    monkeypatch, backfill_calls
) -> None:
    """A scraping run has just written a fresh, unprocessed snapshot per year."""
    # Arrange / Act
    jepx_pipeline.run_jepx_backfill_pipeline(**_backfill_kwargs())

    # Assert
    assert all(call["require_unprocessed"] is True for call in backfill_calls["bronze"])


def test_backfill_continues_after_a_year_fails(monkeypatch, backfill_calls) -> None:
    """One bad year must not cost the other twenty-one."""

    # Arrange
    def failing_bronze_step(**kwargs: object):
        if kwargs["fiscal_year"] == 2006:
            raise RuntimeError("bronze exploded")
        return jepx_pipeline.PipelineStepResult("raw_to_bronze", "success", "ok")

    monkeypatch.setattr(jepx_pipeline, "run_raw_to_bronze_step", failing_bronze_step)

    # Act
    results = jepx_pipeline.run_jepx_backfill_pipeline(**_backfill_kwargs())

    # Assert
    failed = [result for result in results if result.status == "failed"]
    assert len(failed) == 1
    assert "2006" in failed[0].detail
    assert len(backfill_calls["raw"]) == 3  # the loop kept going
    assert len(backfill_calls["silver"]) == 1
    assert has_failed_step(results) is True


def test_backfill_closes_the_scraper_even_when_a_year_fails(
    monkeypatch, backfill_calls
) -> None:
    """The session is opened once for the whole range and always closed."""

    # Arrange
    def failing_raw_step(**kwargs: object):
        raise RuntimeError("scrape exploded")

    monkeypatch.setattr(jepx_pipeline, "run_source_to_raw_step", failing_raw_step)

    # Act
    jepx_pipeline.run_jepx_backfill_pipeline(**_backfill_kwargs())

    # Assert
    assert len(_RecordingScraper.instances) == 1  # one session for every year
    assert _RecordingScraper.instances[0].closed is True


def test_backfill_rejects_a_reversed_fiscal_year_range() -> None:
    """to < from would silently loop zero times."""
    # Arrange / Act / Assert
    with pytest.raises(ValueError, match="to_fiscal_year"):
        jepx_pipeline.run_jepx_backfill_pipeline(
            **_backfill_kwargs(from_fiscal_year=2026, to_fiscal_year=2005)
        )


# ---------------------------------------------------------------------------
# Run log wiring — metadata.pipeline_run_log is the only durable record a run
# leaves behind, so the orchestrator has to reach it on every path
# ---------------------------------------------------------------------------


class _ClosableScraper:
    """Scraper stub for the run log tests, which never reach the source."""

    def close(self) -> None:
        return None


def test_orchestrated_run_records_every_step_under_one_run_id(
    monkeypatch, captured_run_log
) -> None:
    # Arrange
    _patch_raw_step(monkeypatch, _ClosableScraper())
    monkeypatch.setattr(
        jepx_pipeline, "run_source_to_bronze_jepx_spot_price", lambda **_: 48
    )
    monkeypatch.setattr(
        jepx_pipeline,
        "run_bronze_to_silver_step",
        lambda **_: jepx_pipeline.PipelineStepResult(
            "bronze_to_silver", "success", "written=48"
        ),
    )

    # Act
    results = jepx_pipeline.run_jepx_orchestrated_pipeline(**_pipeline_kwargs())

    # Assert
    assert len(captured_run_log) == 1
    logged = captured_run_log[0]
    assert logged["pipeline_name"] == "jepx_spot_price"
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
        jepx_pipeline, "run_source_to_bronze_jepx_spot_price", lambda **_: 48
    )

    def fake_silver_step(**kwargs: object) -> object:
        silver_calls.append(kwargs)
        return jepx_pipeline.PipelineStepResult("bronze_to_silver", "success", "ok")

    monkeypatch.setattr(jepx_pipeline, "run_bronze_to_silver_step", fake_silver_step)

    # Act
    jepx_pipeline.run_jepx_orchestrated_pipeline(**_pipeline_kwargs())

    # Assert
    assert silver_calls[0]["execution_id"] == captured_run_log[0]["run_id"]


def test_orchestrated_run_records_the_scope_silver_actually_rebuilt(
    monkeypatch, captured_run_log
) -> None:
    """The run log's scope has to match what ran, not what was requested."""
    # Arrange
    _patch_raw_step(monkeypatch, _ClosableScraper())
    monkeypatch.setattr(
        jepx_pipeline, "run_source_to_bronze_jepx_spot_price", lambda **_: 48
    )
    monkeypatch.setattr(
        jepx_pipeline,
        "run_bronze_to_silver_step",
        lambda **_: jepx_pipeline.PipelineStepResult(
            "bronze_to_silver", "success", "ok"
        ),
    )

    # Act
    jepx_pipeline.run_jepx_orchestrated_pipeline(
        **_pipeline_kwargs(silver_all_fiscal_years=True)
    )

    # Assert
    assert captured_run_log[0]["target_scope"] == "all fiscal years"


def test_orchestrated_run_stamps_every_step_with_a_timing_window(
    monkeypatch, captured_run_log
) -> None:
    """A step with no window logs a null duration, which reads as untimed."""
    # Arrange
    _patch_raw_step(monkeypatch, _ClosableScraper())
    monkeypatch.setattr(
        jepx_pipeline, "run_source_to_bronze_jepx_spot_price", lambda **_: 48
    )
    monkeypatch.setattr(
        jepx_pipeline,
        "run_bronze_to_silver_step",
        lambda **_: jepx_pipeline.PipelineStepResult(
            "bronze_to_silver", "success", "ok"
        ),
    )

    # Act
    results = jepx_pipeline.run_jepx_orchestrated_pipeline(**_pipeline_kwargs())

    # Assert
    assert all(result.duration_seconds is not None for result in results)


def test_backfill_records_its_own_run_covering_the_whole_range(
    monkeypatch, captured_run_log
) -> None:
    """A replay is one run, not one per year, so the range is its scope."""
    # Arrange
    monkeypatch.setattr(jepx_pipeline, "ObjectStorageClient", lambda: "storage-client")
    monkeypatch.setattr(jepx_pipeline, "JEPXSpotSummaryScraper", _ClosableScraper)
    monkeypatch.setattr(jepx_pipeline.time, "sleep", lambda _: None)
    monkeypatch.setattr(
        jepx_pipeline,
        "_run_backfill_year",
        lambda **_: [
            jepx_pipeline.PipelineStepResult("raw_to_bronze", "success", "rows=48")
        ],
    )
    monkeypatch.setattr(
        jepx_pipeline,
        "run_bronze_to_silver_step",
        lambda **_: jepx_pipeline.PipelineStepResult(
            "bronze_to_silver", "success", "ok"
        ),
    )

    # Act
    jepx_pipeline.run_jepx_backfill_pipeline(
        bucket_name="jp-power-grid-dev",
        from_fiscal_year=2024,
        to_fiscal_year=2026,
        catalog_name="dlh_dev",
        bronze_table_identifier="bronze.jepx_spot_price",
        bronze_schema_path=BRONZE_SCHEMA_PATH,
        allow_duplicate_source=False,
        bronze_location="s3://jp-power-grid-dev/bronze/jepx_spot_price",
        silver_schema_dir=SILVER_SCHEMA_DIR,
    )

    # Assert
    assert len(captured_run_log) == 1
    assert captured_run_log[0]["pipeline_name"] == "jepx_spot_price_backfill"
    assert captured_run_log[0]["target_scope"] == "fiscal_year=2024..2026"


def test_orchestrated_run_passes_its_run_id_to_raw_and_bronze(
    monkeypatch, captured_run_log
) -> None:
    """The run id has to reach every layer, or the ingestion log and the bronze
    rows name a different run than the one the run log recorded."""
    # Arrange
    raw_calls: list[dict[str, object]] = []
    bronze_calls: list[dict[str, object]] = []

    monkeypatch.setattr(jepx_pipeline, "resolve_target_at", lambda _: "target-datetime")
    monkeypatch.setattr(jepx_pipeline, "ObjectStorageClient", lambda: "storage-client")
    monkeypatch.setattr(
        jepx_pipeline, "JEPXSpotSummaryScraper", lambda: _ClosableScraper()
    )

    def fake_raw(**kwargs: object) -> object:
        raw_calls.append(kwargs)
        return SimpleNamespace(
            skipped=False, year=2026, sha256="abc12345", snapshot_prefix="raw/p"
        )

    def fake_bronze(**kwargs: object) -> int:
        bronze_calls.append(kwargs)
        return 48

    monkeypatch.setattr(jepx_pipeline, "run_source_to_raw_jepx_spot_price", fake_raw)
    monkeypatch.setattr(
        jepx_pipeline, "run_source_to_bronze_jepx_spot_price", fake_bronze
    )
    monkeypatch.setattr(
        jepx_pipeline,
        "run_bronze_to_silver_step",
        lambda **_: jepx_pipeline.PipelineStepResult(
            "bronze_to_silver", "success", "ok"
        ),
    )

    # Act
    jepx_pipeline.run_jepx_orchestrated_pipeline(**_pipeline_kwargs())

    # Assert
    run_id = captured_run_log[0]["run_id"]
    assert raw_calls[0]["execution_id"] == run_id
    assert bronze_calls[0]["execution_id"] == run_id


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
        jepx_pipeline, "run_source_to_bronze_jepx_spot_price", broken_ingest
    )
    monkeypatch.setattr(
        jepx_pipeline, "run_bronze_to_silver_step", lambda **kw: silver_calls.append(kw)
    )

    with pytest.raises(ValueError, match="Failed to decode"):
        jepx_pipeline.run_jepx_orchestrated_pipeline(**_pipeline_kwargs())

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

    monkeypatch.setattr(jepx_pipeline, "run_source_to_raw_jepx_spot_price", unreachable)

    with pytest.raises(ConnectionError, match="source unreachable"):
        jepx_pipeline.run_jepx_orchestrated_pipeline(**_pipeline_kwargs())

    results = captured_run_log[0]["results"]
    assert [(r.name, r.status) for r in results] == [("source_to_raw", "failed")]
    assert scraper.closed is True
