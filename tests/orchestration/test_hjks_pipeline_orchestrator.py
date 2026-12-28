from __future__ import annotations

from types import SimpleNamespace
from typing import Any

import pytest

from common.iceberg_window_write import WindowWriteResult
from orchestration import pipeline_run_log
from orchestration import pl_hjks as pipeline


class _Scraper:
    def __init__(self) -> None:
        self.closed = False

    def close(self) -> None:
        self.closed = True


@pytest.fixture(autouse=True)
def run_log(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, Any]]:
    """Capture run log writes so no test reaches a live catalog."""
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
        skipped=False,
        rows=12,
        bronze_error=None,
        silver_rows=900,
    )

    def to_raw(**kw: Any) -> Any:
        state.raw_calls.append(kw)
        return SimpleNamespace(
            skipped=state.skipped,
            sha256="abcdef0123",
            content_length=100,
            snapshot_prefix=None if state.skipped else "raw/hjks/x/",
        )

    def to_bronze(**kw: Any) -> int:
        state.bronze_calls.append(kw)
        if state.bronze_error is not None:
            raise state.bronze_error
        return state.rows

    def outages_silver(client: Any, bucket: str, **kw: Any) -> Any:
        state.silver_calls.append({"client": client, "bucket": bucket, **kw})
        return SimpleNamespace(
            execution_id=kw["execution_id"],
            write=WindowWriteResult("silver.hjks_outages", state.silver_rows),
        )

    def units_silver(**kw: Any) -> Any:
        state.silver_calls.append(kw)
        return SimpleNamespace(
            execution_id=kw["execution_id"],
            write=WindowWriteResult("silver.hjks_units", state.silver_rows),
        )

    for name in ("run_source_to_raw_hjks_outages", "run_source_to_raw_hjks_units"):
        monkeypatch.setattr(pipeline, name, to_raw)
    for name in ("run_raw_to_bronze_hjks_outages", "run_raw_to_bronze_hjks_units"):
        monkeypatch.setattr(pipeline, name, to_bronze)
    monkeypatch.setattr(pipeline, "run_bronze_to_silver_hjks_outages", outages_silver)
    monkeypatch.setattr(pipeline, "run_bronze_to_silver_hjks_units", units_silver)
    monkeypatch.setattr(pipeline, "HjksOutagesScraper", lambda: state.scraper)
    monkeypatch.setattr(pipeline, "HjksUnitsScraper", lambda: state.scraper)
    monkeypatch.setattr(pipeline, "ObjectStorageClient", lambda: "client")
    return state


def _run(hjks_list: str = "outages") -> list[Any]:
    return pipeline.run_hjks_orchestrated_pipeline(
        hjks_list=hjks_list, bucket_name="bucket", catalog_name="catalog"
    )


@pytest.mark.parametrize("hjks_list", ["outages", "units"])
def test_runs_raw_bronze_silver_and_closes_the_scraper(steps, hjks_list) -> None:
    results = _run(hjks_list)

    assert [r.name for r in results] == [
        "source_to_raw",
        "raw_to_bronze",
        "bronze_to_silver",
    ]
    assert all(r.status == "success" for r in results)
    assert steps.scraper.closed is True


@pytest.mark.parametrize(
    ("hjks_list", "dataset"), [("outages", "hjks_outages"), ("units", "hjks_units")]
)
def test_every_layer_gets_the_run_id_the_run_log_records(
    steps, run_log, hjks_list, dataset
) -> None:
    _run(hjks_list)

    run_id = run_log[0]["run_id"]
    assert run_log[0]["pipeline_name"] == dataset
    assert steps.raw_calls[0]["execution_id"] == run_id
    assert steps.bronze_calls[0]["execution_id"] == run_id
    assert steps.silver_calls[0]["execution_id"] == run_id
    assert steps.silver_calls[0]["catalog_name"] == "catalog"


@pytest.mark.parametrize("hjks_list", ["outages", "units"])
def test_a_silver_rebuild_that_wrote_nothing_fails_the_step(steps, hjks_list) -> None:
    steps.silver_rows = 0

    results = _run(hjks_list)

    assert results[-1].status == "failed"
    assert f"no rows reached silver.hjks_{hjks_list}" in results[-1].detail


def test_an_unchanged_file_and_no_new_rows_are_skips_not_failures(steps) -> None:
    steps.skipped = True
    steps.rows = 0

    results = _run()

    assert [r.status for r in results] == ["skipped", "skipped", "success"]


def test_a_step_that_raises_is_recorded_as_failed_and_re_raised(steps, run_log) -> None:
    steps.bronze_error = RuntimeError("catalog down")

    with pytest.raises(RuntimeError, match="catalog down"):
        _run()

    recorded = run_log[0]["results"]
    assert [r.name for r in recorded] == ["source_to_raw", "raw_to_bronze"]
    assert recorded[-1].status == "failed"
    assert steps.silver_calls == []
