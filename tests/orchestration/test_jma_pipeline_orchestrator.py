from __future__ import annotations

from datetime import date
from typing import Any

import pytest

from common.iceberg_window_write import WindowWriteResult
from orchestration import pl_jma_weather_forecast as jma_pipeline
from orchestration.pipeline_result import (
    STATUS_FAILED,
    STATUS_SKIPPED,
    STATUS_SUCCESS,
)
from pipeline.jma.bronze_to_silver_jma_forecast import (
    AREA_MAPPING_TABLE,
    DAILY_TABLE,
    POP_TABLE,
    TEMP_TABLE,
    JMAForecastBronzeToSilverResult,
)
from pipeline.jma.source_to_raw_jma_forecast import JMAOfficeResult


def _pipeline_kwargs(**overrides: Any) -> dict[str, Any]:
    kwargs: dict[str, Any] = {
        "bucket_name": "jp-power-grid-dev",
        "catalog_name": "dlh_dev",
        "allow_duplicate_source": False,
        "bronze_location": "s3://jp-power-grid-dev/bronze/jma_forecast",
        "silver_schema_dir": "/schema/silver/jma_forecast",
        "silver_from_date": None,
        "silver_to_date": None,
    }
    kwargs.update(overrides)
    return kwargs


def _silver_result(
    *, daily: int = 40, pop: int = 90, temp: int = 30, mapping: int = 10
) -> JMAForecastBronzeToSilverResult:
    return JMAForecastBronzeToSilverResult(
        execution_id="run",
        writes=(
            WindowWriteResult(DAILY_TABLE, daily),
            WindowWriteResult(POP_TABLE, pop),
            WindowWriteResult(TEMP_TABLE, temp),
            WindowWriteResult(AREA_MAPPING_TABLE, mapping),
        ),
    )


class _Scraper:
    closed = False

    def close(self) -> None:
        self.closed = True


@pytest.fixture
def layers(monkeypatch) -> dict[str, Any]:
    """Stub the three layers and record how each was called."""
    state: dict[str, Any] = {
        "raw_results": [
            JMAOfficeResult("130000", "saved"),
            JMAOfficeResult("270000", "skipped"),
        ],
        "bronze_rows": 277,
        "bronze_error": None,
        "silver_result": _silver_result(),
        "calls": {},
        "scraper": _Scraper(),
        "run_log": [],
    }

    def raw(**kwargs):
        state["calls"]["raw"] = kwargs
        return state["raw_results"]

    def bronze(**kwargs):
        state["calls"]["bronze"] = kwargs
        if state["bronze_error"]:
            raise state["bronze_error"]
        return state["bronze_rows"]

    def silver(**kwargs):
        state["calls"]["silver"] = kwargs
        return state["silver_result"]

    monkeypatch.setattr(jma_pipeline, "ObjectStorageClient", lambda: "storage-client")
    monkeypatch.setattr(jma_pipeline, "JMAForecastScraper", lambda: state["scraper"])
    monkeypatch.setattr(jma_pipeline, "run_source_to_raw_jma_forecast", raw)
    monkeypatch.setattr(jma_pipeline, "run_raw_to_bronze_jma_forecast", bronze)
    monkeypatch.setattr(jma_pipeline, "run_bronze_to_silver_jma_forecast", silver)
    monkeypatch.setattr(
        jma_pipeline,
        "record_pipeline_run",
        lambda **kwargs: state["run_log"].append(kwargs) or len(kwargs),
    )
    return state


def _by_name(results) -> dict[str, Any]:
    return {result.name: result for result in results}


def test_new_snapshots_flow_through_all_three_layers(layers) -> None:
    results = _by_name(jma_pipeline.run_jma_orchestrated_pipeline(**_pipeline_kwargs()))

    assert results["source_to_raw"].status == STATUS_SUCCESS
    assert results["raw_to_bronze"].status == STATUS_SUCCESS
    assert "rows=277" in results["raw_to_bronze"].detail
    assert results["bronze_to_silver"].status == STATUS_SUCCESS
    assert layers["scraper"].closed


def test_the_row_steps_record_how_many_rows_they_moved(layers) -> None:
    """The run log answers "how many rows reached silver" from these counts."""
    results = _by_name(jma_pipeline.run_jma_orchestrated_pipeline(**_pipeline_kwargs()))

    assert results["source_to_raw"].actual_row_count is None
    assert results["raw_to_bronze"].actual_row_count == 277
    # daily 40 + pop 90 + temp 30 + mapping 10
    assert results["bronze_to_silver"].actual_row_count == 170


def test_every_layer_and_the_run_log_share_one_run_id(layers) -> None:
    jma_pipeline.run_jma_orchestrated_pipeline(**_pipeline_kwargs())

    run_ids = {
        layers["calls"]["raw"]["execution_id"],
        layers["calls"]["bronze"]["execution_id"],
        layers["calls"]["silver"]["execution_id"],
        layers["run_log"][0]["run_id"],
    }
    assert len(run_ids) == 1
    assert len(layers["run_log"]) == 1
    assert layers["run_log"][0]["pipeline_name"] == "jma_forecast"


def test_nothing_new_skips_every_layer(layers) -> None:
    layers["raw_results"] = [JMAOfficeResult("130000", "skipped")]
    layers["bronze_rows"] = 0

    results = _by_name(jma_pipeline.run_jma_orchestrated_pipeline(**_pipeline_kwargs()))

    assert results["source_to_raw"].status == STATUS_SKIPPED
    assert results["raw_to_bronze"].status == STATUS_SKIPPED
    assert results["bronze_to_silver"].status == STATUS_SKIPPED
    assert "silver" not in layers["calls"]


def test_a_failed_office_does_not_stop_the_other_offices(layers) -> None:
    layers["raw_results"] = [
        JMAOfficeResult("130000", "saved"),
        JMAOfficeResult("270000", "failed", error="HTTP 503"),
    ]

    results = _by_name(jma_pipeline.run_jma_orchestrated_pipeline(**_pipeline_kwargs()))

    assert results["source_to_raw"].status == STATUS_FAILED
    assert "270000" in results["source_to_raw"].detail
    assert "HTTP 503" in results["source_to_raw"].detail
    assert results["raw_to_bronze"].status == STATUS_SUCCESS
    assert results["bronze_to_silver"].status == STATUS_SUCCESS


def test_a_bronze_error_fails_the_step_and_skips_silver(layers) -> None:
    layers["bronze_error"] = ValueError("Cannot flatten s3://b/k: bad json")

    results = _by_name(jma_pipeline.run_jma_orchestrated_pipeline(**_pipeline_kwargs()))

    assert results["raw_to_bronze"].status == STATUS_FAILED
    assert "bad json" in results["raw_to_bronze"].detail
    assert results["bronze_to_silver"].status == STATUS_SKIPPED
    assert "bronze failed" in results["bronze_to_silver"].detail
    assert "silver" not in layers["calls"]
    assert len(layers["run_log"]) == 1


def test_a_named_silver_range_rebuilds_even_when_nothing_is_new(layers) -> None:
    layers["raw_results"] = [JMAOfficeResult("130000", "skipped")]
    layers["bronze_rows"] = 0

    results = _by_name(
        jma_pipeline.run_jma_orchestrated_pipeline(
            **_pipeline_kwargs(
                silver_from_date=date(2026, 11, 1), silver_to_date=date(2026, 11, 2)
            )
        )
    )

    assert results["bronze_to_silver"].status == STATUS_SUCCESS
    assert layers["calls"]["silver"]["from_date"] == date(2026, 11, 1)
    assert layers["calls"]["silver"]["to_date"] == date(2026, 11, 2)


def test_from_raw_fetches_nothing_and_loads_what_raw_holds(layers) -> None:
    results = _by_name(
        jma_pipeline.run_jma_orchestrated_pipeline(**_pipeline_kwargs(from_raw=True))
    )

    assert "raw" not in layers["calls"]
    assert results["source_to_raw"].status == STATUS_SKIPPED
    assert results["raw_to_bronze"].status == STATUS_SUCCESS
    assert results["bronze_to_silver"].status == STATUS_SUCCESS
    assert len(layers["run_log"]) == 1


def test_from_raw_rebuilds_silver_even_when_bronze_gained_nothing(layers) -> None:
    """Re-running the job after a silver failure must rebuild silver."""
    layers["bronze_rows"] = 0

    results = _by_name(
        jma_pipeline.run_jma_orchestrated_pipeline(**_pipeline_kwargs(from_raw=True))
    )

    assert results["raw_to_bronze"].status == STATUS_SKIPPED
    assert results["bronze_to_silver"].status == STATUS_SUCCESS


def test_from_raw_still_holds_silver_back_after_a_bronze_error(layers) -> None:
    layers["bronze_error"] = ValueError("Cannot flatten s3://b/k: bad json")

    results = _by_name(
        jma_pipeline.run_jma_orchestrated_pipeline(**_pipeline_kwargs(from_raw=True))
    )

    assert results["raw_to_bronze"].status == STATUS_FAILED
    assert "silver" not in layers["calls"]


def test_from_raw_fails_when_a_silver_table_wrote_nothing(layers) -> None:
    """The daily job had no such check while it called the silver command."""
    layers["silver_result"] = _silver_result(pop=0)

    results = _by_name(
        jma_pipeline.run_jma_orchestrated_pipeline(**_pipeline_kwargs(from_raw=True))
    )

    assert results["bronze_to_silver"].status == STATUS_FAILED


def test_silver_defaults_to_every_forecast_date(layers) -> None:
    jma_pipeline.run_jma_orchestrated_pipeline(**_pipeline_kwargs())

    assert layers["calls"]["silver"]["from_date"] is None
    assert layers["calls"]["silver"]["to_date"] is None


def test_the_options_reach_the_layers(layers) -> None:
    jma_pipeline.run_jma_orchestrated_pipeline(
        **_pipeline_kwargs(allow_duplicate_source=True)
    )

    assert layers["calls"]["raw"]["bucket_name"] == "jp-power-grid-dev"
    assert layers["calls"]["bronze"]["skip_if_exists"] is False
    assert layers["calls"]["bronze"]["catalog_name"] == "dlh_dev"
    assert layers["calls"]["silver"]["bronze_location"].endswith("bronze/jma_forecast")
    assert layers["calls"]["silver"]["schema_dir"] == "/schema/silver/jma_forecast"


def test_a_silver_table_that_wrote_nothing_fails_the_step(layers) -> None:
    layers["silver_result"] = _silver_result(pop=0)

    results = _by_name(jma_pipeline.run_jma_orchestrated_pipeline(**_pipeline_kwargs()))

    assert results["bronze_to_silver"].status == STATUS_FAILED
    assert POP_TABLE in results["bronze_to_silver"].detail


def test_verify_accepts_a_complete_write() -> None:
    assert jma_pipeline.verify_jma_silver_writes(_silver_result().writes) == (
        STATUS_SUCCESS,
        "",
    )


def test_verify_rejects_a_mapping_of_the_wrong_size() -> None:
    status, reason = jma_pipeline.verify_jma_silver_writes(
        _silver_result(mapping=9).writes
    )

    assert status == STATUS_FAILED
    assert AREA_MAPPING_TABLE in reason


def test_verify_rejects_a_missing_table() -> None:
    status, reason = jma_pipeline.verify_jma_silver_writes(_silver_result().writes[:2])

    assert status == STATUS_FAILED
    assert TEMP_TABLE in reason
