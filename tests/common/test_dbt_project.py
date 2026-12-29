from __future__ import annotations

from typing import Any

import pytest

from common.dbt_project import (
    MARTS_DIR,
    MartModel,
    SourceTable,
    dataset_marts,
    failed_results,
    mart_datasets,
    upstream_sources,
    warned_results,
)
from common.gold_publish import GOLD_SCHEMA_ROOT


def _model(*fqn: str) -> dict[str, Any]:
    return {
        "resource_type": "model",
        "name": fqn[-1],
        "fqn": ["voltlake", *fqn],
        "schema": "gold",
    }


def _source(table: str) -> dict[str, str]:
    return {"source_name": "silver", "identifier": table, "schema": "mounted"}


MANIFEST = {
    "nodes": {
        "model.v.b_daily": _model("marts", "demand", "b_daily"),
        "model.v.a_daily": _model("marts", "demand", "a_daily"),
        "model.v.other_daily": _model("marts", "other", "other_daily"),
        "model.v.stg_demand": _model("staging", "stg_demand"),
        "test.v.not_null": {
            "resource_type": "test",
            "name": "not_null",
            "fqn": ["voltlake", "marts", "demand", "not_null"],
            "schema": "tests",
        },
    },
    "sources": {
        "source.v.silver.x": _source("x"),
        "source.v.silver.y": _source("y"),
        "source.v.silver.unread": _source("unread"),
    },
    "parent_map": {
        "model.v.a_daily": ["model.v.stg_demand", "source.v.silver.y"],
        "model.v.b_daily": ["model.v.stg_demand"],
        "model.v.stg_demand": ["source.v.silver.x"],
    },
}


def test_a_datasets_marts_are_the_models_in_its_folder() -> None:
    marts = dataset_marts(MANIFEST, "demand")

    assert marts == [
        MartModel("model.v.a_daily", "a_daily", "demand", "gold"),
        MartModel("model.v.b_daily", "b_daily", "demand", "gold"),
    ]


def test_a_dataset_without_models_is_refused() -> None:
    with pytest.raises(ValueError, match="No dbt model"):
        dataset_marts(MANIFEST, "missing")


def test_sources_are_followed_through_intermediate_models() -> None:
    sources = upstream_sources(MANIFEST, ["model.v.a_daily"])

    assert sources == [
        SourceTable("silver", "x", "mounted"),
        SourceTable("silver", "y", "mounted"),
    ]


def test_run_results_are_split_into_failed_and_warned() -> None:
    statuses = {
        "model.v.a_daily": "success",
        "test.v.one": "pass",
        "test.v.two": "fail",
        "model.v.b_daily": "error",
        "test.v.three": "skipped",
        "test.v.four": "warn",
    }
    run_results = {
        "results": [{"unique_id": k, "status": v} for k, v in statuses.items()]
    }

    assert failed_results(run_results) == [
        "two: fail",
        "b_daily: error",
        "three: skipped",
    ]
    assert warned_results(run_results) == ["four"]


@pytest.mark.parametrize("dataset", mart_datasets())
def test_every_mart_has_a_schema_csv_and_the_other_way_round(dataset: str) -> None:
    models = {path.stem for path in (MARTS_DIR / dataset).glob("*.sql")}
    schemas = {path.stem for path in (GOLD_SCHEMA_ROOT / dataset).glob("*.csv")}

    assert models == schemas
