"""Unit tests for build_catalog_properties() and get_catalog().

.pyiceberg.yaml holds only what does not vary by machine (catalog type,
warehouse bucket). The SQLite path comes from the repo root and the S3
endpoint/region from the same AWS_* variables boto3 and DuckDB read, so
pointing the pipeline at any S3-compatible store is one set of environment variables.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
from pyiceberg.io import S3_REQUEST_TIMEOUT

from common.iceberg import catalog as catalog_module
from common.iceberg.catalog import build_catalog_properties
from common.repo_paths import ICEBERG_CATALOG_DIR

R2_ENV = {
    "AWS_ENDPOINT_URL": "https://account.r2.cloudflarestorage.com",
    "AWS_REGION": "auto",
}


def _write_config(tmp_path: Path, body: str) -> Path:
    path = tmp_path / ".pyiceberg.yaml"
    path.write_text(body, encoding="utf-8")
    return path


def test_properties_combine_file_settings_repo_root_and_environment(
    tmp_path: Path,
) -> None:
    config = _write_config(
        tmp_path,
        "catalog:\n  dlh_dev:\n    type: sql\n    warehouse: s3://jp-power-grid-dev\n",
    )

    properties = build_catalog_properties("dlh_dev", R2_ENV, config_path=config)

    assert properties == {
        "type": "sql",
        "warehouse": "s3://jp-power-grid-dev",
        "uri": f"sqlite:///{ICEBERG_CATALOG_DIR / 'dlh_dev.db'}",
        "s3.endpoint": "https://account.r2.cloudflarestorage.com",
        "s3.region": "auto",
        "s3.request-timeout": "30",
    }


def test_catalog_dir_can_be_redirected_so_tests_leave_the_repo_db_alone(
    tmp_path: Path,
) -> None:
    config = _write_config(tmp_path, "catalog:\n  scratch:\n    type: sql\n")

    properties = build_catalog_properties(
        "scratch", R2_ENV, config_path=config, catalog_dir=tmp_path
    )

    assert properties["uri"] == f"sqlite:///{tmp_path / 'scratch.db'}"


def test_region_defaults_to_us_east_1_like_the_other_storage_clients(
    tmp_path: Path,
) -> None:
    config = _write_config(tmp_path, "catalog:\n  dlh_dev:\n    type: sql\n")

    properties = build_catalog_properties(
        "dlh_dev", {"AWS_ENDPOINT_URL": "http://localhost:9000"}, config_path=config
    )

    assert properties["s3.region"] == "us-east-1"


def test_environment_overrides_an_endpoint_left_in_the_file(tmp_path: Path) -> None:
    config = _write_config(
        tmp_path,
        "catalog:\n  dlh_dev:\n    type: sql\n    s3.endpoint: http://rustfs:9000\n",
    )

    properties = build_catalog_properties("dlh_dev", R2_ENV, config_path=config)

    assert properties["s3.endpoint"] == R2_ENV["AWS_ENDPOINT_URL"]


@pytest.mark.parametrize("name", ["dlh_dev", "dlh_basin"])
def test_every_catalog_waits_longer_than_the_sdk_for_a_stalled_read(
    name: str,
) -> None:
    """The AWS SDK gives up after 3 silent seconds, which failed a run on
    2027-01-01; the key must be the one PyIceberg hands to pyarrow."""
    properties = build_catalog_properties(name, {**R2_ENV, **BASIN_ENV})

    assert float(properties[S3_REQUEST_TIMEOUT]) == 30


def test_missing_endpoint_fails_fast_instead_of_falling_back_to_aws(
    tmp_path: Path,
) -> None:
    config = _write_config(tmp_path, "catalog:\n  dlh_dev:\n    type: sql\n")

    with pytest.raises(ValueError, match="AWS_ENDPOINT_URL"):
        build_catalog_properties("dlh_dev", {}, config_path=config)


def test_unknown_catalog_name_is_rejected(tmp_path: Path) -> None:
    config = _write_config(tmp_path, "catalog:\n  dlh_dev:\n    type: sql\n")

    with pytest.raises(ValueError, match="dlh_typo"):
        build_catalog_properties("dlh_typo", R2_ENV, config_path=config)


def test_repo_config_carries_no_machine_specific_settings() -> None:
    properties = build_catalog_properties("dlh_dev", R2_ENV)

    assert properties["warehouse"] == "s3://jp-power-grid-dev"
    assert properties["uri"] == f"sqlite:///{ICEBERG_CATALOG_DIR / 'dlh_dev.db'}"
    assert properties["s3.endpoint"] == R2_ENV["AWS_ENDPOINT_URL"]


def test_get_catalog_hands_the_built_properties_to_load_catalog(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[str, dict[str, Any]]] = []

    def fake_load_catalog(name: str, **properties: Any) -> str:
        calls.append((name, properties))
        return "catalog"

    monkeypatch.setattr(catalog_module, "load_catalog", fake_load_catalog)
    for key, value in R2_ENV.items():
        monkeypatch.setenv(key, value)

    assert catalog_module.get_catalog("dlh_dev") == "catalog"
    assert calls == [("dlh_dev", build_catalog_properties("dlh_dev", R2_ENV))]


def test_get_catalog_creates_the_untracked_catalog_dir(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """The DB directory is not in git, so a fresh clone or CI has none."""
    catalog_dir = tmp_path / "local_catalog"
    calls: list[dict[str, Any]] = []
    monkeypatch.setattr(catalog_module, "ICEBERG_CATALOG_DIR", catalog_dir)
    monkeypatch.setattr(
        catalog_module, "load_catalog", lambda name, **props: calls.append(props)
    )
    for key, value in R2_ENV.items():
        monkeypatch.setenv(key, value)

    catalog_module.get_catalog("dlh_dev")

    assert catalog_dir.is_dir()
    assert calls[0]["uri"] == f"sqlite:///{catalog_dir / 'dlh_dev.db'}"


def test_warehouse_bucket_is_read_from_the_catalog_config(tmp_path: Path) -> None:
    config = _write_config(
        tmp_path,
        "catalog:\n  dlh_dev:\n    type: sql\n    warehouse: s3://jp-power-grid-dev\n",
    )

    assert (
        catalog_module.warehouse_bucket("dlh_dev", R2_ENV, config_path=config)
        == "jp-power-grid-dev"
    )


REST_CONFIG = (
    "catalog:\n"
    "  dlh_dev:\n    type: sql\n    warehouse: s3://jp-power-grid-dev\n"
    "  poc:\n    type: rest\n    bucket: poc-bucket\n"
    "    uri_env: POC_URI\n    warehouse_env: POC_WAREHOUSE\n    token_env: POC_TOKEN\n"
)
REST_ENV = {
    **R2_ENV,
    "POC_URI": "https://catalog.example/iceberg/acct_poc",
    "POC_WAREHOUSE": "acct_poc-bucket",
    "POC_TOKEN": "secret-token",
}


def test_a_rest_catalog_takes_uri_warehouse_and_token_from_the_named_variables(
    tmp_path: Path,
) -> None:
    config = _write_config(tmp_path, REST_CONFIG)

    properties = build_catalog_properties("poc", REST_ENV, config_path=config)

    assert properties == {
        "type": "rest",
        "uri": "https://catalog.example/iceberg/acct_poc",
        "warehouse": "acct_poc-bucket",
        "token": "secret-token",
        "s3.endpoint": R2_ENV["AWS_ENDPOINT_URL"],
        "s3.region": "auto",
        "s3.request-timeout": "30",
    }


def test_a_rest_catalog_fails_naming_every_missing_variable(tmp_path: Path) -> None:
    config = _write_config(tmp_path, REST_CONFIG)
    env = {**REST_ENV, "POC_URI": " ", "POC_TOKEN": ""}

    with pytest.raises(ValueError, match="POC_URI, POC_TOKEN"):
        build_catalog_properties("poc", env, config_path=config)


def test_a_rest_catalog_without_an_env_key_is_a_config_error(tmp_path: Path) -> None:
    config = _write_config(
        tmp_path, "catalog:\n  poc:\n    type: rest\n    bucket: b\n"
    )

    with pytest.raises(ValueError, match="uri_env"):
        build_catalog_properties("poc", REST_ENV, config_path=config)


def test_the_bucket_key_wins_over_the_warehouse(tmp_path: Path) -> None:
    config = _write_config(tmp_path, REST_CONFIG)

    assert catalog_module.warehouse_bucket("poc", {}, config_path=config) == (
        "poc-bucket"
    )


def test_configured_buckets_are_those_of_sql_catalogs_only(tmp_path: Path) -> None:
    """bootstrap-storage creates these; the PoC bucket is made by hand."""
    config = _write_config(tmp_path, REST_CONFIG)

    assert catalog_module.configured_warehouse_buckets(config_path=config) == [
        "jp-power-grid-dev"
    ]


def test_is_sql_catalog_reads_the_type(tmp_path: Path) -> None:
    config = _write_config(tmp_path, REST_CONFIG)

    assert catalog_module.is_sql_catalog("dlh_dev", config_path=config)
    assert not catalog_module.is_sql_catalog("poc", config_path=config)


def test_the_repo_poc_catalog_is_rest_on_its_own_bucket() -> None:
    assert not catalog_module.is_sql_catalog("dlh_basin_poc")
    assert catalog_module.warehouse_bucket("dlh_basin_poc", {}) == "voltlake-basin-poc"
    assert "voltlake-basin-poc" not in catalog_module.configured_warehouse_buckets()


BASIN_ENV = {
    "AWS_ENDPOINT_URL": "https://account.example.invalid",
    "BASIN_URI": "https://catalog.example.invalid/acct/bucket",
    "BASIN_WAREHOUSE": "acct_jp-power-grid-dev",
    "BASIN_TOKEN": "not-a-real-token",
}


def test_the_repo_basin_catalog_is_rest_on_the_production_bucket() -> None:
    # Basin migration P3: Data Catalog is enabled on jp-power-grid-dev itself,
    # so raw, the ingestion log and today's R2 keys stay as they are.
    assert not catalog_module.is_sql_catalog("dlh_basin")
    assert catalog_module.warehouse_bucket("dlh_basin", {}) == "jp-power-grid-dev"


def test_the_repo_basin_catalog_reads_its_connection_from_the_environment() -> None:
    properties = build_catalog_properties("dlh_basin", BASIN_ENV)

    assert properties["uri"] == BASIN_ENV["BASIN_URI"]
    assert properties["warehouse"] == BASIN_ENV["BASIN_WAREHOUSE"]
    assert properties["token"] == BASIN_ENV["BASIN_TOKEN"]


def test_the_repo_basin_catalog_names_what_is_missing() -> None:
    with pytest.raises(ValueError, match="BASIN_URI, BASIN_WAREHOUSE, BASIN_TOKEN"):
        build_catalog_properties(
            "dlh_basin", {"AWS_ENDPOINT_URL": BASIN_ENV["AWS_ENDPOINT_URL"]}
        )


def test_the_repo_basin_catalog_adds_no_bucket_to_bootstrap() -> None:
    # bootstrap-storage creates SQL catalogs' buckets only; the production
    # bucket is there already because dlh_dev uses it.
    assert catalog_module.configured_warehouse_buckets() == [
        "jp-power-grid-dev",
        "jp-power-grid-sandbox",
    ]
