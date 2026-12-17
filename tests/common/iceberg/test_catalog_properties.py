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
