"""VOLTLAKE_CATALOG is the one switch; the bucket follows the catalog."""

from __future__ import annotations

import pytest

from common.target_env import (
    CATALOG_ENV_VAR,
    STAGE1_DEFAULT_CATALOG,
    target_bucket,
    target_catalog,
)


def test_an_unset_variable_targets_the_current_production_catalog() -> None:
    assert target_catalog({}) == STAGE1_DEFAULT_CATALOG == "dlh_basin"


def test_a_blank_variable_is_treated_as_unset() -> None:
    assert target_catalog({CATALOG_ENV_VAR: "   "}) == "dlh_basin"


def test_the_variable_selects_the_catalog() -> None:
    assert target_catalog({CATALOG_ENV_VAR: "dlh_sandbox"}) == "dlh_sandbox"


def test_the_bucket_is_the_one_in_the_catalogs_warehouse() -> None:
    assert target_bucket({}) == "jp-power-grid-dev"
    assert target_bucket({CATALOG_ENV_VAR: "dlh_sandbox"}) == "jp-power-grid-sandbox"


def test_an_unknown_catalog_is_refused_with_the_defined_ones_listed() -> None:
    with pytest.raises(ValueError, match="dlh_dev, dlh_sandbox"):
        target_bucket({CATALOG_ENV_VAR: "dlh_typo"})


def test_the_environment_is_read_at_call_time(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv(CATALOG_ENV_VAR, raising=False)
    assert target_catalog() == "dlh_basin"
    monkeypatch.setenv(CATALOG_ENV_VAR, "dlh_sandbox")
    assert target_catalog() == "dlh_sandbox"
    assert target_bucket() == "jp-power-grid-sandbox"


def test_resolving_the_bucket_needs_no_storage_endpoint(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # `--help` and parser construction must work on a machine with no .env.
    monkeypatch.delenv("AWS_ENDPOINT_URL", raising=False)
    assert target_bucket({}) == "jp-power-grid-dev"


def test_a_rest_catalog_targets_its_bucket_key() -> None:
    assert target_bucket({CATALOG_ENV_VAR: "dlh_basin_poc"}) == "voltlake-basin-poc"
