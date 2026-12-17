"""Unit tests for common/repo_paths.py.

The paths are resolved from the module's own location, so they must point at
this checkout wherever it lives -- the WSL host, CI's runner, or /workspace
inside the container -- without a symlink or an environment variable.
"""

from __future__ import annotations

from pathlib import Path

from common.repo_paths import (
    ICEBERG_CATALOG_DIR,
    ICEBERG_CONFIG_DIR,
    ICEBERG_SCHEMA_ROOT,
    REPO_ROOT,
)

THIS_CHECKOUT = Path(__file__).resolve().parents[2]


def test_repo_root_is_this_checkout() -> None:
    assert REPO_ROOT == THIS_CHECKOUT
    assert (REPO_ROOT / "pyproject.toml").is_file()


def test_iceberg_directories_exist_under_the_repo_root() -> None:
    assert ICEBERG_CONFIG_DIR == REPO_ROOT / "configuration" / "iceberg"
    assert (ICEBERG_CONFIG_DIR / ".pyiceberg.yaml").is_file()
    assert ICEBERG_SCHEMA_ROOT.is_dir()


def test_catalog_dir_is_not_the_path_git_used_to_track() -> None:
    """Git tracked configuration/iceberg/catalog/dlh_dev.db until 2026-10-04.

    Checking out any older commit rewrites that path, and git overwrites an
    ignored file there without warning -- so the live DB must live elsewhere
    or an old checkout silently rewinds the catalog to stale snapshots.
    """
    assert ICEBERG_CATALOG_DIR.parent == ICEBERG_CONFIG_DIR
    assert ICEBERG_CATALOG_DIR != ICEBERG_CONFIG_DIR / "catalog"
