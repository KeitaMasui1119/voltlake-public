"""Shared default values for the CLI (src/main.py and src/cli/commands/*).

Single source of truth for bucket/catalog/schema-path defaults that used to
be repeated as literals across ~20 argparse.add_argument() calls in
src/main.py. See docs/tasks/refactaring_20260817.md section 2.7.
"""

from __future__ import annotations

from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.target_env import target_bucket, target_catalog


def default_bucket() -> str:
    """The bucket of the target catalog (VOLTLAKE_CATALOG), resolved per call.

    A function rather than a constant: argparse defaults are built when the
    parser is, and a constant would be fixed at import, before a test (or a
    caller) can change the environment.
    """
    return target_bucket()


def default_catalog() -> str:
    """The target catalog name (VOLTLAKE_CATALOG), resolved per call."""
    return target_catalog()


SCHEMA_ROOT = ICEBERG_SCHEMA_ROOT
BRONZE_SCHEMA_ROOT = SCHEMA_ROOT / "bronze"
SILVER_SCHEMA_ROOT = SCHEMA_ROOT / "silver"
METADATA_SCHEMA_ROOT = SCHEMA_ROOT / "metadata"


def bronze_schema_path(dataset: str, file_name: str) -> str:
    """Resolve a bronze schema CSV path from the dataset-subfolder convention."""
    return str(BRONZE_SCHEMA_ROOT / dataset / file_name)
