"""Filesystem locations inside this repository, resolved from this file.

Every path used to be an absolute literal under the DevContainer's mount
point, so running anywhere else needed a symlink recreating that mount point
on the host.
Anchoring on this module's own location makes the same code work on the WSL
host, in CI's checkout and inside the container alike.
"""

from __future__ import annotations

from pathlib import Path

# src/common/repo_paths.py -> parents[0] = common, [1] = src, [2] = repo root
REPO_ROOT = Path(__file__).resolve().parents[2]

ICEBERG_CONFIG_DIR = REPO_ROOT / "configuration" / "iceberg"
ICEBERG_SCHEMA_ROOT = ICEBERG_CONFIG_DIR / "schema"
# The SQLite catalog DBs are local state, not source: they point at whichever
# metadata file is current on object storage, change on every run, and are
# not in git. Deliberately not configuration/iceberg/catalog/, where git
# tracked dlh_dev.db until 2026-10-04: checking out an older commit rewrites
# that path, and git overwrites an ignored file without warning, which would
# silently rewind the catalog to stale snapshots.
ICEBERG_CATALOG_DIR = ICEBERG_CONFIG_DIR / "local_catalog"
