"""Which catalog -- and so which bucket -- this process works against.

There is one switch, VOLTLAKE_CATALOG. The bucket is never configured on its
own: it is the bucket of that catalog's warehouse in `.pyiceberg.yaml`, so the
catalog and the bucket cannot disagree (a sandbox catalog pointed at the
production bucket, say). Table locations are not derived here but from the
catalog a run actually uses (`common.iceberg.catalog.table_location`), so a run
given the sandbox catalog with `--catalog` reads the sandbox even when
VOLTLAKE_CATALOG names production. See docs/design/dev-prd-environment-separation.md.

The variable is read when a function is called, not when the module is
imported, so a test can change it with `monkeypatch.setenv`.

Stage 1 of that design: when the variable is unset, the target is the production
catalog. Since the cutover that is Basin, a REST catalog, so a command that opens
it needs the BASIN_* variables (docs/design/basin-catalog-migration.md). Stage 2 removes
STAGE1_DEFAULT_CATALOG and makes an unset variable an error.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from pathlib import Path

from common.iceberg.catalog import CATALOG_CONFIG_PATH, warehouse_bucket

CATALOG_ENV_VAR = "VOLTLAKE_CATALOG"
STAGE1_DEFAULT_CATALOG = "dlh_basin"


def target_catalog(environ: Mapping[str, str] | None = None) -> str:
    """Return the catalog this process targets (VOLTLAKE_CATALOG, else the default)."""
    source = os.environ if environ is None else environ
    return source.get(CATALOG_ENV_VAR, "").strip() or STAGE1_DEFAULT_CATALOG


def target_bucket(
    environ: Mapping[str, str] | None = None,
    *,
    config_path: Path = CATALOG_CONFIG_PATH,
) -> str:
    """Return the bucket of the target catalog's warehouse."""
    return warehouse_bucket(target_catalog(environ), {}, config_path=config_path)
