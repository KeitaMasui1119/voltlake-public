"""HJKS unit list: raw-to-bronze ingestion.

Same shape as the outage list (``source_to_bronze_hjks_outages``): bronze appends
only the rows whose content hash it does not hold, so a revision of a unit (a
new authorized output, say) is a new row and the old one stays. Values stay
strings. Design: docs/design/hjks-outages.md (issue #205).
"""

from __future__ import annotations

from common.repo_paths import ICEBERG_SCHEMA_ROOT
from common.storage_client import ObjectStorageClient
from pipeline.bronze.source_to_bronze_hjks_outages import (
    BRONZE_NAMESPACE,
    run_source_to_bronze_hjks,
)
from pipeline.hjks_common import UNITS_LAYOUT
from pipeline.raw.source_to_raw_hjks_units import DATASET_NAME

TABLE_IDENTIFIER = f"{BRONZE_NAMESPACE}.{DATASET_NAME}"
DEFAULT_SCHEMA_PATH = str(
    ICEBERG_SCHEMA_ROOT / "bronze" / "hjks_units" / "hjks_units.csv"
)


def run_source_to_bronze_hjks_units(
    client: ObjectStorageClient,
    bucket_name: str,
    catalog_name: str,
    object_key: str | None = None,
    execution_id: str | None = None,
    schema_path: str = DEFAULT_SCHEMA_PATH,
) -> int:
    """Load pending unit-list snapshots into ``bronze.hjks_units``."""
    return run_source_to_bronze_hjks(
        client,
        bucket_name,
        catalog_name,
        dataset=DATASET_NAME,
        table_identifier=TABLE_IDENTIFIER,
        schema_path=schema_path,
        layout=UNITS_LAYOUT,
        object_key=object_key,
        execution_id=execution_id,
    )
