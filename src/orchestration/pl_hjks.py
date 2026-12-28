"""HJKS orchestrator: Raw -> Bronze -> Silver for the outage list or the unit list.

Each list is one CSV of the whole list, so a run takes no date: raw saves a
snapshot when the file changed, bronze loads every snapshot the ingestion log
still lists as pending (this run's, or one a failed run left), and silver is
rebuilt whole. The steps are the three commands hjks-pipeline.yml used to run
one after another; this runs them under one run id and records them in
``metadata.pipeline_run_log`` (docs/design/hjks-outages.md).

The two lists are two pipelines, each with its own run: hjks-pipeline.yml
waits a minute between the two downloads, and one list failing says nothing
about the other.
"""

from __future__ import annotations

import logging
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from common.storage_client import ObjectStorageClient
from orchestration.pipeline_result import (
    STATUS_SKIPPED,
    STATUS_SUCCESS,
    PipelineStepResult,
    verify_silver_wrote_rows,
)
from orchestration.recorded_run import RecordedRun
from pipeline.hjks.bronze_to_silver_hjks_outages import (
    run_bronze_to_silver_hjks_outages,
)
from pipeline.hjks.bronze_to_silver_hjks_units import run_bronze_to_silver_hjks_units
from pipeline.hjks.raw_to_bronze_hjks_outages import run_raw_to_bronze_hjks_outages
from pipeline.hjks.raw_to_bronze_hjks_units import run_raw_to_bronze_hjks_units
from pipeline.hjks.source_to_raw_hjks_outages import (
    DATASET_NAME as OUTAGES_DATASET,
)
from pipeline.hjks.source_to_raw_hjks_outages import (
    HjksOutagesScraper,
    run_source_to_raw_hjks_outages,
)
from pipeline.hjks.source_to_raw_hjks_units import (
    DATASET_NAME as UNITS_DATASET,
)
from pipeline.hjks.source_to_raw_hjks_units import (
    HjksUnitsScraper,
    run_source_to_raw_hjks_units,
)

logger = logging.getLogger(__name__)

# Silver is rebuilt over the whole table every run.
TARGET_SCOPE = "whole table"


@dataclass(frozen=True)
class _HjksList:
    """The three layer entrypoints of one list, looked up when the run starts."""

    dataset: str
    scraper: Callable[[], Any]
    to_raw: Callable[..., Any]
    to_bronze: Callable[..., int]
    to_silver: Callable[..., Any]


def _lists() -> dict[str, _HjksList]:
    # Built per call rather than at import, so a test that patches a module
    # attribute (scraper class, layer function) is seen by the run.
    return {
        "outages": _HjksList(
            dataset=OUTAGES_DATASET,
            scraper=HjksOutagesScraper,
            to_raw=run_source_to_raw_hjks_outages,
            to_bronze=run_raw_to_bronze_hjks_outages,
            to_silver=lambda client, bucket, **kw: run_bronze_to_silver_hjks_outages(
                client, bucket, **kw
            ),
        ),
        "units": _HjksList(
            dataset=UNITS_DATASET,
            scraper=HjksUnitsScraper,
            to_raw=run_source_to_raw_hjks_units,
            to_bronze=run_raw_to_bronze_hjks_units,
            # The unit list's silver reads bronze alone, not the newest raw CSV.
            to_silver=lambda client, bucket, **kw: run_bronze_to_silver_hjks_units(
                **kw
            ),
        ),
    }


HJKS_LISTS = ("outages", "units")


def _raw_step_result(snapshot: Any) -> PipelineStepResult:
    sha256 = str(snapshot.sha256)[:8]
    if snapshot.skipped:
        return PipelineStepResult(
            name="source_to_raw",
            status=STATUS_SKIPPED,
            detail=f"No change since the last snapshot. sha256={sha256}",
        )
    return PipelineStepResult(
        name="source_to_raw",
        status=STATUS_SUCCESS,
        detail=(
            f"Saved snapshot. sha256={sha256}, bytes={snapshot.content_length}, "
            f"prefix={snapshot.snapshot_prefix}"
        ),
    )


def run_hjks_orchestrated_pipeline(
    *, hjks_list: str, bucket_name: str, catalog_name: str
) -> list[PipelineStepResult]:
    """Run raw, bronze and silver for one HJKS list, recording the run.

    A step that raises is recorded as failed and the exception re-raised, so the
    run log keeps the failure and the command still exits non-zero.
    """
    spec = _lists()[hjks_list]
    run = RecordedRun(
        pipeline_name=spec.dataset,
        catalog_name=catalog_name,
        target_scope=TARGET_SCOPE,
    )
    storage_client = ObjectStorageClient()
    try:
        run.start("source_to_raw")
        scraper = spec.scraper()
        try:
            snapshot = spec.to_raw(
                storage_client=storage_client,
                scraper=scraper,
                bucket_name=bucket_name,
                execution_id=run.run_id,
            )
        finally:
            scraper.close()
        run.finish(_raw_step_result(snapshot))

        run.start("raw_to_bronze")
        rows = spec.to_bronze(
            client=storage_client,
            bucket_name=bucket_name,
            catalog_name=catalog_name,
            execution_id=run.run_id,
        )
        run.finish(
            PipelineStepResult(
                name="raw_to_bronze",
                status=STATUS_SUCCESS if rows else STATUS_SKIPPED,
                detail=f"rows={rows}"
                + ("" if rows else " (no pending snapshot, or no unseen row)"),
                actual_row_count=rows,
            )
        )

        run.start("bronze_to_silver")
        silver = spec.to_silver(
            storage_client,
            bucket_name,
            catalog_name=catalog_name,
            execution_id=run.run_id,
        )
        status, reason = verify_silver_wrote_rows(
            silver.write.rows_written,
            target_description=silver.write.table_identifier,
        )
        if reason:
            logger.error("bronze_to_silver step failed verification: %s", reason)
        run.finish(
            PipelineStepResult(
                name="bronze_to_silver",
                status=status,
                detail=(
                    f"execution_id={silver.execution_id}, {TARGET_SCOPE}, "
                    f"{silver.write.table_identifier}={silver.write.rows_written}"
                    + (f"; {reason}" if reason else "")
                ),
                actual_row_count=silver.write.rows_written,
            )
        )
    except Exception as error:
        run.fail(error)
        run.record()
        raise

    run.record()
    return run.results
