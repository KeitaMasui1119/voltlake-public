"""occto_area_demand_actuals orchestrator: Raw -> Bronze -> Silver, all ten areas.

Runs the three commands supply-demand-pipeline.yml used to chain (scrape ->
raw to bronze -> bronze to silver) under one run id and records the steps in
``metadata.pipeline_run_log`` (docs/design/occto-area-demand-actuals.md).

One download holds every area for ``from_date``..``to_date`` (at most 31
days), so raw is one step; bronze loads every pending snapshot and keeps only
new or changed rows; silver is rebuilt over the same dates.
"""

from __future__ import annotations

import logging
from datetime import date

from common.storage_client import ObjectStorageClient
from common.utils import get_now_utc
from orchestration.pipeline_result import (
    STATUS_SKIPPED,
    STATUS_SUCCESS,
    PipelineStepResult,
    describe_silver_scope,
    newest_day_surely_published,
    resolve_required_dates,
    verify_dates_reached_silver,
)
from orchestration.recorded_run import RecordedRun
from pipeline.occto.bronze_to_silver_occto_area_demand_actuals import (
    run_bronze_to_silver_occto_area_demand_actuals,
)
from pipeline.occto.raw_to_bronze_occto_area_demand_actuals import (
    run_raw_to_bronze_occto_area_demand_actuals,
)
from pipeline.occto.source_to_raw_occto_area_demand_actuals import (
    DATASET_NAME,
    OcctoAreaDemandScraper,
    run_source_to_raw_occto_area_demand_actuals,
    validate_date_range,
)

logger = logging.getLogger(__name__)


def run_occto_area_demand_orchestrated_pipeline(
    *,
    from_date: date,
    to_date: date,
    bucket_name: str,
    catalog_name: str,
) -> list[PipelineStepResult]:
    """Download ``from_date``..``to_date``, load bronze, rebuild silver over it."""
    validate_date_range(from_date, to_date)
    scope = describe_silver_scope(from_date, to_date)
    run = RecordedRun(
        pipeline_name=DATASET_NAME, catalog_name=catalog_name, target_scope=scope
    )
    storage_client = ObjectStorageClient()
    try:
        run.start("source_to_raw")
        scraper = OcctoAreaDemandScraper()
        try:
            snapshot = run_source_to_raw_occto_area_demand_actuals(
                storage_client,
                scraper,
                bucket_name,
                from_date=from_date,
                to_date=to_date,
                execution_id=run.run_id,
            )
        finally:
            scraper.close()
        run.finish(
            PipelineStepResult(
                name="source_to_raw",
                status=STATUS_SUCCESS,
                detail=(
                    f"{from_date}..{to_date} -> {snapshot.object_key} "
                    f"({snapshot.content_length} bytes)"
                ),
            )
        )

        run.start("raw_to_bronze")
        rows = run_raw_to_bronze_occto_area_demand_actuals(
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
                + ("" if rows else " (no new or changed row in the download)"),
                actual_row_count=rows,
            )
        )

        run.start("bronze_to_silver")
        silver = run_bronze_to_silver_occto_area_demand_actuals(
            catalog_name=catalog_name,
            from_date=from_date,
            to_date=to_date,
            execution_id=run.run_id,
        )
        status, reason = verify_dates_reached_silver(
            required_dates=resolve_required_dates(
                from_date=from_date,
                to_date=to_date,
                silver_window=(from_date, to_date),
                newest=newest_day_surely_published(get_now_utc()),
            ),
            written_dates=silver.written_dates,
            target_description=silver.write.table_identifier,
        )
        if reason:
            logger.error("bronze_to_silver step failed verification: %s", reason)
        run.finish(
            PipelineStepResult(
                name="bronze_to_silver",
                status=status,
                detail=(
                    f"execution_id={silver.execution_id}, {scope}, "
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
