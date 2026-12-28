"""area_supply_demand orchestrator: Raw -> Bronze -> Silver for one area.

Runs the three commands supply-demand-pipeline.yml used to chain per area
(scrape -> raw to bronze -> bronze to silver) under one run id, and records the
steps in ``metadata.pipeline_run_log`` (docs/design/area-supply-demand.md).

The raw step fetches each requested month (default: last and this month) and
records one step per month. A month the site has not published yet is not a
failure. A month that failed stops the run before bronze, as the ``||`` chain
in the workflow did: bronze and silver stay as the last good run left them,
and the next run fetches the month again.
"""

from __future__ import annotations

import logging
from collections.abc import Sequence

from common.storage_client import ObjectStorageClient
from common.timezones import JST
from common.utils import get_now_utc
from orchestration.pipeline_result import (
    STATUS_FAILED,
    STATUS_SKIPPED,
    STATUS_SUCCESS,
    PipelineStepResult,
    verify_silver_is_fresh,
    verify_silver_wrote_rows,
)
from orchestration.recorded_run import RecordedRun
from pipeline.area_supply_demand.area_supply_demand_common import AREAS
from pipeline.area_supply_demand.bronze_to_silver_area_supply_demand import (
    run_bronze_to_silver_area_supply_demand,
)
from pipeline.area_supply_demand.raw_to_bronze_area_supply_demand import (
    run_raw_to_bronze_area_supply_demand,
)
from pipeline.area_supply_demand.source_to_raw_area_supply_demand import (
    AreaSupplyDemandScraper,
    MonthResult,
    run_source_to_raw_area_supply_demand,
)

logger = logging.getLogger(__name__)

_MONTH_STATUS = {
    "saved": STATUS_SUCCESS,
    "skipped": STATUS_SKIPPED,
    "not_published": STATUS_SKIPPED,
    "failed": STATUS_FAILED,
}


def _month_step_result(month: MonthResult) -> PipelineStepResult:
    detail = f"month={month.ym}, {month.status}"
    if month.sha256:
        detail += f", sha256={month.sha256[:8]}"
    if month.snapshot_prefix:
        detail += f", prefix={month.snapshot_prefix}"
    if month.error:
        detail += f", error={month.error}"
    return PipelineStepResult(
        name="source_to_raw", status=_MONTH_STATUS[month.status], detail=detail
    )


def describe_scope(months: Sequence[str]) -> str:
    """Name what a run covers: the months fetched; silver is the whole table."""
    return f"months={months[0]}..{months[-1]}, silver=all dates"


def run_area_supply_demand_orchestrated_pipeline(
    *,
    area: str,
    months: Sequence[str],
    bucket_name: str,
    catalog_name: str,
) -> list[PipelineStepResult]:
    """Fetch ``months`` of one area, then load bronze and rebuild silver.

    ``months`` is resolved by the caller (``resolve_months``) and must not be
    empty. The caller exits non-zero when any step failed (``has_failed_step``).
    """
    if not months:
        raise ValueError("an area supply-demand run needs at least one month")
    run = RecordedRun(
        pipeline_name=AREAS[area].dataset_name,
        catalog_name=catalog_name,
        target_scope=describe_scope(months),
    )
    storage_client = ObjectStorageClient()
    try:
        run.start("source_to_raw")
        scraper = AreaSupplyDemandScraper()
        try:
            month_results = run_source_to_raw_area_supply_demand(
                storage_client=storage_client,
                scraper=scraper,
                bucket_name=bucket_name,
                area=area,
                months=months,
                execution_id=run.run_id,
            )
        finally:
            scraper.close()
        # The months are fetched in one call, so each month's step carries the
        # whole call's time window rather than a made-up share of it.
        for month in month_results:
            run.finish(_month_step_result(month))

        if any(month.status == "failed" for month in month_results):
            logger.error(
                "Area supply-demand (%s): a month failed at raw, so bronze and "
                "silver are left as they were",
                area,
            )
        else:
            run.start("raw_to_bronze")
            rows = run_raw_to_bronze_area_supply_demand(
                client=storage_client,
                bucket_name=bucket_name,
                area=area,
                catalog_name=catalog_name,
                execution_id=run.run_id,
            )
            run.finish(
                PipelineStepResult(
                    name="raw_to_bronze",
                    status=STATUS_SUCCESS if rows else STATUS_SKIPPED,
                    detail=f"rows={rows}"
                    + ("" if rows else " (no pending snapshot, or no changed row)"),
                    actual_row_count=rows,
                )
            )

            run.start("bronze_to_silver")
            silver = run_bronze_to_silver_area_supply_demand(
                area=area,
                catalog_name=catalog_name,
                execution_id=run.run_id,
            )
            status, reason = verify_silver_wrote_rows(
                silver.write.rows_written,
                target_description=silver.write.table_identifier,
            )
            today = get_now_utc().astimezone(JST).date()
            # A backfill of older months only says nothing about freshness.
            if not reason and months[-1] >= today.strftime("%Y%m"):
                status, reason = verify_silver_is_fresh(
                    silver.newest_value_date,
                    today=today,
                    max_age_days=AREAS[area].max_age_days,
                    target_description=silver.write.table_identifier,
                )
            if reason:
                logger.error("bronze_to_silver step failed verification: %s", reason)
            run.finish(
                PipelineStepResult(
                    name="bronze_to_silver",
                    status=status,
                    detail=(
                        f"execution_id={silver.execution_id}, all dates, "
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
