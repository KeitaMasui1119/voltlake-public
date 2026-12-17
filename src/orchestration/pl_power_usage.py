"""power_usage orchestrator: Raw -> Bronze -> Silver for one area in one run.

power_usage (でんき予報) publishes one daily snapshot CSV per area, so raw and
bronze run once per calendar day in the requested range, and silver runs once
at the end over the whole range so every day shares one window replace. The
area is a parameter: one implementation serves every row of
``pipeline.power_usage_common.AREAS``.
"""

from __future__ import annotations

import logging
from datetime import UTC, date, datetime, timedelta
from typing import Any

from common.raw_ingestion_log import NoSnapshotFoundError
from common.storage_client import ObjectStorageClient
from common.utils import gen_uuid, get_now_utc, resolve_default_target_date
from orchestration.pipeline_result import (
    STATUS_SKIPPED,
    STATUS_SUCCESS,
    PipelineStepResult,
    describe_silver_scope,
    failed_step_result,
    resolve_silver_target_date_window,
    stamp_step_timing,
)
from orchestration.pipeline_run_log import record_pipeline_run
from pipeline.bronze.source_to_bronze_power_usage import (
    run_source_to_bronze_power_usage,
)
from pipeline.power_usage_common import AREAS, PowerUsageArea
from pipeline.raw.source_to_raw_power_usage import (
    PowerUsageScraper,
    run_source_to_raw_power_usage,
)
from pipeline.silver.bronze_to_silver_power_usage import (
    run_bronze_to_silver_power_usage,
)

logger = logging.getLogger(__name__)


def _resolve_area(area: str) -> PowerUsageArea:
    config = AREAS.get(area)
    if config is None:
        raise ValueError(
            f"Unknown power_usage area: {area!r} (expected one of {sorted(AREAS)})"
        )
    return config


def _raw_step_result(snapshot: Any) -> PipelineStepResult:
    """Describe one day's raw snapshot attempt."""
    if snapshot.skipped:
        return PipelineStepResult(
            name="source_to_raw",
            status=STATUS_SKIPPED,
            detail=(
                "No snapshot change detected. "
                f"target_date={snapshot.target_date}, sha256={snapshot.sha256[:8]}"
            ),
        )
    return PipelineStepResult(
        name="source_to_raw",
        status=STATUS_SUCCESS,
        detail=(
            "Saved snapshot and updated metadata catalog. "
            f"target_date={snapshot.target_date}, prefix={snapshot.snapshot_prefix}"
        ),
    )


def run_power_usage_orchestrated_pipeline(
    *,
    area: str,
    bucket_name: str,
    from_date: date | None,
    to_date: date | None,
    catalog_name: str,
    allow_duplicate_source: bool,
    silver_from_date: date | None,
    silver_to_date: date | None,
    silver_all_dates: bool = False,
) -> list[PipelineStepResult]:
    """Run the power_usage workflow for ``area`` in dependency order.

    Raw and bronze run per day in ``from_date..to_date`` (default: yesterday,
    JST). Silver runs once for the ingested range, or for the explicit
    ``silver_*`` window, or for every date when ``silver_all_dates`` is set.
    """
    config = _resolve_area(area)
    results: list[PipelineStepResult] = []
    run_id = gen_uuid()

    resolved_from_date = from_date or resolve_default_target_date(datetime.now(UTC))
    resolved_to_date = to_date or resolved_from_date
    silver_window = resolve_silver_target_date_window(
        silver_from_date=silver_from_date,
        silver_to_date=silver_to_date,
        silver_all_dates=silver_all_dates,
        snapshot_from_date=resolved_from_date,
        snapshot_to_date=resolved_to_date,
    )
    scope = describe_silver_scope(*silver_window)

    def record() -> None:
        record_pipeline_run(
            run_id=run_id,
            pipeline_name=f"power_usage_{config.area}",
            target_scope=scope,
            results=results,
            catalog_name=catalog_name,
        )

    # The step in flight and its start time, so a raised exception is recorded
    # against the step that raised it rather than lost.
    step = "source_to_raw"
    started_at = get_now_utc()
    storage_client = ObjectStorageClient()
    scraper = PowerUsageScraper(config)
    try:
        try:
            current = resolved_from_date
            while current <= resolved_to_date:
                step, started_at = "source_to_raw", get_now_utc()
                snapshot = run_source_to_raw_power_usage(
                    storage_client=storage_client,
                    scraper=scraper,
                    bucket_name=bucket_name,
                    target_date=current,
                    execution_id=run_id,
                )
                results.append(
                    stamp_step_timing(_raw_step_result(snapshot), started_at=started_at)
                )

                step, started_at = "raw_to_bronze", get_now_utc()
                try:
                    row_counts = run_source_to_bronze_power_usage(
                        client=storage_client,
                        bucket_name=bucket_name,
                        object_key=None,
                        source_file_name=None,
                        catalog_name=catalog_name,
                        skip_if_exists=not allow_duplicate_source,
                        target_date=current,
                        use_ingestion_log=True,
                        require_unprocessed=True,
                        update_ingestion_log_status=True,
                        execution_id=run_id,
                        area=config.area,
                    )
                    bronze_result = PipelineStepResult(
                        name="raw_to_bronze",
                        status=STATUS_SUCCESS,
                        detail=f"target_date={current}, rows={row_counts}",
                    )
                except NoSnapshotFoundError as error:
                    bronze_result = PipelineStepResult(
                        name="raw_to_bronze",
                        status=STATUS_SKIPPED,
                        detail=str(error),
                    )
                results.append(stamp_step_timing(bronze_result, started_at=started_at))

                current += timedelta(days=1)
        finally:
            scraper.close()

        step, started_at = "bronze_to_silver", get_now_utc()
        silver = run_bronze_to_silver_power_usage(
            area=config.area,
            catalog_name=catalog_name,
            from_date=silver_window[0],
            to_date=silver_window[1],
            execution_id=run_id,
        )
        written = ", ".join(
            f"{write.table_identifier}={write.rows_written}"
            for write in silver.writes.values()
        )
        results.append(
            stamp_step_timing(
                PipelineStepResult(
                    name="bronze_to_silver",
                    status=STATUS_SUCCESS,
                    detail=f"execution_id={silver.execution_id}, {scope}, {written}",
                ),
                started_at=started_at,
            )
        )
    except Exception as error:
        results.append(
            stamp_step_timing(failed_step_result(step, error), started_at=started_at)
        )
        record()
        raise

    record()
    return results
