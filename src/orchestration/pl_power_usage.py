"""power_usage orchestrator: Raw -> Bronze -> Silver for one area in one run.

power_usage (でんき予報) publishes one daily snapshot CSV per area, so raw runs
once per calendar day in the requested range. Bronze and silver then run once
over the whole range, so all its days share one commit per table; a commit per
day made the tables slower with every day kept
(docs/design/power-usage-bronze-range-commit.md). The area is a parameter: one
implementation serves every row of ``pipeline.power_usage.power_usage_common.AREAS``.
"""

from __future__ import annotations

import logging
from datetime import UTC, date, datetime, timedelta
from typing import Any

from common.raw_ingestion_log import NoSnapshotFoundError
from common.storage_client import ObjectStorageClient
from common.utils import gen_uuid, get_now_utc, resolve_default_target_date
from orchestration.pipeline_result import (
    STATUS_FAILED,
    STATUS_SKIPPED,
    STATUS_SUCCESS,
    PipelineStepResult,
    describe_silver_scope,
    failed_step_result,
    resolve_required_dates,
    resolve_silver_target_date_window,
    stamp_step_timing,
    verify_dates_reached_silver,
)
from orchestration.pipeline_run_log import record_pipeline_run
from pipeline.power_usage.bronze_to_silver_power_usage import (
    SLOTS_PER_DAY,
    PowerUsageBronzeToSilverResult,
    run_bronze_to_silver_power_usage,
)
from pipeline.power_usage.power_usage_common import AREAS, PowerUsageArea
from pipeline.power_usage.raw_to_bronze_power_usage import (
    PowerUsageRangeResult,
    run_raw_to_bronze_power_usage_range,
)
from pipeline.power_usage.source_to_raw_power_usage import (
    PowerUsageScraper,
    run_source_to_raw_power_usage,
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


def _bronze_detail(result: PowerUsageRangeResult) -> str:
    days = result.target_dates
    return f"days={len(days)} ({days[0]}..{days[-1]}), rows={result.row_counts}"


def _describe_blank_demand(
    silver: PowerUsageBronzeToSilverResult, required_dates: list[date]
) -> tuple[list[str], list[str]]:
    """Required days with no demand value at all, and those only partly filled.

    Only the first is a failure: whether every company always fills in every
    slot has not been confirmed, so a partial day is reported and no more.
    """
    empty: list[str] = []
    partial: list[str] = []
    for name, slots in SLOTS_PER_DAY.items():
        table = silver.writes[name].table_identifier
        counts = silver.demand_counts[name]
        # A day without rows is verify_dates_reached_silver's to report.
        for day in (d for d in required_dates if d in counts):
            if counts[day] == 0:
                empty.append(f"{table} for {day}")
            elif counts[day] < slots:
                partial.append(f"{table} for {day} ({counts[day]} of {slots})")
    return empty, partial


def _silver_step_result(
    silver: PowerUsageBronzeToSilverResult, *, scope: str, required_dates: list[date]
) -> PipelineStepResult:
    """Describe the silver step.

    Each of the three tables needs every day, and every day needs demand values.
    """
    written = ", ".join(
        f"{write.table_identifier}={write.rows_written}"
        for write in silver.writes.values()
    )
    detail = f"execution_id={silver.execution_id}, {scope}, {written}"
    status = STATUS_SUCCESS
    for name, write in silver.writes.items():
        table_status, reason = verify_dates_reached_silver(
            required_dates=required_dates,
            written_dates=silver.written_dates[name],
            target_description=write.table_identifier,
        )
        if reason:
            status = table_status
            detail = f"{detail}; {reason}"
            logger.error("bronze_to_silver step failed verification: %s", reason)

    empty, partial = _describe_blank_demand(silver, required_dates)
    if empty:
        status = STATUS_FAILED
        reason = f"no demand value in {', '.join(empty)}"
        detail = f"{detail}; {reason}"
        logger.error("bronze_to_silver step failed verification: %s", reason)
    if partial:
        reason = f"some demand values are blank in {', '.join(partial)}"
        detail = f"{detail}; {reason}"
        logger.warning("%s", reason)
    return PipelineStepResult(name="bronze_to_silver", status=status, detail=detail)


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

    Raw runs per day in ``from_date..to_date`` (default: yesterday, JST), then
    bronze once for all of them. A raw failure stops the run before bronze; the
    days already saved stay pending, and the next run of the range ingests them.
    Silver runs once for the ingested range, or for the explicit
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
                current += timedelta(days=1)
        finally:
            scraper.close()

        step, started_at = "raw_to_bronze", get_now_utc()
        try:
            bronze = run_raw_to_bronze_power_usage_range(
                client=storage_client,
                bucket_name=bucket_name,
                catalog_name=catalog_name,
                from_date=resolved_from_date,
                to_date=resolved_to_date,
                skip_if_exists=not allow_duplicate_source,
                execution_id=run_id,
                area=config.area,
            )
            bronze_result = PipelineStepResult(
                name="raw_to_bronze",
                status=STATUS_SUCCESS,
                detail=_bronze_detail(bronze),
            )
        except NoSnapshotFoundError as error:
            bronze_result = PipelineStepResult(
                name="raw_to_bronze", status=STATUS_SKIPPED, detail=str(error)
            )
        results.append(stamp_step_timing(bronze_result, started_at=started_at))

        step, started_at = "bronze_to_silver", get_now_utc()
        silver = run_bronze_to_silver_power_usage(
            area=config.area,
            catalog_name=catalog_name,
            from_date=silver_window[0],
            to_date=silver_window[1],
            execution_id=run_id,
        )
        results.append(
            stamp_step_timing(
                _silver_step_result(
                    silver,
                    scope=scope,
                    # A day not published yet fails its download at raw, so
                    # every day that got here is required.
                    required_dates=resolve_required_dates(
                        from_date=resolved_from_date,
                        to_date=resolved_to_date,
                        silver_window=silver_window,
                    ),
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
