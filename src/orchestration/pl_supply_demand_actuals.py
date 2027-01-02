"""supply_demand_actuals orchestrator: Raw -> Bronze -> Silver for one company.

Tohoku / Chugoku / Shikoku publish one CSV per calendar year that grows by a
day's rows daily. So the raw step fetches each *year* in the requested range
once, not once per day, while bronze extracts one day's rows per call and
silver runs once at the end over the whole range. The company is a parameter:
one implementation serves every row of ``SDA_COMPANIES``.

In the first days of January the range spans two years and the new year's file
may not be out. That year is then skipped, so December still loads; silver's
per-day check reports its days once they are overdue.
"""

from __future__ import annotations

import logging
from datetime import UTC, date, datetime, timedelta
from typing import Any

from common.raw_ingestion_log import NoSnapshotFoundError, resolve_latest_raw_object
from common.storage_client import ObjectStorageClient
from common.utils import gen_uuid, get_now_utc, resolve_default_target_date
from orchestration.pipeline_result import (
    STATUS_SKIPPED,
    STATUS_SUCCESS,
    PipelineStepResult,
    describe_silver_scope,
    failed_step_result,
    newest_day_surely_published,
    resolve_required_dates,
    resolve_silver_target_date_window,
    stamp_step_timing,
    verify_dates_reached_silver,
)
from orchestration.pipeline_run_log import record_pipeline_run
from pipeline.supply_demand_actuals.bronze_to_silver_supply_demand_actuals import (
    run_bronze_to_silver_supply_demand_actuals,
)
from pipeline.supply_demand_actuals.raw_to_bronze_supply_demand_actuals import (
    run_raw_to_bronze_supply_demand_actuals,
)
from pipeline.supply_demand_actuals.source_to_raw_supply_demand_actuals import (
    SupplyDemandActualsScraper,
    YearNotPublishedError,
    run_source_to_raw_supply_demand_actuals,
)
from pipeline.supply_demand_actuals.supply_demand_actuals_common import (
    SdaCompany,
    get_company,
)

logger = logging.getLogger(__name__)


def _raw_step(
    *,
    company: SdaCompany,
    storage_client: ObjectStorageClient,
    scraper: SupplyDemandActualsScraper,
    bucket_name: str,
    year: int,
    may_be_unpublished: bool,
    run_id: str,
) -> PipelineStepResult:
    """Fetch one year's file.

    A missing file is a skip only when ``may_be_unpublished``: the newest year
    of a range whose earlier years were found. Alone, a 404 may just as well
    mean that the URL moved, so it is raised.
    """
    try:
        snapshot = run_source_to_raw_supply_demand_actuals(
            storage_client=storage_client,
            scraper=scraper,
            bucket_name=bucket_name,
            year=year,
            company=company.key,
            execution_id=run_id,
        )
    except YearNotPublishedError as error:
        if not may_be_unpublished:
            raise
        logger.warning("%s: %s; skipping that year", company.label, error)
        return PipelineStepResult(
            name="source_to_raw",
            status=STATUS_SKIPPED,
            detail=f"year={year} is not published yet: {error}",
        )
    return _raw_step_result(snapshot)


def _raw_step_result(snapshot: Any) -> PipelineStepResult:
    """Describe one year's raw snapshot attempt."""
    year = snapshot.year
    sha256 = str(snapshot.sha256)[:8]
    if snapshot.skipped:
        return PipelineStepResult(
            name="source_to_raw",
            status=STATUS_SKIPPED,
            detail=f"No snapshot change detected. year={year}, sha256={sha256}",
        )
    return PipelineStepResult(
        name="source_to_raw",
        status=STATUS_SUCCESS,
        detail=(
            "Saved snapshot and updated metadata catalog. "
            f"year={year}, prefix={snapshot.snapshot_prefix}"
        ),
    )


def _bronze_step(
    *,
    company: SdaCompany,
    storage_client: ObjectStorageClient,
    bucket_name: str,
    catalog_name: str,
    target_date: date,
    allow_duplicate_source: bool,
    run_id: str,
) -> PipelineStepResult:
    """Extract one day from the latest snapshot of that day's year."""
    try:
        # A year CSV is re-snapshotted daily and bronze never marks it
        # processed, so "latest" must not be filtered to unprocessed.
        object_key = resolve_latest_raw_object(
            storage_client,
            bucket_name,
            dataset=company.dataset_name,
            fiscal_year=target_date.year,
            require_unprocessed=False,
        )
    except NoSnapshotFoundError as error:
        return PipelineStepResult(
            name="raw_to_bronze", status=STATUS_SKIPPED, detail=str(error)
        )

    row_count = run_raw_to_bronze_supply_demand_actuals(
        client=storage_client,
        company=company.key,
        bucket_name=bucket_name,
        object_key=object_key,
        target_date=target_date,
        catalog_name=catalog_name,
        skip_if_exists=not allow_duplicate_source,
        execution_id=run_id,
    )
    if row_count == 0:
        return PipelineStepResult(
            name="raw_to_bronze",
            status=STATUS_SKIPPED,
            detail=(
                f"target_date={target_date}: no rows ingested "
                "(already in bronze, or not in the year file yet)"
            ),
        )
    return PipelineStepResult(
        name="raw_to_bronze",
        status=STATUS_SUCCESS,
        detail=f"target_date={target_date}, rows={row_count}, source={object_key}",
    )


def run_supply_demand_actuals_orchestrated_pipeline(
    *,
    company: str,
    bucket_name: str,
    from_date: date | None,
    to_date: date | None,
    catalog_name: str,
    allow_duplicate_source: bool,
    silver_from_date: date | None,
    silver_to_date: date | None,
    silver_all_dates: bool = False,
) -> list[PipelineStepResult]:
    """Run the supply_demand_actuals workflow for ``company`` in order.

    The year CSV is fetched once per year in ``from_date..to_date`` (default:
    yesterday, JST); bronze then runs per day. Silver runs once for the
    ingested range, or for the explicit ``silver_*`` window, or for every date
    when ``silver_all_dates`` is set.
    """
    spec = get_company(company)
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
            pipeline_name=spec.dataset_name,
            target_scope=scope,
            results=results,
            catalog_name=catalog_name,
        )

    # The step in flight and its start time, so a raised exception is recorded
    # against the step that raised it rather than lost.
    step = "source_to_raw"
    started_at = get_now_utc()
    storage_client = ObjectStorageClient()
    scraper = SupplyDemandActualsScraper(spec.key)
    try:
        try:
            for year in range(resolved_from_date.year, resolved_to_date.year + 1):
                step, started_at = "source_to_raw", get_now_utc()
                raw_step = _raw_step(
                    company=spec,
                    storage_client=storage_client,
                    scraper=scraper,
                    bucket_name=bucket_name,
                    year=year,
                    may_be_unpublished=(
                        resolved_from_date.year < year == resolved_to_date.year
                    ),
                    run_id=run_id,
                )
                results.append(stamp_step_timing(raw_step, started_at=started_at))
        finally:
            scraper.close()

        current = resolved_from_date
        while current <= resolved_to_date:
            step, started_at = "raw_to_bronze", get_now_utc()
            results.append(
                stamp_step_timing(
                    _bronze_step(
                        company=spec,
                        storage_client=storage_client,
                        bucket_name=bucket_name,
                        catalog_name=catalog_name,
                        target_date=current,
                        allow_duplicate_source=allow_duplicate_source,
                        run_id=run_id,
                    ),
                    started_at=started_at,
                )
            )
            current += timedelta(days=1)

        step, started_at = "bronze_to_silver", get_now_utc()
        silver = run_bronze_to_silver_supply_demand_actuals(
            company=spec.key,
            catalog_name=catalog_name,
            from_date=silver_window[0],
            to_date=silver_window[1],
            execution_id=run_id,
        )
        status, reason = verify_dates_reached_silver(
            required_dates=resolve_required_dates(
                from_date=resolved_from_date,
                to_date=resolved_to_date,
                silver_window=silver_window,
                newest=newest_day_surely_published(get_now_utc()),
            ),
            written_dates=silver.written_dates,
            target_description=silver.write.table_identifier,
        )
        if reason:
            logger.error("bronze_to_silver step failed verification: %s", reason)
        results.append(
            stamp_step_timing(
                PipelineStepResult(
                    name="bronze_to_silver",
                    status=status,
                    detail=(
                        f"execution_id={silver.execution_id}, {scope}, "
                        f"{silver.write.table_identifier}={silver.write.rows_written}"
                        + (f"; {reason}" if reason else "")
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
