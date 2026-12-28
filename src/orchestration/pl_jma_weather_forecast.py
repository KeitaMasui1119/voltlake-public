"""JMA forecast pipeline orchestrator for end-to-end workflow execution.

Runs the JMA forecast steps in dependency order:
1. Source -> Raw (one forecast JSON per power-area office)
2. Raw -> Bronze (every snapshot the ingestion log lists as pending)
3. Bronze -> Silver (DuckDB pivot + PyIceberg window replace)

Unlike the daily datasets there is no date to loop over: the JMA API only
serves the newest issuance, so a run fetches "now" and whatever raw snapshots
are still pending. Silver runs only when bronze gained rows (or the caller
named a range), so a run that finds nothing new rebuilds nothing.

``from_raw`` starts at step 2. The daily job (jma-pipeline.yml) uses it: the
Cloudflare Worker and jma-xml.yml already collect raw, so fetching here again
would double up a collection run
(docs/architecture/pl_jma_weather_forecast_design.md).
"""

from __future__ import annotations

import logging
from collections.abc import Sequence
from datetime import date

from common.iceberg_window_write import WindowWriteResult
from common.storage_client import ObjectStorageClient
from common.utils import gen_uuid, get_now_utc
from orchestration.pipeline_result import (
    STATUS_FAILED,
    STATUS_SKIPPED,
    STATUS_SUCCESS,
    PipelineStepResult,
    stamp_step_timing,
)
from orchestration.pipeline_run_log import record_pipeline_run
from pipeline.jma.bronze_to_silver_jma_forecast import (
    AREA_MAPPING_TABLE,
    DAILY_TABLE,
    POP_TABLE,
    TEMP_TABLE,
    run_bronze_to_silver_jma_forecast,
)
from pipeline.jma.raw_to_bronze_jma_forecast import (
    run_raw_to_bronze_jma_forecast,
)
from pipeline.jma.source_to_raw_jma_forecast import (
    JMA_OFFICES,
    JMAForecastScraper,
    JMAOfficeResult,
    run_source_to_raw_jma_forecast,
)

logger = logging.getLogger(__name__)

PIPELINE_NAME = "jma_forecast"
FORECAST_TABLES = (DAILY_TABLE, POP_TABLE, TEMP_TABLE)


def _describe_silver_scope(from_date: date | None, to_date: date | None) -> str:
    """Name the forecast dates a silver run covers, for logs and the run log."""
    if from_date is None:
        return "all forecast dates"
    return f"forecast_date={from_date}..{to_date or from_date}"


def summarize_raw_results(results: Sequence[JMAOfficeResult]) -> PipelineStepResult:
    """Fold the per-office outcomes into the source_to_raw step.

    One failed office fails the step -- its forecast cannot be fetched later --
    but the run still moves on, because the other offices' snapshots are
    already saved and waiting for bronze.
    """
    saved = sum(result.status == "saved" for result in results)
    skipped = sum(result.status == "skipped" for result in results)
    failed = [result for result in results if result.status == "failed"]
    detail = f"saved={saved}, skipped={skipped}, failed={len(failed)}"
    if failed:
        offices = ", ".join(
            f"{result.office_code} ({result.error})" for result in failed
        )
        return PipelineStepResult(
            name="source_to_raw",
            status=STATUS_FAILED,
            detail=f"{detail}; failed offices: {offices}",
        )
    return PipelineStepResult(
        name="source_to_raw",
        status=STATUS_SUCCESS if saved else STATUS_SKIPPED,
        detail=detail,
    )


def verify_jma_silver_writes(writes: Sequence[WindowWriteResult]) -> tuple[str, str]:
    """Judge a silver run from what each table wrote.

    Mirrors ``verify_silver_row_counts``: a silver run that follows new bronze
    rows has no legitimate empty table, so a forecast table that wrote nothing
    (or is missing) means the pivot quietly dropped everything. The mapping is
    written from ``JMA_OFFICES`` rather than from bronze, so it must hold
    exactly one row per office.
    """
    written = {write.table_identifier: write.rows_written for write in writes}
    for table in FORECAST_TABLES:
        if not written.get(table):
            return STATUS_FAILED, f"{table} wrote no rows"
    mapping_rows = written.get(AREA_MAPPING_TABLE)
    if mapping_rows != len(JMA_OFFICES):
        return (
            STATUS_FAILED,
            f"{AREA_MAPPING_TABLE} wrote {mapping_rows} rows, "
            f"expected {len(JMA_OFFICES)}",
        )
    return STATUS_SUCCESS, ""


def _run_raw_step(
    *, storage_client: ObjectStorageClient, bucket_name: str, run_id: str
) -> PipelineStepResult:
    scraper = JMAForecastScraper()
    try:
        office_results = run_source_to_raw_jma_forecast(
            storage_client=storage_client,
            scraper=scraper,
            bucket_name=bucket_name,
            execution_id=run_id,
        )
    finally:
        scraper.close()
    return summarize_raw_results(office_results)


def _run_bronze_step(
    *,
    storage_client: ObjectStorageClient,
    bucket_name: str,
    catalog_name: str,
    allow_duplicate_source: bool,
    run_id: str,
) -> tuple[PipelineStepResult, int]:
    """Load pending snapshots; returns the step and the rows it appended."""
    try:
        row_count = run_raw_to_bronze_jma_forecast(
            client=storage_client,
            bucket_name=bucket_name,
            catalog_name=catalog_name,
            skip_if_exists=not allow_duplicate_source,
            execution_id=run_id,
        )
    except Exception as error:
        # A snapshot that will not flatten stops the whole append, so every
        # later snapshot waits behind it. Nothing is quarantined here: the
        # failed step and the exit code are the alarm, and the error names
        # the object to fix.
        logger.error("raw_to_bronze step failed: %s", error, exc_info=True)
        return (
            PipelineStepResult(
                name="raw_to_bronze",
                status=STATUS_FAILED,
                detail=f"{type(error).__name__}: {error}",
            ),
            0,
        )
    if row_count == 0:
        return (
            PipelineStepResult(
                name="raw_to_bronze",
                status=STATUS_SKIPPED,
                detail="No pending snapshot to load",
            ),
            0,
        )
    return (
        PipelineStepResult(
            name="raw_to_bronze",
            status=STATUS_SUCCESS,
            detail=f"rows={row_count}",
            actual_row_count=row_count,
        ),
        row_count,
    )


def _run_silver_step(
    *,
    catalog_name: str,
    bronze_location: str | None,
    silver_schema_dir: str,
    from_date: date | None,
    to_date: date | None,
    run_id: str,
) -> PipelineStepResult:
    scope = _describe_silver_scope(from_date, to_date)
    try:
        result = run_bronze_to_silver_jma_forecast(
            catalog_name=catalog_name,
            bronze_location=bronze_location,
            schema_dir=silver_schema_dir,
            from_date=from_date,
            to_date=to_date,
            execution_id=run_id,
        )
    except Exception as error:
        logger.error("bronze_to_silver step failed: %s", error, exc_info=True)
        return PipelineStepResult(
            name="bronze_to_silver",
            status=STATUS_FAILED,
            detail=f"{scope}; {type(error).__name__}: {error}",
        )

    status, reason = verify_jma_silver_writes(result.writes)
    written = ", ".join(
        f"{write.table_identifier}={write.rows_written}" for write in result.writes
    )
    detail = f"execution_id={result.execution_id}, {scope}, {written}"
    if reason:
        detail = f"{detail}; {reason}"
        logger.error("bronze_to_silver step failed verification: %s", reason)
    return PipelineStepResult(
        name="bronze_to_silver",
        status=status,
        detail=detail,
        actual_row_count=sum(write.rows_written for write in result.writes),
    )


def run_jma_orchestrated_pipeline(
    *,
    bucket_name: str,
    catalog_name: str,
    allow_duplicate_source: bool,
    bronze_location: str | None,
    silver_schema_dir: str,
    silver_from_date: date | None,
    silver_to_date: date | None,
    from_raw: bool = False,
) -> list[PipelineStepResult]:
    """Run raw, bronze and silver in order and record the run.

    A failed step does not abort the run: a failed office still leaves the
    others' snapshots to load, and the run log should show how far each layer
    got. Only a bronze failure holds silver back, since rebuilding silver from
    a bronze that is missing snapshots would hide the gap.

    ``from_raw`` fetches nothing and loads what raw already holds. It also
    rebuilds silver when bronze gained no rows: re-running the job is how a
    silver failure is recovered, and by then bronze has nothing left to load.
    """
    run_id = gen_uuid()
    storage_client = ObjectStorageClient()
    results: list[PipelineStepResult] = []

    started_at = get_now_utc()
    if from_raw:
        raw_result = PipelineStepResult(
            name="source_to_raw",
            status=STATUS_SKIPPED,
            detail="Started from raw; collection runs separately",
        )
    else:
        raw_result = _run_raw_step(
            storage_client=storage_client, bucket_name=bucket_name, run_id=run_id
        )
    results.append(stamp_step_timing(raw_result, started_at=started_at))

    started_at = get_now_utc()
    bronze_result, bronze_rows = _run_bronze_step(
        storage_client=storage_client,
        bucket_name=bucket_name,
        catalog_name=catalog_name,
        allow_duplicate_source=allow_duplicate_source,
        run_id=run_id,
    )
    results.append(stamp_step_timing(bronze_result, started_at=started_at))

    started_at = get_now_utc()
    if bronze_result.status == STATUS_FAILED:
        silver_result = PipelineStepResult(
            name="bronze_to_silver",
            status=STATUS_SKIPPED,
            detail="bronze failed, so silver was not rebuilt",
        )
    elif bronze_rows == 0 and silver_from_date is None and not from_raw:
        silver_result = PipelineStepResult(
            name="bronze_to_silver",
            status=STATUS_SKIPPED,
            detail="No new bronze rows and no silver range requested",
        )
    else:
        silver_result = _run_silver_step(
            catalog_name=catalog_name,
            bronze_location=bronze_location,
            silver_schema_dir=silver_schema_dir,
            from_date=silver_from_date,
            to_date=silver_to_date,
            run_id=run_id,
        )
    results.append(stamp_step_timing(silver_result, started_at=started_at))

    record_pipeline_run(
        run_id=run_id,
        pipeline_name=PIPELINE_NAME,
        target_scope=_describe_silver_scope(silver_from_date, silver_to_date),
        results=results,
        catalog_name=catalog_name,
    )
    return results
