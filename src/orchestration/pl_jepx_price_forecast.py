"""The daily JEPX price forecast: weather history, weather ahead, price forecast.

1. Load the history of weather forecasts that is pending in raw into bronze.
2. Fetch the ordinary weather forecast for the days after the last price.
3. Fit the model on everything through that day, and keep its forecast.

The download of the history is a command of its own, run before this outside the
catalog's concurrency group (jepx-forecast.yml). Steps 2 and 3 are left out when
the forecast from that day is in the table already, and fail after its 10:00 JST.
Design: docs/design/jepx-forecast-daily.md.
"""

from __future__ import annotations

from datetime import date

from common.iceberg.catalog import get_catalog
from common.storage_client import ObjectStorageClient
from orchestration.pipeline_result import (
    STATUS_SKIPPED,
    STATUS_SUCCESS,
    PipelineStepResult,
)
from orchestration.recorded_run import RecordedRun
from pipeline.jepx.jepx_price_forecast import (
    LEADS_TABLE,
    MODEL_VERSION,
    PRICE_TABLE,
    ROWS_PER_ORIGIN,
    TABLE_IDENTIFIER,
    check_in_time,
    is_kept,
    keep_forecast,
    read_leads,
    read_system_prices,
)
from pipeline.open_meteo.open_meteo_common import OpenMeteoScraper
from pipeline.open_meteo.raw_to_bronze_open_meteo_forecast_leads import (
    run_raw_to_bronze_open_meteo_forecast_leads,
)
from pipeline.open_meteo.source_to_raw_open_meteo_forecast import (
    run_source_to_raw_open_meteo_forecast,
)

PIPELINE_NAME = "jepx_price_forecast"
HISTORY_STEP = "weather_history_to_bronze"
WEATHER_STEP = "weather_ahead_to_raw"
FORECAST_STEP = "price_forecast_to_gold"


def _load_history(
    run: RecordedRun, client: ObjectStorageClient, bucket_name: str
) -> None:
    run.start(HISTORY_STEP)
    rows = run_raw_to_bronze_open_meteo_forecast_leads(
        client, bucket_name, run.catalog_name, execution_id=run.run_id
    )
    run.finish(
        PipelineStepResult(
            name=HISTORY_STEP,
            status=STATUS_SUCCESS if rows else STATUS_SKIPPED,
            detail=f"rows={rows}",
            actual_row_count=rows,
        )
    )


def _forecast(run: RecordedRun, client: ObjectStorageClient, bucket_name: str) -> None:
    run.start(WEATHER_STEP)
    catalog = get_catalog(run.catalog_name)
    system = read_system_prices(catalog)
    origin: date = system.item(-1, "delivery_date")
    what = f"origin_date={origin}, model_version={MODEL_VERSION}"
    if is_kept(catalog, origin):
        run.finish(
            PipelineStepResult(
                name=FORECAST_STEP,
                status=STATUS_SKIPPED,
                detail=f"{TABLE_IDENTIFIER} has it already: {what}",
                actual_row_count=0,
            )
        )
        return
    check_in_time(origin)
    with OpenMeteoScraper() as scraper:
        issued = run_source_to_raw_open_meteo_forecast(
            client, scraper, bucket_name, origin, execution_id=run.run_id
        )
    run.finish(
        PipelineStepResult(
            name=WEATHER_STEP,
            status=STATUS_SUCCESS,
            detail=f"{len(issued.raw_keys)} answer(s) for the days after {origin}",
        )
    )

    run.start(FORECAST_STEP)
    # Imported here: scikit-learn takes a second, and every command of the CLI
    # imports this module.
    from analysis.jepx.forecast_daily import forecast_from

    written = keep_forecast(
        catalog,
        forecast_from(system, read_leads(catalog), issued.rows),
        weather_fetched_at=issued.fetched_at,
        source_data="+".join((PRICE_TABLE, LEADS_TABLE, *issued.raw_keys)),
        execution_id=run.run_id,
    )
    run.finish(
        PipelineStepResult(
            name=FORECAST_STEP,
            status=STATUS_SUCCESS if written else STATUS_SKIPPED,
            detail=f"{TABLE_IDENTIFIER}={written}: {what}",
            expected_row_count=ROWS_PER_ORIGIN,
            actual_row_count=written,
        )
    )


def run_jepx_price_forecast_orchestrated_pipeline(
    *, bucket_name: str, catalog_name: str
) -> list[PipelineStepResult]:
    """Run the three steps for the last day with prices, recording the run.

    A step that raises is recorded as failed and the exception raised again.
    """
    run = RecordedRun(
        pipeline_name=PIPELINE_NAME,
        catalog_name=catalog_name,
        target_scope="the 7 days after the last price",
    )
    try:
        client = ObjectStorageClient()
        _load_history(run, client, bucket_name)
        _forecast(run, client, bucket_name)
    except Exception as error:
        run.fail(error)
        run.record()
        raise
    run.record()
    return run.results
