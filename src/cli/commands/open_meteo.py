"""Open-Meteo CLI commands, and the daily JEPX price forecast made from it.

None takes a date: the download fetches what is not settled yet, bronze loads
what the ingestion log lists as pending, and the forecast starts from the last
day with a price.
Design: docs/design/jepx-forecast-daily.md.
"""

from __future__ import annotations

import argparse
import logging

from cli.args import add_catalog_arg
from cli.defaults import default_bucket
from cli.orchestrator_results import report_step_results
from cli.registry import CommandSpec
from common.storage_client import ObjectStorageClient
from orchestration.pl_jepx_price_forecast import (
    run_jepx_price_forecast_orchestrated_pipeline,
)
from pipeline.open_meteo.open_meteo_common import OpenMeteoScraper
from pipeline.open_meteo.raw_to_bronze_open_meteo_forecast_leads import (
    run_raw_to_bronze_open_meteo_forecast_leads,
)
from pipeline.open_meteo.source_to_raw_open_meteo_forecast_leads import (
    run_source_to_raw_open_meteo_forecast_leads,
)

logger = logging.getLogger(__name__)


def _add_bucket_arg(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--bucket",
        default=default_bucket(),
        help=f"Bucket name (default: {default_bucket()})",
    )


def _configure_catalog(parser: argparse.ArgumentParser) -> None:
    _add_bucket_arg(parser)
    add_catalog_arg(parser)


def _handle_scrape(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    with OpenMeteoScraper() as scraper:
        result = run_source_to_raw_open_meteo_forecast_leads(
            ObjectStorageClient(), scraper, args.bucket
        )
    logger.info(
        "Open-Meteo forecast history saved: %d answer(s)", len(result.saved_keys)
    )


def _handle_bronze(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    rows = run_raw_to_bronze_open_meteo_forecast_leads(
        ObjectStorageClient(), args.bucket, args.catalog
    )
    logger.info("Open-Meteo forecast history raw-to-bronze completed: rows=%d", rows)


def _handle_forecast(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    report_step_results(
        run_jepx_price_forecast_orchestrated_pipeline(
            bucket_name=args.bucket, catalog_name=args.catalog
        )
    )


COMMANDS: list[CommandSpec] = [
    CommandSpec(
        name="scrape-open-meteo-forecast-leads",
        help="Save Open-Meteo's history of forecasts to raw: the months not"
        " settled yet (the first run takes about 40 minutes)",
        configure=_add_bucket_arg,
        handler=_handle_scrape,
    ),
    CommandSpec(
        name="ingest-open-meteo-forecast-leads-raw-to-bronze",
        help="Load the pending answers into bronze (settled, unseen values only)",
        configure=_configure_catalog,
        handler=_handle_bronze,
    ),
    CommandSpec(
        name="run-jepx-price-forecast-orchestrator",
        help="Load the pending forecast history, then forecast the system price of"
        " the 7 days after the last price and keep it (once per day, before 10:00"
        " JST of that last day)",
        configure=_configure_catalog,
        handler=_handle_forecast,
    ),
]
