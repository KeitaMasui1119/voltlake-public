"""Open-Meteo CLI commands: the history of forecasts, source to raw to bronze.

Neither takes a date: the download fetches what is not settled yet, and bronze
loads what the ingestion log lists as pending.
Design: docs/design/jepx-forecast-daily.md.
"""

from __future__ import annotations

import argparse
import logging

from cli.args import add_catalog_arg
from cli.defaults import default_bucket
from cli.registry import CommandSpec
from common.storage_client import ObjectStorageClient
from pipeline.open_meteo.raw_to_bronze_open_meteo_forecast_leads import (
    run_raw_to_bronze_open_meteo_forecast_leads,
)
from pipeline.open_meteo.source_to_raw_open_meteo_forecast_leads import (
    OpenMeteoLeadsScraper,
    run_source_to_raw_open_meteo_forecast_leads,
)

logger = logging.getLogger(__name__)


def _add_bucket_arg(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--bucket",
        default=default_bucket(),
        help=f"Bucket name (default: {default_bucket()})",
    )


def _configure_bronze(parser: argparse.ArgumentParser) -> None:
    _add_bucket_arg(parser)
    add_catalog_arg(parser)


def _handle_scrape(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    with OpenMeteoLeadsScraper() as scraper:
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
        configure=_configure_bronze,
        handler=_handle_bronze,
    ),
]
