"""HJKS CLI commands: scrape, raw-to-bronze and bronze-to-silver, for the outage
list and the unit list.

Each source is one CSV of the whole list, so none of the commands takes a date
or an area. Design: docs/design/hjks-outages.md (issue #205).
"""

from __future__ import annotations

import argparse
import logging

from cli.args import add_catalog_arg
from cli.defaults import default_bucket
from cli.orchestrator_results import report_step_results
from cli.registry import CommandSpec
from common.storage_client import ObjectStorageClient
from orchestration.pl_hjks import HJKS_LISTS, run_hjks_orchestrated_pipeline
from pipeline.hjks.bronze_to_silver_hjks_outages import (
    run_bronze_to_silver_hjks_outages,
)
from pipeline.hjks.bronze_to_silver_hjks_units import run_bronze_to_silver_hjks_units
from pipeline.hjks.raw_to_bronze_hjks_outages import (
    run_raw_to_bronze_hjks_outages,
)
from pipeline.hjks.raw_to_bronze_hjks_units import run_raw_to_bronze_hjks_units
from pipeline.hjks.source_to_raw_hjks_outages import (
    HjksOutagesScraper,
    run_source_to_raw_hjks_outages,
)
from pipeline.hjks.source_to_raw_hjks_units import (
    HjksUnitsScraper,
    run_source_to_raw_hjks_units,
)

logger = logging.getLogger(__name__)


def _add_bucket_arg(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--bucket",
        default=default_bucket(),
        help=f"Bucket name (default: {default_bucket()})",
    )


def _configure_scrape(parser: argparse.ArgumentParser) -> None:
    _add_bucket_arg(parser)


def _handle_scrape(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    scraper = HjksOutagesScraper()
    try:
        result = run_source_to_raw_hjks_outages(
            storage_client=ObjectStorageClient(),
            scraper=scraper,
            bucket_name=args.bucket,
        )
    finally:
        scraper.close()
    logger.info(
        "HJKS outages scrape completed: %s (sha256=%.8s, %d bytes)",
        "unchanged, nothing saved" if result.skipped else "snapshot saved",
        result.sha256,
        result.content_length,
    )


def _configure_bronze(parser: argparse.ArgumentParser) -> None:
    _add_bucket_arg(parser)
    add_catalog_arg(parser)
    parser.add_argument(
        "--object-key",
        help="Load this one raw snapshot"
        " (raw/hjks/outages/ingested_at=.../hjks_outages_....csv.gz)"
        " instead of every pending one in the ingestion log",
    )


def _handle_bronze(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    row_count = run_raw_to_bronze_hjks_outages(
        client=ObjectStorageClient(),
        bucket_name=args.bucket,
        catalog_name=args.catalog,
        object_key=args.object_key,
    )
    logger.info("HJKS outages raw-to-bronze completed: rows=%d", row_count)


def _configure_silver(parser: argparse.ArgumentParser) -> None:
    # The bucket is for the newest raw CSV, which says what is still listed.
    _add_bucket_arg(parser)
    add_catalog_arg(parser)


def _configure_silver_units(parser: argparse.ArgumentParser) -> None:
    add_catalog_arg(parser)


def _handle_silver(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    result = run_bronze_to_silver_hjks_outages(
        ObjectStorageClient(), args.bucket, catalog_name=args.catalog
    )
    logger.info(
        "HJKS outages bronze-to-silver completed: execution_id=%s, rows=%d",
        result.execution_id,
        result.write.rows_written,
    )


def _handle_scrape_units(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> None:
    scraper = HjksUnitsScraper()
    try:
        result = run_source_to_raw_hjks_units(
            storage_client=ObjectStorageClient(),
            scraper=scraper,
            bucket_name=args.bucket,
        )
    finally:
        scraper.close()
    logger.info(
        "HJKS units scrape completed: %s (sha256=%.8s, %d bytes)",
        "unchanged, nothing saved" if result.skipped else "snapshot saved",
        result.sha256,
        result.content_length,
    )


def _configure_bronze_units(parser: argparse.ArgumentParser) -> None:
    _add_bucket_arg(parser)
    add_catalog_arg(parser)
    parser.add_argument(
        "--object-key",
        help="Load this one raw snapshot"
        " (raw/hjks/units/ingested_at=.../hjks_units_....csv.gz)"
        " instead of every pending one in the ingestion log",
    )


def _handle_bronze_units(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> None:
    row_count = run_raw_to_bronze_hjks_units(
        client=ObjectStorageClient(),
        bucket_name=args.bucket,
        catalog_name=args.catalog,
        object_key=args.object_key,
    )
    logger.info("HJKS units raw-to-bronze completed: rows=%d", row_count)


def _handle_silver_units(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> None:
    result = run_bronze_to_silver_hjks_units(catalog_name=args.catalog)
    logger.info(
        "HJKS units bronze-to-silver completed: execution_id=%s, rows=%d",
        result.execution_id,
        result.write.rows_written,
    )


def _configure_orchestrator(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--list",
        dest="hjks_list",
        required=True,
        choices=HJKS_LISTS,
        help="Which list to run raw -> bronze -> silver for",
    )
    _add_bucket_arg(parser)
    add_catalog_arg(parser)


def _handle_orchestrator(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> None:
    report_step_results(
        run_hjks_orchestrated_pipeline(
            hjks_list=args.hjks_list,
            bucket_name=args.bucket,
            catalog_name=args.catalog,
        )
    )


COMMANDS: list[CommandSpec] = [
    CommandSpec(
        name="scrape-hjks-outages",
        help="Download the HJKS outage CSV (whole history) to raw when it changed",
        configure=_configure_scrape,
        handler=_handle_scrape,
    ),
    CommandSpec(
        name="ingest-hjks-outages-raw-to-bronze",
        help="Load pending HJKS outage snapshots into bronze (unseen rows only)",
        configure=_configure_bronze,
        handler=_handle_bronze,
    ),
    CommandSpec(
        name="ingest-hjks-outages-bronze-to-silver",
        help="Rebuild silver HJKS outages from bronze, keeping every version",
        configure=_configure_silver,
        handler=_handle_silver,
    ),
    CommandSpec(
        name="scrape-hjks-units",
        help="Download the HJKS unit CSV to raw when it changed",
        configure=_configure_scrape,
        handler=_handle_scrape_units,
    ),
    CommandSpec(
        name="ingest-hjks-units-raw-to-bronze",
        help="Load pending HJKS unit snapshots into bronze (unseen rows only)",
        configure=_configure_bronze_units,
        handler=_handle_bronze_units,
    ),
    CommandSpec(
        name="ingest-hjks-units-bronze-to-silver",
        help="Rebuild silver HJKS units from bronze, keeping every version",
        configure=_configure_silver_units,
        handler=_handle_silver_units,
    ),
    CommandSpec(
        name="run-hjks-orchestrator",
        help="Run one HJKS list (outages or units) raw -> bronze -> silver and"
        " record it in metadata.pipeline_run_log",
        configure=_configure_orchestrator,
        handler=_handle_orchestrator,
    ),
]
