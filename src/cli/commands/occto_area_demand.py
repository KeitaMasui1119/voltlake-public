"""OCCTO area demand actuals (系統情報サービス 需要実績・日別) CLI commands.

Scrape, raw-to-bronze and bronze-to-silver for all ten areas at once: one
download holds every area, Kyushu included, whose own site forbids
programmatic access. Design: docs/design/occto-area-demand-actuals.md.
"""

from __future__ import annotations

import argparse
import logging
from datetime import date

from cli.args import add_catalog_arg, add_date_range_args
from cli.dates import parse_iso_date, parse_optional_date_range
from cli.defaults import default_bucket
from cli.orchestrator_results import report_step_results
from cli.registry import CommandSpec
from common.storage_client import ObjectStorageClient
from common.utils import get_now_utc
from orchestration.pl_occto_area_demand_actuals import (
    run_occto_area_demand_orchestrated_pipeline,
)
from pipeline.occto.bronze_to_silver_occto_area_demand_actuals import (
    run_bronze_to_silver_occto_area_demand_actuals,
)
from pipeline.occto.raw_to_bronze_occto_area_demand_actuals import (
    run_raw_to_bronze_occto_area_demand_actuals,
)
from pipeline.occto.source_to_raw_occto_area_demand_actuals import (
    MAX_DAYS_PER_REQUEST,
    OcctoAreaDemandScraper,
    resolve_default_date_range,
    run_source_to_raw_occto_area_demand_actuals,
    validate_date_range,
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
    parser.add_argument(
        "--from-date",
        help="First target date, YYYY-MM-DD (default: 6 days before --to-date)",
    )
    parser.add_argument(
        "--to-date",
        help="Last target date, YYYY-MM-DD (default: yesterday in Asia/Tokyo)",
    )


def _resolve_date_range_arg(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> tuple[date, date]:
    """--from-date / --to-date, defaulting to the last seven days (D-7..D-1)."""
    default_from, default_to = resolve_default_date_range(get_now_utc())
    to_date = (
        parse_iso_date(parser, args.to_date, "--to-date")
        if args.to_date
        else default_to
    )
    if args.from_date:
        from_date = parse_iso_date(parser, args.from_date, "--from-date")
    else:
        from_date = to_date - (default_to - default_from)
    try:
        validate_date_range(from_date, to_date)
    except ValueError as exc:
        parser.error(f"{exc} (at most {MAX_DAYS_PER_REQUEST} days per run)")
    return from_date, to_date


def _handle_scrape(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    from_date, to_date = _resolve_date_range_arg(args, parser)

    scraper = OcctoAreaDemandScraper()
    try:
        result = run_source_to_raw_occto_area_demand_actuals(
            ObjectStorageClient(),
            scraper,
            args.bucket,
            from_date=from_date,
            to_date=to_date,
        )
    finally:
        scraper.close()
    logger.info(
        "OCCTO area demand actuals scraped: %s..%s -> %s (%d bytes)",
        from_date,
        to_date,
        result.object_key,
        result.content_length,
    )


def _configure_bronze(parser: argparse.ArgumentParser) -> None:
    _add_bucket_arg(parser)
    add_catalog_arg(parser)
    parser.add_argument(
        "--object-key",
        help="Load this one raw snapshot (raw/occto/area_demand_actuals/"
        "target_range=.../ingested_at=.../demand_actuals_daily_....csv)"
        " instead of every pending one in the ingestion log",
    )


def _handle_bronze(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    rows = run_raw_to_bronze_occto_area_demand_actuals(
        client=ObjectStorageClient(),
        bucket_name=args.bucket,
        catalog_name=args.catalog,
        object_key=args.object_key,
    )
    logger.info("OCCTO area demand actuals raw-to-bronze completed: rows=%d", rows)


def _configure_silver(parser: argparse.ArgumentParser) -> None:
    add_catalog_arg(parser)
    add_date_range_args(parser)


def _handle_silver(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    from_date, to_date = parse_optional_date_range(parser, args)
    result = run_bronze_to_silver_occto_area_demand_actuals(
        catalog_name=args.catalog, from_date=from_date, to_date=to_date
    )
    logger.info(
        "OCCTO area demand actuals bronze-to-silver completed: "
        "execution_id=%s, rows=%d",
        result.execution_id,
        result.write.rows_written,
    )


def _configure_orchestrator(parser: argparse.ArgumentParser) -> None:
    _configure_scrape(parser)
    add_catalog_arg(parser)


def _handle_orchestrator(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> None:
    from_date, to_date = _resolve_date_range_arg(args, parser)
    report_step_results(
        run_occto_area_demand_orchestrated_pipeline(
            from_date=from_date,
            to_date=to_date,
            bucket_name=args.bucket,
            catalog_name=args.catalog,
        )
    )


COMMANDS: list[CommandSpec] = [
    CommandSpec(
        name="scrape-occto-area-demand-actuals",
        help="Download OCCTO's daily demand actuals of all ten areas"
        " (default: the last seven days) to raw",
        configure=_configure_scrape,
        handler=_handle_scrape,
    ),
    CommandSpec(
        name="ingest-occto-area-demand-actuals-raw-to-bronze",
        help="Load pending OCCTO area demand snapshots into bronze (changes only)",
        configure=_configure_bronze,
        handler=_handle_bronze,
    ),
    CommandSpec(
        name="ingest-occto-area-demand-actuals-bronze-to-silver",
        help="Transform OCCTO area demand actuals bronze into silver (long, per area)",
        configure=_configure_silver,
        handler=_handle_silver,
    ),
    CommandSpec(
        name="run-occto-area-demand-actuals-orchestrator",
        help="Run OCCTO area demand actuals raw -> bronze -> silver (default: the"
        " last seven days) and record it in metadata.pipeline_run_log",
        configure=_configure_orchestrator,
        handler=_handle_orchestrator,
    ),
]
