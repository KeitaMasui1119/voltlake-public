"""Area supply-demand (eria_jukyu) CLI commands.

Scrape, raw-to-bronze and bronze-to-silver. One implementation per layer serves
every company; ``--area`` picks the company from
``pipeline.area_supply_demand.area_supply_demand_common.AREAS``. Adding a company is
a row there, not a new command. Design: docs/design/area-supply-demand.md.
"""

from __future__ import annotations

import argparse
import logging

from cli.args import add_catalog_arg, add_date_range_args
from cli.dates import parse_optional_date_range
from cli.defaults import default_bucket
from cli.orchestrator_results import report_step_results
from cli.registry import CommandSpec
from common.storage_client import ObjectStorageClient
from common.utils import get_now_utc
from orchestration.pl_area_supply_demand import (
    run_area_supply_demand_orchestrated_pipeline,
)
from pipeline.area_supply_demand.area_supply_demand_common import AREAS, validate_month
from pipeline.area_supply_demand.bronze_to_silver_area_supply_demand import (
    run_bronze_to_silver_area_supply_demand,
)
from pipeline.area_supply_demand.raw_to_bronze_area_supply_demand import (
    run_raw_to_bronze_area_supply_demand,
)
from pipeline.area_supply_demand.source_to_raw_area_supply_demand import (
    AreaSupplyDemandScraper,
    resolve_months,
    run_source_to_raw_area_supply_demand,
)

logger = logging.getLogger(__name__)


def _add_area_arg(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--area",
        required=True,
        choices=sorted(AREAS),
        help="Which company's area to process",
    )


def _add_bucket_arg(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--bucket",
        default=default_bucket(),
        help=f"Bucket name (default: {default_bucket()})",
    )


def _configure_scrape(parser: argparse.ArgumentParser) -> None:
    _add_area_arg(parser)
    _add_bucket_arg(parser)
    parser.add_argument(
        "--from-month",
        help="First month to fetch, YYYYMM (default: last month; for Tohoku,"
        " which publishes late, three months back)",
    )
    parser.add_argument(
        "--to-month",
        help="Last month to fetch, YYYYMM (default: this month)",
    )


def _resolve_months_arg(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> list[str]:
    """Validate --from-month / --to-month and resolve the months to fetch."""
    for flag, value in (
        ("--from-month", args.from_month),
        ("--to-month", args.to_month),
    ):
        if value is not None:
            try:
                validate_month(value)
            except ValueError as exc:
                parser.error(f"Invalid {flag} value: {value} ({exc})")

    config = AREAS[args.area]
    months = resolve_months(
        config,
        from_month=args.from_month,
        to_month=args.to_month,
        today=get_now_utc(),
    )
    if not months:
        parser.error(
            f"No month to fetch: {args.area} publishes from {config.start_month}"
        )
    return list(months)


def _handle_scrape(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    months = _resolve_months_arg(args, parser)

    scraper = AreaSupplyDemandScraper()
    try:
        results = run_source_to_raw_area_supply_demand(
            storage_client=ObjectStorageClient(),
            scraper=scraper,
            bucket_name=args.bucket,
            area=args.area,
            months=months,
        )
    finally:
        scraper.close()

    failed = [result for result in results if result.status == "failed"]
    not_published = [r.ym for r in results if r.status == "not_published"]
    logger.info(
        "Area supply-demand (%s): %d saved, %d skipped, %d not published yet, "
        "%d failed",
        args.area,
        sum(result.status == "saved" for result in results),
        sum(result.status == "skipped" for result in results),
        len(not_published),
        len(failed),
    )
    if not_published:
        # Not a failure: the newest months of a run may not be out yet.
        logger.info(
            "Area supply-demand (%s) not published yet: %s",
            args.area,
            ", ".join(not_published),
        )
    if failed:
        logger.error(
            "Area supply-demand failed for month(s): %s",
            ", ".join(f"{result.ym} ({result.error})" for result in failed),
        )
        raise SystemExit(1)


def _configure_bronze(parser: argparse.ArgumentParser) -> None:
    _add_area_arg(parser)
    _add_bucket_arg(parser)
    add_catalog_arg(parser)
    parser.add_argument(
        "--object-key",
        help="Load this one raw snapshot"
        " (raw/area_supply_demand/<area>/month=.../ingested_at=.../eria_jukyu_....csv)"
        " instead of every pending one in the ingestion log",
    )


def _handle_bronze(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    row_count = run_raw_to_bronze_area_supply_demand(
        client=ObjectStorageClient(),
        bucket_name=args.bucket,
        area=args.area,
        catalog_name=args.catalog,
        object_key=args.object_key,
    )
    logger.info(
        "Area supply-demand (%s) raw-to-bronze completed: rows=%d",
        args.area,
        row_count,
    )


def _configure_silver(parser: argparse.ArgumentParser) -> None:
    _add_area_arg(parser)
    add_catalog_arg(parser)
    add_date_range_args(parser)


def _handle_silver(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    from_date, to_date = parse_optional_date_range(parser, args)
    result = run_bronze_to_silver_area_supply_demand(
        area=args.area,
        catalog_name=args.catalog,
        from_date=from_date,
        to_date=to_date,
    )
    logger.info(
        "Area supply-demand (%s) bronze-to-silver completed: execution_id=%s, rows=%d",
        args.area,
        result.execution_id,
        result.write.rows_written,
    )


def _configure_orchestrator(parser: argparse.ArgumentParser) -> None:
    _configure_scrape(parser)
    add_catalog_arg(parser)


def _handle_orchestrator(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> None:
    report_step_results(
        run_area_supply_demand_orchestrated_pipeline(
            area=args.area,
            months=_resolve_months_arg(args, parser),
            bucket_name=args.bucket,
            catalog_name=args.catalog,
        )
    )


COMMANDS: list[CommandSpec] = [
    CommandSpec(
        name="scrape-area-supply-demand",
        help="Scrape one area's monthly eria_jukyu CSVs (this and last month) to raw",
        configure=_configure_scrape,
        handler=_handle_scrape,
    ),
    CommandSpec(
        name="ingest-area-supply-demand-raw-to-bronze",
        help="Load an area's pending eria_jukyu snapshots into bronze (changes only)",
        configure=_configure_bronze,
        handler=_handle_bronze,
    ),
    CommandSpec(
        name="ingest-area-supply-demand-bronze-to-silver",
        help="Transform an area's eria_jukyu bronze table into silver",
        configure=_configure_silver,
        handler=_handle_silver,
    ),
    CommandSpec(
        name="run-area-supply-demand-orchestrator",
        help="Run one area's eria_jukyu raw -> bronze -> silver (last and this"
        " month) and record it in metadata.pipeline_run_log",
        configure=_configure_orchestrator,
        handler=_handle_orchestrator,
    ),
]
