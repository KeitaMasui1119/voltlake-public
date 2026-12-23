"""supply_demand_actuals CLI commands for Tohoku/Chugoku/Shikoku.

Table-driven: each layer has one implementation that takes the company, so the
9 commands (3 companies x 3 layers) are generated from one SdaCompany row each
instead of copy-pasted per company.
"""

from __future__ import annotations

import argparse
import logging
from collections.abc import Callable
from datetime import UTC, date, datetime

from cli.args import (
    add_catalog_arg,
    add_date_range_args,
    add_silver_window_args,
    add_target_date_and_to_date_args,
)
from cli.dates import parse_iso_date, parse_optional_date_range, parse_silver_window
from cli.defaults import default_bucket
from cli.registry import CommandSpec
from common.storage_client import ObjectStorageClient
from common.utils import resolve_default_target_date
from orchestration.pipeline_result import has_failed_step
from orchestration.pl_supply_demand_actuals import (
    run_supply_demand_actuals_orchestrated_pipeline,
)
from pipeline.supply_demand_actuals.bronze_to_silver_supply_demand_actuals import (
    run_bronze_to_silver_supply_demand_actuals,
)
from pipeline.supply_demand_actuals.raw_to_bronze_supply_demand_actuals import (
    run_raw_to_bronze_supply_demand_actuals,
)
from pipeline.supply_demand_actuals.source_to_raw_supply_demand_actuals import (
    SupplyDemandActualsScraper,
    run_source_to_raw_supply_demand_actuals,
)
from pipeline.supply_demand_actuals.supply_demand_actuals_common import (
    SDA_COMPANIES,
    SdaCompany,
)

logger = logging.getLogger(__name__)


def _configure_scrape(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--bucket",
        default=default_bucket(),
        help=f"Target bucket name (default: {default_bucket()})",
    )
    parser.add_argument(
        "--target-date",
        help="Target date in YYYY-MM-DD, used only to resolve the year to fetch"
        " (default: previous day in Asia/Tokyo)",
    )


def _make_scrape_handler(
    company: SdaCompany,
) -> Callable[[argparse.Namespace, argparse.ArgumentParser], None]:
    def _handle(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
        target_date = (
            parse_iso_date(parser, args.target_date, "--target-date")
            if args.target_date
            else resolve_default_target_date(datetime.now(UTC))
        )

        storage_client = ObjectStorageClient()
        scraper = SupplyDemandActualsScraper(company.key)
        try:
            result = run_source_to_raw_supply_demand_actuals(
                storage_client=storage_client,
                scraper=scraper,
                bucket_name=args.bucket,
                year=target_date.year,
                company=company.key,
            )
            if result.skipped:
                logger.info(
                    "%s supply_demand_actuals scrape skipped (no change): "
                    "year=%s, sha256=%.8s",
                    company.label,
                    result.year,
                    result.sha256,
                )
            else:
                logger.info(
                    "%s supply_demand_actuals snapshot saved: "
                    "year=%s, sha256=%.8s, prefix=%s",
                    company.label,
                    result.year,
                    result.sha256,
                    result.snapshot_prefix,
                )
        finally:
            scraper.close()

    return _handle


def _configure_bronze(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--bucket",
        default=default_bucket(),
        help=f"Source bucket name (default: {default_bucket()})",
    )
    parser.add_argument(
        "--object-key",
        required=True,
        # NOTE: "tohoku" is a fixed example inherited from the original,
        # shared _add_sda_bronze_arguments() closure -- it never varied by
        # company even for chugoku/shikoku, and is kept as-is here to match.
        help="Source object key in raw layer"
        " (e.g. raw/supply_demand_actuals/tohoku/year=.../"
        "ingested_at=.../<file>.csv)",
    )
    parser.add_argument(
        "--source-file-name",
        help="Source file name stored in source_data (default: object-key in full)",
    )
    parser.add_argument(
        "--target-date",
        required=True,
        help="Target date in YYYY-MM-DD (the day to extract from the year CSV)",
    )
    add_catalog_arg(parser)
    parser.add_argument(
        "--allow-duplicate-target-date",
        action="store_true",
        help="Allow append even if this target_date already has rows in bronze",
    )


def _make_bronze_handler(
    company: SdaCompany,
) -> Callable[[argparse.Namespace, argparse.ArgumentParser], None]:
    def _handle(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
        target_date: date = parse_iso_date(parser, args.target_date, "--target-date")

        storage_client = ObjectStorageClient()
        row_count = run_raw_to_bronze_supply_demand_actuals(
            client=storage_client,
            company=company.key,
            bucket_name=args.bucket,
            object_key=args.object_key,
            target_date=target_date,
            source_file_name=args.source_file_name,
            catalog_name=args.catalog,
            skip_if_exists=not args.allow_duplicate_target_date,
        )
        logger.info(
            "Ingestion completed: company=%s, target_date=%s, rows=%s",
            company.key,
            target_date,
            row_count,
        )

    return _handle


def _configure_silver(parser: argparse.ArgumentParser) -> None:
    add_catalog_arg(parser)
    add_date_range_args(parser)


def _make_silver_handler(
    company: SdaCompany,
) -> Callable[[argparse.Namespace, argparse.ArgumentParser], None]:
    def _handle(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
        from_date, to_date = parse_optional_date_range(parser, args)
        result = run_bronze_to_silver_supply_demand_actuals(
            company=company.key,
            catalog_name=args.catalog,
            from_date=from_date,
            to_date=to_date,
        )
        logger.info(
            "supply_demand_actuals[%s] bronze-to-silver completed: "
            "execution_id=%s, table=%s, written=%s",
            company.key,
            result.execution_id,
            result.write.table_identifier,
            result.write.rows_written,
        )

    return _handle


def _configure_orchestrator(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--company",
        required=True,
        choices=[company.key for company in SDA_COMPANIES],
        help="Which company's supply_demand_actuals to run end to end",
    )
    parser.add_argument(
        "--bucket",
        default=default_bucket(),
        help=f"Source/target bucket name (default: {default_bucket()})",
    )
    add_target_date_and_to_date_args(parser)
    add_catalog_arg(parser)
    parser.add_argument(
        "--allow-duplicate-source",
        action="store_true",
        help="Allow bronze to append even if the target_date already has rows",
    )
    add_silver_window_args(parser)


def _handle_orchestrator(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> None:
    silver_from_date, silver_to_date = parse_silver_window(parser, args)
    results = run_supply_demand_actuals_orchestrated_pipeline(
        company=args.company,
        bucket_name=args.bucket,
        from_date=(
            parse_iso_date(parser, args.target_date, "--target-date")
            if args.target_date
            else None
        ),
        to_date=(
            parse_iso_date(parser, args.to_date, "--to-date") if args.to_date else None
        ),
        catalog_name=args.catalog,
        allow_duplicate_source=args.allow_duplicate_source,
        silver_from_date=silver_from_date,
        silver_to_date=silver_to_date,
        silver_all_dates=args.silver_all_dates,
    )
    for result in results:
        logger.info(
            "Orchestrator step result: step=%s, status=%s, detail=%s",
            result.name,
            result.status,
            result.detail,
        )
    # A failed step that only reaches the log would still exit 0.
    if has_failed_step(results):
        raise SystemExit(1)


def _build_commands() -> list[CommandSpec]:
    commands: list[CommandSpec] = []
    for company in SDA_COMPANIES:
        commands.append(
            CommandSpec(
                name=f"scrape-supply-demand-actuals-{company.key}",
                help=f"Download {company.label}'s supply_demand_actuals year CSV"
                " to raw layer",
                configure=_configure_scrape,
                handler=_make_scrape_handler(company),
            )
        )
        commands.append(
            CommandSpec(
                name=f"ingest-supply-demand-actuals-raw-to-bronze-{company.key}",
                help=f"Ingest one target_date's rows from {company.label}'s raw"
                " actuals CSV",
                configure=_configure_bronze,
                handler=_make_bronze_handler(company),
            )
        )
        commands.append(
            CommandSpec(
                name=f"ingest-supply-demand-actuals-bronze-to-silver-{company.key}",
                help=f"Transform {company.label}'s supply_demand_actuals bronze"
                " table into silver",
                configure=_configure_silver,
                handler=_make_silver_handler(company),
            )
        )
    commands.append(
        CommandSpec(
            name="run-supply-demand-actuals-orchestrator",
            help="Run supply_demand_actuals raw -> bronze -> silver end to end"
            " for one company",
            configure=_configure_orchestrator,
            handler=_handle_orchestrator,
        )
    )
    return commands


COMMANDS = _build_commands()
