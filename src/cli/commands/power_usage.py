"""power_usage (でんき予報 daily snapshot) CLI commands, per company.

Table-driven, like cli/commands/supply_demand.py: every company in
``pipeline.power_usage.power_usage_common.AREAS`` gets the same three commands
(``scrape-power-usage-<area>``, ``ingest-power-usage-<area>-raw-to-bronze``,
``ingest-power-usage-<area>-bronze-to-silver``), generated from one row each.
Hokuriku's commands keep the names and arguments they had before the table.
"""

from __future__ import annotations

import argparse
import logging
from collections.abc import Callable
from datetime import UTC, datetime

from cli.args import (
    add_catalog_arg,
    add_date_range_args,
    add_silver_window_args,
    add_target_date_and_to_date_args,
)
from cli.dates import parse_iso_date, parse_optional_date_range, parse_silver_window
from cli.defaults import default_bucket
from cli.registry import CommandSpec
from cli.scraping import run_daily_scrape_loop
from common.storage_client import ObjectStorageClient
from common.utils import resolve_default_target_date
from orchestration.pipeline_result import has_failed_step
from orchestration.pl_power_usage import run_power_usage_orchestrated_pipeline
from pipeline.power_usage.bronze_to_silver_power_usage import (
    run_bronze_to_silver_power_usage,
)
from pipeline.power_usage.power_usage_common import AREAS, PowerUsageArea
from pipeline.power_usage.raw_to_bronze_power_usage import (
    run_raw_to_bronze_power_usage,
)
from pipeline.power_usage.source_to_raw_power_usage import (
    PowerUsageScraper,
    run_source_to_raw_power_usage,
)

logger = logging.getLogger(__name__)

Handler = Callable[[argparse.Namespace, argparse.ArgumentParser], None]
Configurer = Callable[[argparse.ArgumentParser], None]


def _configure_scrape(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--bucket",
        default=default_bucket(),
        help=f"Target bucket name (default: {default_bucket()})",
    )
    add_target_date_and_to_date_args(parser)


def _scrape_handler(config: PowerUsageArea) -> Handler:
    def handle(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
        from_date = (
            parse_iso_date(parser, args.target_date, "--target-date")
            if args.target_date
            else resolve_default_target_date(datetime.now(UTC))
        )
        to_date = (
            parse_iso_date(parser, args.to_date, "--to-date") if args.to_date else None
        )

        storage_client = ObjectStorageClient()
        scraper = PowerUsageScraper(config)
        run_daily_scrape_loop(
            from_date=from_date,
            to_date=to_date,
            scrape_one_day=lambda current: run_source_to_raw_power_usage(
                storage_client=storage_client,
                scraper=scraper,
                bucket_name=args.bucket,
                target_date=current,
            ),
            date_of=lambda result: result.target_date,
            close=scraper.close,
            label=config.label,
        )

    return handle


def _bronze_configurer(config: PowerUsageArea) -> Configurer:
    def configure(parser: argparse.ArgumentParser) -> None:
        parser.add_argument(
            "--bucket",
            default=default_bucket(),
            help=f"Source bucket name (default: {default_bucket()})",
        )
        parser.add_argument(
            "--object-key",
            help="Source object key in raw layer (e.g."
            f" {config.object_prefix}/target_date=.../ingested_at=.../<file>.csv)."
            " Required unless --use-ingestion-log is set",
        )
        parser.add_argument(
            "--source-file-name",
            help="Source file name stored in source_data (default: object-key in full)",
        )
        parser.add_argument(
            "--target-date",
            required=True,
            help="Target date in YYYY-MM-DD (the day this snapshot's data covers)",
        )
        add_catalog_arg(parser)
        parser.add_argument(
            "--allow-duplicate-source",
            action="store_true",
            help="Allow append even if source_data already exists",
        )
        parser.add_argument(
            "--use-ingestion-log",
            action="store_true",
            help="Resolve latest raw snapshot from metadata ingestion log",
        )
        parser.add_argument(
            "--require-unprocessed",
            action="store_true",
            help="When using ingestion log, select only unprocessed latest snapshot",
        )

    return configure


def _bronze_handler(config: PowerUsageArea) -> Handler:
    def handle(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
        target_date = parse_iso_date(parser, args.target_date, "--target-date")

        row_counts = run_raw_to_bronze_power_usage(
            client=ObjectStorageClient(),
            bucket_name=args.bucket,
            object_key=args.object_key,
            source_file_name=args.source_file_name,
            catalog_name=args.catalog,
            skip_if_exists=not args.allow_duplicate_source,
            target_date=target_date,
            use_ingestion_log=args.use_ingestion_log,
            require_unprocessed=args.require_unprocessed,
            update_ingestion_log_status=args.use_ingestion_log,
            area=config.area,
        )
        logger.info("Ingestion completed: rows=%s", row_counts)

    return handle


def _silver_configurer(config: PowerUsageArea) -> Configurer:
    def configure(parser: argparse.ArgumentParser) -> None:
        add_catalog_arg(parser)
        parser.add_argument(
            "--schema-dir",
            default=config.schema_dir("silver"),
            help="Directory containing the silver schema CSV files",
        )
        add_date_range_args(parser)

    return configure


def _silver_handler(config: PowerUsageArea) -> Handler:
    def handle(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
        from_date, to_date = parse_optional_date_range(parser, args)
        result = run_bronze_to_silver_power_usage(
            area=config.area,
            catalog_name=args.catalog,
            schema_dir=args.schema_dir,
            from_date=from_date,
            to_date=to_date,
        )
        logger.info(
            "%s bronze-to-silver completed: execution_id=%s",
            config.label,
            result.execution_id,
        )
        for write in result.writes.values():
            logger.info(
                " - table=%s, written=%s",
                write.table_identifier,
                write.rows_written,
            )

    return handle


def _commands_for(config: PowerUsageArea) -> list[CommandSpec]:
    name = config.area.capitalize()
    return [
        CommandSpec(
            name=f"scrape-power-usage-{config.area}",
            help=f"Scrape {name} power_usage snapshot CSV and upload to the raw layer",
            configure=_configure_scrape,
            handler=_scrape_handler(config),
        ),
        CommandSpec(
            name=f"ingest-power-usage-{config.area}-raw-to-bronze",
            help=(
                f"Ingest {name} power_usage raw snapshot CSV into its 3 bronze"
                " Iceberg tables (daily_summary, hourly, interval5)"
            ),
            configure=_bronze_configurer(config),
            handler=_bronze_handler(config),
        ),
        CommandSpec(
            name=f"ingest-power-usage-{config.area}-bronze-to-silver",
            help=f"Transform {name} power_usage bronze tables into silver",
            configure=_silver_configurer(config),
            handler=_silver_handler(config),
        ),
    ]


def _configure_orchestrator(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--area",
        required=True,
        choices=sorted(AREAS),
        help="Which company's power_usage to run end to end",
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
        help="Allow append even if source_data already exists",
    )
    add_silver_window_args(parser)


def _handle_orchestrator(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> None:
    silver_from_date, silver_to_date = parse_silver_window(parser, args)
    results = run_power_usage_orchestrated_pipeline(
        area=args.area,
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


COMMANDS: list[CommandSpec] = [
    spec for config in AREAS.values() for spec in _commands_for(config)
]
COMMANDS.append(
    CommandSpec(
        name="run-power-usage-orchestrator",
        help="Run power_usage raw -> bronze -> silver end to end for one area",
        configure=_configure_orchestrator,
        handler=_handle_orchestrator,
    )
)
