"""JMA forecast CLI commands: scrape, raw-to-bronze, bronze-to-silver, orchestrator."""

from __future__ import annotations

import argparse
import logging

from cli.args import add_catalog_arg, add_date_range_args
from cli.dates import parse_optional_date_range
from cli.defaults import default_bucket
from cli.registry import CommandSpec
from common.iceberg.catalog import is_sql_catalog
from common.storage_client import ObjectStorageClient
from orchestration.pipeline_result import (
    STATUS_FAILED,
    STATUS_SUCCESS,
    PipelineStepResult,
    has_failed_step,
)
from orchestration.pl_jma_weather_forecast import run_jma_orchestrated_pipeline
from orchestration.recorded_run import RecordedRun
from pipeline.jma.bronze_to_silver_jma_forecast import (
    DEFAULT_SCHEMA_DIR,
    run_bronze_to_silver_jma_forecast,
)
from pipeline.jma.jma_raw_reconcile import reconcile_jma_raw_log
from pipeline.jma.raw_to_bronze_jma_forecast import (
    run_raw_to_bronze_jma_forecast,
)
from pipeline.jma.source_to_raw_jma_forecast import (
    JMAForecastScraper,
    run_source_to_raw_jma_forecast,
)
from pipeline.jma.source_to_raw_jma_xml import (
    DATASET_NAME as JMA_XML_DATASET,
)
from pipeline.jma.source_to_raw_jma_xml import (
    FEED_URLS,
    JMAXmlScraper,
    run_source_to_raw_jma_xml,
)

logger = logging.getLogger(__name__)


def _configure_scrape(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--bucket",
        default=default_bucket(),
        help=f"Target bucket name (default: {default_bucket()})",
    )


def _handle_scrape(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    storage_client = ObjectStorageClient()
    scraper = JMAForecastScraper()
    try:
        results = run_source_to_raw_jma_forecast(
            storage_client=storage_client,
            scraper=scraper,
            bucket_name=args.bucket,
        )
    finally:
        scraper.close()

    failed = [result for result in results if result.status == "failed"]
    logger.info(
        "JMA forecast: %d saved, %d skipped, %d failed",
        sum(result.status == "saved" for result in results),
        sum(result.status == "skipped" for result in results),
        len(failed),
    )
    if failed:
        # A forecast that was not fetched cannot be fetched later, and this
        # command runs unattended, so the exit code is the only alarm.
        logger.error(
            "JMA forecast failed for office(s): %s",
            ", ".join(f"{result.office_code} ({result.error})" for result in failed),
        )
        raise SystemExit(1)


def _configure_scrape_xml(parser: argparse.ArgumentParser) -> None:
    _configure_scrape(parser)
    parser.add_argument(
        "--feed",
        choices=sorted(FEED_URLS),
        default="long",
        help="Which feed to read: 'long' (about 7 days, hourly) or"
        " 'high-frequency' (about 10 hours, every minute) (default: long)",
    )
    parser.add_argument(
        "--run-log-catalog",
        help="Also record the run in metadata.pipeline_run_log of this catalog."
        " REST (Basin) catalogs only: this command never restores or backs up a"
        " SQLite catalog. Default: no run log, as before the Basin switch",
    )


def _xml_step_result(feed: str, results: list) -> PipelineStepResult:
    failed = [result for result in results if result.status == "failed"]
    detail = (
        f"feed={feed}, saved={sum(r.status == 'saved' for r in results)}, "
        f"skipped={sum(r.status == 'skipped' for r in results)}, "
        f"failed={len(failed)}"
    )
    if failed:
        detail += "; " + ", ".join(f"{r.file_name} ({r.error})" for r in failed)
    return PipelineStepResult(
        name="source_to_raw",
        status=STATUS_FAILED if failed else STATUS_SUCCESS,
        detail=detail,
    )


def _handle_scrape_xml(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> None:
    # The run log lives in the catalog, which this raw-only command otherwise
    # never touches. A SQLite catalog would need a restore before and a backup
    # after, so only a REST catalog (Basin) is accepted
    # (docs/design/basin-catalog-migration.md, P5).
    run: RecordedRun | None = None
    if args.run_log_catalog:
        if is_sql_catalog(args.run_log_catalog):
            parser.error(
                f"--run-log-catalog {args.run_log_catalog} is a SQLite catalog;"
                " only a REST catalog can take the run log of this raw-only command"
            )
        run = RecordedRun(
            pipeline_name=JMA_XML_DATASET,
            catalog_name=args.run_log_catalog,
            target_scope=f"feed={args.feed}",
        )
        run.start("source_to_raw")

    storage_client = ObjectStorageClient()
    scraper = JMAXmlScraper()
    try:
        results = run_source_to_raw_jma_xml(
            storage_client=storage_client,
            scraper=scraper,
            bucket_name=args.bucket,
            feed=args.feed,
            # The run's id on every raw log row, so a run in the run log joins
            # to the reports it saved. Without a run log, the pipeline mints one.
            execution_id=run.run_id if run else None,
        )
    except Exception as error:
        if run is not None:
            run.fail(error)
            run.record()
        raise
    finally:
        scraper.close()

    if run is not None:
        run.finish(_xml_step_result(args.feed, results))
        run.record()

    failed = [result for result in results if result.status == "failed"]
    logger.info(
        "JMA XML (%s feed): %d saved, %d skipped, %d failed",
        args.feed,
        sum(result.status == "saved" for result in results),
        sum(result.status == "skipped" for result in results),
        len(failed),
    )
    if failed:
        # The next run retries a failed report while the feed still lists it,
        # but only a nonzero exit tells anyone it failed.
        logger.error(
            "JMA XML failed for report(s): %s",
            ", ".join(f"{result.file_name} ({result.error})" for result in failed),
        )
        raise SystemExit(1)


def _handle_reconcile(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> None:
    added = reconcile_jma_raw_log(ObjectStorageClient(), args.bucket)
    logger.info("JMA raw log reconcile: %d snapshot(s) added", added)


def _configure_bronze(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--bucket",
        default=default_bucket(),
        help=f"Source bucket name (default: {default_bucket()})",
    )
    add_catalog_arg(parser)
    parser.add_argument(
        "--object-key",
        help="Load this one raw snapshot"
        " (raw/jma/forecast/office=.../ingested_at=.../forecast.json)"
        " instead of every pending one in the ingestion log",
    )
    parser.add_argument(
        "--allow-duplicate-source",
        action="store_true",
        help="Append even if the snapshot's source_data is already in bronze",
    )


def _handle_bronze(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    row_count = run_raw_to_bronze_jma_forecast(
        client=ObjectStorageClient(),
        bucket_name=args.bucket,
        catalog_name=args.catalog,
        object_key=args.object_key,
        skip_if_exists=not args.allow_duplicate_source,
    )
    logger.info("JMA forecast raw-to-bronze completed: rows=%d", row_count)


def _configure_silver(parser: argparse.ArgumentParser) -> None:
    add_catalog_arg(parser)
    parser.add_argument(
        "--bronze-location",
        default=None,
        help="Bronze table location scanned by DuckDB"
        " (default: the table in --catalog's warehouse)",
    )
    parser.add_argument(
        "--schema-dir",
        default=DEFAULT_SCHEMA_DIR,
        help="Directory containing the JMA silver schema CSV files",
    )
    add_date_range_args(parser)


def _handle_silver(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    from_date, to_date = parse_optional_date_range(parser, args)
    result = run_bronze_to_silver_jma_forecast(
        catalog_name=args.catalog,
        bronze_location=args.bronze_location,
        schema_dir=args.schema_dir,
        from_date=from_date,
        to_date=to_date,
    )
    logger.info(
        "JMA forecast bronze-to-silver completed: execution_id=%s", result.execution_id
    )
    for write in result.writes:
        logger.info(
            " - table=%s, written=%s", write.table_identifier, write.rows_written
        )


def _configure_orchestrator(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--bucket",
        default=default_bucket(),
        help=f"Bucket holding the raw snapshots (default: {default_bucket()})",
    )
    add_catalog_arg(parser)
    parser.add_argument(
        "--allow-duplicate-source",
        action="store_true",
        help="Append to bronze even if a snapshot's source_data is already there",
    )
    parser.add_argument(
        "--from-raw",
        action="store_true",
        help="Fetch nothing: load what raw already holds, then rebuild silver"
        " even if bronze gained no rows (what jma-pipeline.yml runs)",
    )
    parser.add_argument(
        "--bronze-location",
        default=None,
        help="Bronze table location scanned by DuckDB"
        " (default: the table in --catalog's warehouse)",
    )
    parser.add_argument(
        "--schema-dir",
        default=DEFAULT_SCHEMA_DIR,
        help="Directory containing the JMA silver schema CSV files",
    )
    add_date_range_args(parser)


def _handle_orchestrator(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> None:
    silver_from_date, silver_to_date = parse_optional_date_range(parser, args)
    results = run_jma_orchestrated_pipeline(
        bucket_name=args.bucket,
        catalog_name=args.catalog,
        allow_duplicate_source=args.allow_duplicate_source,
        bronze_location=args.bronze_location,
        silver_schema_dir=args.schema_dir,
        silver_from_date=silver_from_date,
        silver_to_date=silver_to_date,
        from_raw=args.from_raw,
    )
    for result in results:
        logger.info(
            "Orchestrator step result: step=%s, status=%s, detail=%s",
            result.name,
            result.status,
            result.detail,
        )

    # A failed step that only reaches the run log still exits 0, which is how
    # both JEPX backfill incidents passed for clean runs.
    if has_failed_step(results):
        raise SystemExit(1)


COMMANDS: list[CommandSpec] = [
    CommandSpec(
        name="scrape-jma-forecast",
        help="Scrape the JMA forecast JSON of the 10 power-area offices to raw",
        configure=_configure_scrape,
        handler=_handle_scrape,
    ),
    CommandSpec(
        name="scrape-jma-xml",
        help="Save the JMA XML feed's forecast reports of the 10 power-area offices"
        " to raw (every report not stored yet)",
        configure=_configure_scrape_xml,
        handler=_handle_scrape_xml,
    ),
    CommandSpec(
        name="reconcile-jma-raw-log",
        help="Add the raw snapshots the Cloudflare Worker saved to the ingestion log",
        configure=_configure_scrape,
        handler=_handle_reconcile,
    ),
    CommandSpec(
        name="ingest-jma-forecast-raw-to-bronze",
        help="Load every pending JMA forecast raw snapshot into bronze.jma_forecast",
        configure=_configure_bronze,
        handler=_handle_bronze,
    ),
    CommandSpec(
        name="ingest-jma-forecast-bronze-to-silver",
        help="Pivot bronze.jma_forecast into the JMA silver tables",
        configure=_configure_silver,
        handler=_handle_silver,
    ),
    CommandSpec(
        name="run-jma-orchestrator",
        help="Run the JMA forecast raw, bronze and silver steps end to end",
        configure=_configure_orchestrator,
        handler=_handle_orchestrator,
    ),
]
