"""Gold orchestrator: silver -> dbt build and tests -> Iceberg, one dataset a run.

1. ``dbt parse`` says which silver tables the dataset's marts read; each is
   mounted as a view in a throwaway DuckDB file.
2. ``dbt build`` makes the marts in that file and runs their data tests.
3. Only if everything passed, each mart replaces its gold table.

So a failing test leaves the published tables as they were. dbt cannot write
the Iceberg tables itself while the catalog is SQLite; on the REST catalog it
could (docs/design/gold-dbt.md). Steps are recorded in
``metadata.pipeline_run_log`` under the run id the gold rows carry as
``execution_id``.
"""

from __future__ import annotations

import os
from collections.abc import Sequence
from concurrent.futures import ThreadPoolExecutor
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory

import duckdb
import polars as pl

from common.dbt_project import (
    DbtWorkspace,
    MartModel,
    SourceTable,
    dataset_marts,
    failed_results,
    run_dbt,
    upstream_sources,
    warned_results,
)
from common.duckdb_utils import create_duckdb_connection, iceberg_scan_relation
from common.gold_publish import publish_gold_table
from common.iceberg.catalog import get_catalog, table_location
from common.timezones import JST
from common.utils import get_logger, get_now_utc
from orchestration.pipeline_result import (
    STATUS_FAILED,
    STATUS_SUCCESS,
    PipelineStepResult,
)
from orchestration.recorded_run import RecordedRun

logger = get_logger(__name__)

TARGET_SCOPE = "whole table"
BUILD_STEP = "dbt_build"
# Creating a view reads the table's metadata from object storage; most of the
# time is waiting, so a dataset with 24 tables is mounted in parallel.
_MOUNT_THREADS = 8


def _quoted(identifier: str) -> str:
    return '"' + identifier.replace('"', '""') + '"'


def mount_sources(
    conn: duckdb.DuckDBPyConnection,
    sources: Sequence[SourceTable],
    *,
    catalog_name: str,
) -> None:
    """Create one view per source table over its Iceberg data."""
    for schema in sorted({source.build_schema for source in sources}):
        conn.execute(f"CREATE SCHEMA IF NOT EXISTS {_quoted(schema)}")

    def mount(source: SourceTable) -> None:
        location = table_location(
            catalog_name, source.namespace, source.table, os.environ
        )
        with conn.cursor() as cursor:
            cursor.execute(
                f"CREATE VIEW {_quoted(source.build_schema)}.{_quoted(source.table)} "
                f"AS SELECT * FROM {iceberg_scan_relation(location)}"
            )

    with ThreadPoolExecutor(max_workers=_MOUNT_THREADS) as executor:
        # list() so that a failed mount raises here.
        list(executor.map(mount, sources))


def _mount_into_file(
    database: Path, sources: Sequence[SourceTable], catalog_name: str
) -> None:
    conn = create_duckdb_connection(database=database)
    try:
        mount_sources(conn, sources, catalog_name=catalog_name)
    finally:
        # dbt opens the file next, from its own process.
        conn.close()


def read_mart(database: Path, mart: MartModel) -> pl.DataFrame:
    """The rows dbt built for one mart."""
    conn = create_duckdb_connection(database=database, configure_s3=False)
    try:
        return conn.sql(
            f"SELECT * FROM {_quoted(mart.build_schema)}.{_quoted(mart.name)}"
        ).pl()
    finally:
        conn.close()


def _build(
    workspace: DbtWorkspace, dataset: str, *, catalog_name: str, as_of_date: date
) -> tuple[list[MartModel], list[SourceTable], PipelineStepResult]:
    """Mount the silver tables and run dbt; the result says whether to publish."""
    variables = {"as_of_date": as_of_date.isoformat()}
    if run_dbt(workspace, "parse", variables=variables) != 0:
        raise RuntimeError("dbt parse failed; see the output above")
    manifest = workspace.read_artifact("manifest")
    marts = dataset_marts(manifest, dataset)
    sources = upstream_sources(manifest, [mart.unique_id for mart in marts])
    _mount_into_file(workspace.database, sources, catalog_name)

    # The leading + builds the models a mart reads, down to the sources.
    exit_code = run_dbt(
        workspace, "build", "--select", f"+marts.{dataset}", variables=variables
    )
    run_results = workspace.read_artifact("run_results")
    failures = failed_results(run_results)
    warnings = warned_results(run_results)
    detail = f"{len(sources)} source tables, {len(run_results['results'])} dbt nodes"
    if warnings:
        logger.warning("dbt tests that warned: %s", ", ".join(warnings))
        detail += f"; warned: {', '.join(warnings)}"
    if exit_code != 0 or failures:
        detail += f"; nothing published, not passed: {', '.join(failures) or exit_code}"
    return (
        marts,
        sources,
        PipelineStepResult(
            name=BUILD_STEP,
            status=STATUS_FAILED if exit_code != 0 or failures else STATUS_SUCCESS,
            detail=detail,
        ),
    )


def run_gold_orchestrated_pipeline(
    *,
    dataset: str,
    catalog_name: str,
    as_of_date: date | None = None,
    allow_shrink: bool = False,
) -> list[PipelineStepResult]:
    """Build, test and publish one dataset's gold tables, recording the run.

    A failed model or test is returned as a failed step and nothing is
    published. Any exception is recorded against its step and re-raised.
    """
    run = RecordedRun(
        pipeline_name=f"gold_{dataset}",
        catalog_name=catalog_name,
        target_scope=TARGET_SCOPE,
    )
    today = as_of_date or get_now_utc().astimezone(JST).date()
    try:
        with TemporaryDirectory(prefix="voltlake-gold-") as directory:
            workspace = DbtWorkspace(Path(directory))
            run.start(BUILD_STEP)
            marts, sources, built = _build(
                workspace, dataset, catalog_name=catalog_name, as_of_date=today
            )
            if run.finish(built).status == STATUS_FAILED:
                run.record()
                return run.results

            # Read every mart before the first write, so that a mart that cannot
            # be read does not leave the dataset half published.
            frames = [(mart, read_mart(workspace.database, mart)) for mart in marts]
            catalog = get_catalog(catalog_name)
            source_data = "+".join(f"{s.namespace}.{s.table}" for s in sources)
            for mart, frame in frames:
                run.start(f"publish_{mart.name}")
                written = publish_gold_table(
                    catalog,
                    dataset=dataset,
                    table=mart.name,
                    frame=frame,
                    source_data=source_data,
                    execution_id=run.run_id,
                    allow_shrink=allow_shrink,
                )
                run.finish(
                    PipelineStepResult(
                        name=f"publish_{mart.name}",
                        status=STATUS_SUCCESS,
                        detail=f"{written.table_identifier}={written.rows_written}",
                        expected_row_count=frame.height,
                        actual_row_count=written.rows_written,
                    )
                )
    except Exception as error:
        run.fail(error)
        run.record()
        raise

    run.record()
    return run.results
