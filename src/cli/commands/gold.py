"""CLI command for the gold tables built by dbt (all but JEPX's)."""

from __future__ import annotations

import argparse
import logging

from cli.args import add_catalog_arg
from cli.orchestrator_results import report_step_results
from cli.registry import CommandSpec
from common.dbt_project import mart_datasets
from orchestration.pipeline_result import PipelineStepResult, failed_step_result
from orchestration.pl_gold import run_gold_orchestrated_pipeline

logger = logging.getLogger(__name__)


def _configure(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--dataset",
        required=True,
        nargs="+",
        choices=mart_datasets(),
        help="Datasets to build, each its own run (the folders of"
        " src/dbt/voltlake/models/marts)",
    )
    add_catalog_arg(parser)
    parser.add_argument(
        "--allow-shrink",
        action="store_true",
        help="Publish even when a table would lose more than a tenth of its rows",
    )


def _handle(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    results: list[PipelineStepResult] = []
    for dataset in args.dataset:
        logger.info("Building gold for %s", dataset)
        try:
            results.extend(
                run_gold_orchestrated_pipeline(
                    dataset=dataset,
                    catalog_name=args.catalog,
                    allow_shrink=args.allow_shrink,
                )
            )
        except Exception as error:
            # Already in the run log. One dataset failing must not keep the
            # others stale; the exit code still says that one did.
            logger.exception("Gold build of %s failed", dataset)
            results.append(failed_step_result(f"gold_{dataset}", error))
    report_step_results(results)


COMMANDS: list[CommandSpec] = [
    CommandSpec(
        name="run-gold-orchestrator",
        help="Build gold tables with dbt from silver, test them and publish the"
        " ones that passed",
        configure=_configure,
        handler=_handle,
    ),
]
