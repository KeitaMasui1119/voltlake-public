"""Silver table admin commands: provision, evolve partition spec, expire
snapshots (any layer). All three share the "schema CSV file name == table name"
convention, centralized here in iter_silver_schema_files(). See
docs/tasks/refactaring_20260817.md section 2.6.
"""

from __future__ import annotations

import argparse
import functools
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

from pyiceberg.exceptions import NoSuchTableError

from cli.args import add_catalog_arg
from cli.defaults import SCHEMA_ROOT, SILVER_SCHEMA_ROOT, default_bucket
from cli.registry import CommandSpec
from cli.schema_files import iter_schema_files
from common.iceberg.catalog import evolve_partition_spec, get_catalog, provision_table
from common.iceberg.catalog_backup import try_backup_catalog
from common.iceberg.maintenance import (
    delete_orphan_data_files,
    expire_old_snapshots,
    find_orphan_data_files,
)
from common.storage_client import ObjectStorageClient

logger = logging.getLogger(__name__)


def iter_silver_schema_files(
    parser: argparse.ArgumentParser, schema_dir: str
) -> list[tuple[str, Path]]:
    """Resolve (table_identifier, schema_csv_path) pairs from a silver schema dir."""
    return iter_schema_files(parser, schema_dir, namespace="silver")


def _configure_schema_dir_command(parser: argparse.ArgumentParser) -> None:
    add_catalog_arg(parser)
    parser.add_argument(
        "--schema-dir",
        default=str(SILVER_SCHEMA_ROOT),
        help="Directory containing silver schema CSV files",
    )


def _handle_provision(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> None:
    catalog = get_catalog(args.catalog)
    provisioned = 0
    for table_identifier, schema_file in iter_silver_schema_files(
        parser, args.schema_dir
    ):
        provision_table(catalog, table_identifier, str(schema_file))
        provisioned += 1

    logger.info("Provisioned silver tables: %s", provisioned)


def _handle_evolve(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    catalog = get_catalog(args.catalog)
    evolved = 0
    for table_identifier, schema_file in iter_silver_schema_files(
        parser, args.schema_dir
    ):
        added = evolve_partition_spec(catalog, table_identifier, str(schema_file))
        if added:
            evolved += 1

    logger.info("Evolved partition spec for %s silver tables", evolved)


EXPIRE_LAYERS = ("bronze", "silver", "gold")

# How long each layer keeps its snapshots (time travel). Silver and gold are
# rebuilt from the layer below, so a week is enough. Bronze is what silver is
# rebuilt from, so it keeps longer (docs/design/iceberg-maintenance.md).
DEFAULT_RETENTION_DAYS = {"bronze": 30, "silver": 7, "gold": 7}


def _at_least_one_day(value: str) -> int:
    """Argparse type: a retention of zero or less would expire every snapshot."""
    days = int(value)
    if days < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1 day, got {days}")
    return days


def _configure_expire(
    parser: argparse.ArgumentParser, *, fixed_layer: str | None = None
) -> None:
    add_catalog_arg(parser)
    if fixed_layer is None:
        parser.add_argument(
            "--layer",
            required=True,
            choices=EXPIRE_LAYERS,
            help="Which layer's tables to expire snapshots for",
        )
    else:
        parser.set_defaults(layer=fixed_layer)
    parser.add_argument(
        "--schema-dir",
        default=None,
        help=(
            "Directory containing the layer's schema CSV files "
            "(default: the layer's directory under configuration/iceberg/schema)"
        ),
    )
    parser.add_argument(
        "--bucket",
        default=default_bucket(),
        help=f"Bucket holding the table data files (default: {default_bucket()})",
    )
    parser.add_argument(
        "--older-than-days",
        type=_at_least_one_day,
        default=None,
        help=(
            "Expire snapshots older than this many days "
            f"(default by layer: {DEFAULT_RETENTION_DAYS})"
        ),
    )
    parser.add_argument(
        "--delete",
        action="store_true",
        help=(
            "Expire the snapshots and delete the orphaned data files. Without "
            "this flag nothing is changed: the run only reports which snapshots "
            "would expire and how many files would become orphaned"
        ),
    )


def _handle_expire(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    layer = args.layer
    older_than_days = (
        DEFAULT_RETENTION_DAYS[layer]
        if args.older_than_days is None
        else args.older_than_days
    )
    schema_dir = args.schema_dir or str(SCHEMA_ROOT / layer)
    catalog = get_catalog(args.catalog)
    storage_client = ObjectStorageClient()
    cutoff = datetime.now(UTC) - timedelta(days=older_than_days)
    dry_run = not args.delete
    logger.info(
        "Expiring %s snapshots older than %s day(s)%s",
        layer,
        older_than_days,
        " (dry run: nothing is changed)" if dry_run else "",
    )

    total_expired = 0
    total_orphans = 0
    total_deleted = 0
    skipped = 0
    for table_identifier, _schema_file in iter_schema_files(
        parser, schema_dir, namespace=layer
    ):
        try:
            expired = expire_old_snapshots(
                catalog, table_identifier, cutoff, dry_run=dry_run
            )
            if expired and not dry_run:
                # Expiring commits new table metadata at once; the orphan scan
                # after it can take many minutes for a large table. Back the
                # catalog up between the two, so a run that is killed later
                # (the job's time limit, 2026-12-20) does not leave latest.db
                # behind storage and stop every pipeline at restore.
                try_backup_catalog(
                    args.catalog, after=f"expiring snapshots of {table_identifier}"
                )
            orphans = find_orphan_data_files(
                catalog,
                table_identifier,
                storage_client,
                args.bucket,
                excluding_snapshot_ids=expired if dry_run else (),
            )
        except NoSuchTableError:
            # A schema CSV whose table was never created (a dataset not yet
            # provisioned) must not stop the tables after it.
            logger.warning(
                "Skipping '%s': no such table in the catalog", table_identifier
            )
            skipped += 1
            continue
        total_expired += len(expired)
        total_orphans += len(orphans)
        if not orphans:
            continue

        if dry_run:
            logger.info(
                "DRY RUN: %s file(s) of '%s' would become orphaned and be deleted "
                "(pass --delete to do it)",
                len(orphans),
                table_identifier,
            )
        else:
            total_deleted += delete_orphan_data_files(
                storage_client, args.bucket, orphans
            )

    logger.info(
        "expire-snapshots (%s) done: %s=%s, orphaned=%s, deleted=%s, skipped=%s",
        layer,
        "would_expire" if dry_run else "expired",
        total_expired,
        total_orphans,
        total_deleted,
        skipped,
    )


COMMANDS = [
    CommandSpec(
        name="provision-silver-tables",
        help="Provision silver Iceberg tables from schema CSV files",
        configure=_configure_schema_dir_command,
        handler=_handle_provision,
    ),
    CommandSpec(
        name="evolve-silver-partition-spec",
        help=(
            "Add partition fields declared in schema CSVs to existing silver "
            "tables (metadata only; does not repartition existing data files, "
            "see docs/tasks/tasks.md section 8.1)"
        ),
        configure=_configure_schema_dir_command,
        handler=_handle_evolve,
    ),
    CommandSpec(
        name="expire-snapshots",
        help=(
            "Expire a layer's table snapshots past its retention and delete the "
            "data files that become orphaned. Without --delete it only reports "
            "(docs/design/iceberg-maintenance.md)"
        ),
        configure=_configure_expire,
        handler=_handle_expire,
    ),
    CommandSpec(
        name="expire-silver-snapshots",
        help=(
            "expire-snapshots for the silver layer only (kept for the prd-admin "
            "workflow). Without --delete it only reports"
        ),
        configure=functools.partial(_configure_expire, fixed_layer="silver"),
        handler=_handle_expire,
    ),
]
