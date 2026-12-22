"""Catalog backup admin: back up, restore and verify the SQLite Iceberg catalog.

Every successful --catalog command already backs the catalog up on its own
(cli/catalog_backup_hook.py). These commands are for the other direction --
a fresh clone or a lost DB -- and for checking that the catalog points at the
newest metadata on storage. See common/iceberg/catalog_backup.py for why.

All three opt out of the automatic backup: backing up right after a restore
would overwrite latest.db with whatever was just restored, stale or not.
"""

from __future__ import annotations

import argparse
import logging
import os

from cli.args import add_catalog_arg
from cli.registry import CommandSpec
from common.iceberg.catalog import get_catalog, warehouse_bucket
from common.iceberg.catalog_backup import (
    CatalogCheck,
    backup_catalog_to_warehouse,
    check_catalog,
    repair_catalog,
    require_sql_catalog,
    restore_catalog,
)
from common.storage_client import ObjectStorageClient

logger = logging.getLogger(__name__)


def _report(catalog_name: str, check: CatalogCheck) -> None:
    logger.info(
        "Catalog '%s': %s table(s) point at the newest metadata on storage",
        catalog_name,
        len(check.in_sync),
    )
    for drift in check.behind:
        logger.error(
            "BEHIND %s: catalog -> %s, newest on storage -> %s",
            drift.identifier,
            drift.catalog_metadata,
            drift.latest_metadata,
        )
    for drift in check.unreadable:
        logger.error("UNREADABLE %s: %s", drift.identifier, drift.reason)
    for table_dir in check.unregistered:
        logger.warning("UNREGISTERED table metadata on storage: %s", table_dir)


def _check(catalog_name: str) -> CatalogCheck:
    bucket = warehouse_bucket(catalog_name, os.environ)
    return check_catalog(get_catalog(catalog_name), ObjectStorageClient(), bucket)


def _exit_unless_ok(catalog_name: str, check: CatalogCheck) -> None:
    _report(catalog_name, check)
    if not check.ok:
        logger.error(
            "Catalog '%s' is not in sync with storage. Inspect the tables above; "
            "verify-catalog --repair repoints those that are behind.",
            catalog_name,
        )
        raise SystemExit(1)


def _handle_backup(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    key = backup_catalog_to_warehouse(args.catalog)
    logger.info("Backed up catalog '%s' to %s", args.catalog, key)


def _configure_restore(parser: argparse.ArgumentParser) -> None:
    add_catalog_arg(parser)
    parser.add_argument(
        "--from",
        dest="source_key",
        default=None,
        help="Backup object key to restore (default: the catalog's latest.db)",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Replace an existing local catalog DB (it is kept as a .replaced copy)",
    )


def _handle_restore(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    require_sql_catalog(args.catalog)
    bucket = warehouse_bucket(args.catalog, os.environ)
    path = restore_catalog(
        ObjectStorageClient(),
        bucket,
        args.catalog,
        source_key=args.source_key,
        force=args.force,
    )
    logger.info("Restored catalog '%s' to %s", args.catalog, path)
    _exit_unless_ok(args.catalog, _check(args.catalog))


def _configure_verify(parser: argparse.ArgumentParser) -> None:
    add_catalog_arg(parser)
    parser.add_argument(
        "--repair",
        action="store_true",
        help=(
            "Repoint tables that are behind at the newest metadata on storage, "
            "then back up the repaired catalog"
        ),
    )


def _handle_verify(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    require_sql_catalog(args.catalog)
    check = _check(args.catalog)
    if args.repair and check.behind:
        repaired = repair_catalog(get_catalog(args.catalog), check)
        logger.info("Repointed %s table(s): %s", len(repaired), ", ".join(repaired))
        backup_catalog_to_warehouse(args.catalog)
        check = _check(args.catalog)
    _exit_unless_ok(args.catalog, check)


COMMANDS = [
    CommandSpec(
        name="backup-catalog",
        help="Back up the Iceberg catalog DB to its warehouse bucket",
        configure=add_catalog_arg,
        handler=_handle_backup,
        backs_up_catalog=False,
    ),
    CommandSpec(
        name="restore-catalog",
        help="Restore the Iceberg catalog DB from its backup, then verify it",
        configure=_configure_restore,
        handler=_handle_restore,
        backs_up_catalog=False,
    ),
    CommandSpec(
        name="verify-catalog",
        help="Check the catalog points at the newest metadata on storage",
        configure=_configure_verify,
        handler=_handle_verify,
        backs_up_catalog=False,
    ),
]
