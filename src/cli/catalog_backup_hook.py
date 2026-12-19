"""Back up the Iceberg catalog after every --catalog command, failed ones too.

Every command that writes Iceberg takes --catalog, so hooking dispatch covers
them all -- including commands added later -- without touching 20 handlers.
A command that fails or is interrupted has usually committed some rows already
(a backfill commits one day at a time), and storage keeps them, so the backup
must follow or the next restore finds the catalog BEHIND storage and stops.
common/iceberg/catalog_backup.py explains why the backup is needed and why a
failed one is logged rather than raised.
"""

from __future__ import annotations

import argparse

from cli.registry import CommandSpec
from common.iceberg.catalog_backup import try_backup_catalog


def backup_catalog_after(spec: CommandSpec, args: argparse.Namespace) -> None:
    """dispatch()'s after_success hook."""
    catalog_name = getattr(args, "catalog", None)
    if spec.backs_up_catalog and catalog_name:
        try_backup_catalog(catalog_name, after=spec.name)


def backup_catalog_after_failure(spec: CommandSpec, args: argparse.Namespace) -> None:
    """dispatch()'s after_failure hook.

    A conflict is logged here by dispatch() rather than raised over the
    command's own error; the operator still sees both.
    """
    catalog_name = getattr(args, "catalog", None)
    if spec.backs_up_catalog and catalog_name:
        try_backup_catalog(catalog_name, after=f"{spec.name} (failed)")
