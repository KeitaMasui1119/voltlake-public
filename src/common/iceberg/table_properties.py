"""Set an Iceberg table property once, from the writer that relies on it."""

from __future__ import annotations

from pyiceberg.table import Table

from common.utils import get_logger

logger = get_logger(__name__)

MANIFEST_MERGE_PROPERTY = "commit.manifest-merge.enabled"


def ensure_table_property(table: Table, name: str, value: str) -> Table:
    """Return ``table`` with the property set, committing only if it is not yet.

    A table property holds for every writer, so one commit per table is enough.
    """
    if table.properties.get(name) == value:
        return table
    with table.transaction() as txn:
        txn.set_properties({name: value})
    logger.info("Set %s=%s on %s", name, value, table.name())
    return table


def ensure_manifest_merge(table: Table) -> Table:
    """Let appends fold a table's small manifests together (PyIceberg: off).

    Every append adds a manifest and planning any scan reads all of them, so a
    table with one append per day gets slower to read every day. With this on,
    an append that finds 100 or more merges them into a few. Data files and
    older snapshots are untouched.
    """
    return ensure_table_property(table, MANIFEST_MERGE_PROPERTY, "true")
