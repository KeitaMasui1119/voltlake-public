"""A REST catalog has no SQLite DB, so the catalog admin commands refuse it.

dlh_basin (Basin Catalog) shares the production bucket: backing it up would
upload an empty DB to metadata/catalog_backup/dlh_basin/, and restore / verify
would compare a REST catalog with a local file it never had (Basin migration
P3, review round 4).
"""

from __future__ import annotations

import argparse
import logging

import pytest

from cli.commands import catalog_admin
from common.iceberg import catalog_backup


@pytest.fixture(autouse=True)
def _no_storage(monkeypatch: pytest.MonkeyPatch) -> None:
    def refuse(*_: object, **__: object) -> None:
        raise AssertionError("storage or the catalog was touched")

    for module in (catalog_admin, catalog_backup):
        monkeypatch.setattr(module, "ObjectStorageClient", refuse)
    monkeypatch.setattr(catalog_admin, "get_catalog", refuse)
    monkeypatch.setattr(catalog_backup, "backup_catalog", refuse)


def _args(**values: object) -> argparse.Namespace:
    return argparse.Namespace(catalog="dlh_basin", **values)


def test_backing_up_a_rest_catalog_is_refused() -> None:
    with pytest.raises(ValueError, match="REST catalog"):
        catalog_backup.backup_catalog_to_warehouse("dlh_basin")


def test_the_backup_after_a_command_skips_a_rest_catalog(
    caplog: pytest.LogCaptureFixture,
) -> None:
    # Skipped on purpose, not attempted and logged as a failed backup.
    assert catalog_backup.try_backup_catalog("dlh_basin", after="expiring") is None
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]


def test_restore_catalog_refuses_a_rest_catalog() -> None:
    with pytest.raises(ValueError, match="REST catalog"):
        catalog_admin._handle_restore(
            _args(source_key=None, force=True), argparse.ArgumentParser()
        )


@pytest.mark.parametrize("repair", [False, True])
def test_verify_catalog_refuses_a_rest_catalog(repair: bool) -> None:
    with pytest.raises(ValueError, match="REST catalog"):
        catalog_admin._handle_verify(_args(repair=repair), argparse.ArgumentParser())


def test_backup_catalog_command_refuses_a_rest_catalog() -> None:
    with pytest.raises(ValueError, match="REST catalog"):
        catalog_admin._handle_backup(_args(), argparse.ArgumentParser())
