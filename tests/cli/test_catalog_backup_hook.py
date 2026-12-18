"""The automatic catalog backup that runs after a successful catalog command.

Every command that writes Iceberg takes --catalog, so backing up after any
successful --catalog command covers them all from one place instead of 20
handlers. A failed backup is logged, not raised: the command already moved its
rows, the same rule record_pipeline_run() follows.
"""

from __future__ import annotations

import argparse
import logging

import pytest

from cli import catalog_backup_hook
from cli.registry import CommandSpec, dispatch
from common.iceberg import catalog_backup


def _spec(name: str = "ingest-x", *, backs_up_catalog: bool = True, fail: bool = False):
    calls: list[str] = []

    def handler(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
        calls.append(name)
        if fail:
            raise RuntimeError("handler failed")

    spec = CommandSpec(
        name=name,
        help="",
        configure=lambda parser: None,
        handler=handler,
        backs_up_catalog=backs_up_catalog,
    )
    return spec, calls


@pytest.fixture
def backups(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    taken: list[str] = []

    def fake_backup(catalog_name: str) -> str:
        taken.append(catalog_name)
        return f"metadata/catalog_backup/{catalog_name}/20261004T000000Z.db"

    monkeypatch.setattr(catalog_backup, "backup_catalog_to_warehouse", fake_backup)
    return taken


def _run(spec: CommandSpec, **args: object) -> None:
    namespace = argparse.Namespace(command=spec.name, **args)
    dispatch(
        [spec],
        namespace,
        argparse.ArgumentParser(),
        after_success=catalog_backup_hook.backup_catalog_after,
    )


def test_successful_catalog_command_is_backed_up(backups: list[str]) -> None:
    spec, calls = _spec()

    _run(spec, catalog="dlh_dev")

    assert calls == ["ingest-x"]
    assert backups == ["dlh_dev"]


def test_command_without_a_catalog_is_not_backed_up(backups: list[str]) -> None:
    spec, _ = _spec("scrape-x")

    _run(spec)

    assert backups == []


def test_command_that_opts_out_is_not_backed_up(backups: list[str]) -> None:
    """restore-catalog must not overwrite latest.db with what it just restored."""
    spec, _ = _spec("restore-catalog", backs_up_catalog=False)

    _run(spec, catalog="dlh_dev")

    assert backups == []


def test_failed_command_is_not_backed_up(backups: list[str]) -> None:
    spec, _ = _spec(fail=True)

    with pytest.raises(RuntimeError):
        _run(spec, catalog="dlh_dev")

    assert backups == []


def test_backup_failure_is_logged_not_raised(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def broken_backup(catalog_name: str) -> str:
        raise ConnectionError("R2 unreachable")

    monkeypatch.setattr(catalog_backup, "backup_catalog_to_warehouse", broken_backup)
    spec, calls = _spec()

    with caplog.at_level(logging.ERROR):
        _run(spec, catalog="dlh_dev")

    assert calls == ["ingest-x"]
    assert "Catalog backup failed for 'dlh_dev'" in caplog.text
    assert "R2 unreachable" in caplog.text


def test_backup_conflict_is_raised_not_logged(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """latest.db moved on under this machine: going on would write more
    through a catalog that is behind, so the command must fail."""

    def conflicting_backup(catalog_name: str) -> str:
        raise catalog_backup.CatalogBackupConflictError("latest.db changed")

    monkeypatch.setattr(
        catalog_backup, "backup_catalog_to_warehouse", conflicting_backup
    )
    spec, calls = _spec()

    with pytest.raises(catalog_backup.CatalogBackupConflictError):
        _run(spec, catalog="dlh_dev")

    assert calls == ["ingest-x"]
