"""The automatic catalog backup that runs after a catalog command.

Every command that writes Iceberg takes --catalog, so backing up after any
--catalog command covers them all from one place instead of 20 handlers. A
failed backup is logged, not raised: the command already moved its rows, the
same rule record_pipeline_run() follows.

A command that fails or is interrupted is backed up too. It writes to storage
as it goes (a backfill commits one day at a time), so the rows it already
committed must reach latest.db: otherwise every workflow that restores the
catalog sees BEHIND and stops (2026-12-18, a Hokkaido backfill whose last
commit came after its last backup).
"""

from __future__ import annotations

import argparse
import logging

import pytest

from cli import catalog_backup_hook
from cli.registry import CommandSpec, dispatch
from common.iceberg import catalog_backup


def _spec(
    name: str = "ingest-x",
    *,
    backs_up_catalog: bool = True,
    error: BaseException | None = None,
):
    calls: list[str] = []

    def handler(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
        calls.append(name)
        if error is not None:
            raise error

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
        after_failure=catalog_backup_hook.backup_catalog_after_failure,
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


def test_failed_command_is_still_backed_up(backups: list[str]) -> None:
    """Rows it committed before failing must reach latest.db."""
    spec, _ = _spec(error=RuntimeError("handler failed"))

    with pytest.raises(RuntimeError, match="handler failed"):
        _run(spec, catalog="dlh_dev")

    assert backups == ["dlh_dev"]


def test_interrupted_command_is_still_backed_up(backups: list[str]) -> None:
    """Ctrl-C in the middle of a backfill is the likeliest way to be left behind."""
    spec, _ = _spec(error=KeyboardInterrupt())

    with pytest.raises(KeyboardInterrupt):
        _run(spec, catalog="dlh_dev")

    assert backups == ["dlh_dev"]


def test_argument_error_is_not_backed_up(backups: list[str]) -> None:
    """parser.error() exits with SystemExit before anything is written."""
    spec, _ = _spec(error=SystemExit(2))

    with pytest.raises(SystemExit):
        _run(spec, catalog="dlh_dev")

    assert backups == []


def test_failed_command_that_opts_out_is_not_backed_up(backups: list[str]) -> None:
    spec, _ = _spec("verify-catalog", backs_up_catalog=False, error=RuntimeError("x"))

    with pytest.raises(RuntimeError):
        _run(spec, catalog="dlh_dev")

    assert backups == []


def test_failed_command_without_a_catalog_is_not_backed_up(
    backups: list[str],
) -> None:
    spec, _ = _spec("scrape-x", error=RuntimeError("x"))

    with pytest.raises(RuntimeError):
        _run(spec)

    assert backups == []


def test_backup_failure_after_a_failed_command_keeps_the_original_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    def broken_backup(catalog_name: str) -> str:
        raise ConnectionError("R2 unreachable")

    monkeypatch.setattr(catalog_backup, "backup_catalog_to_warehouse", broken_backup)
    spec, _ = _spec(error=RuntimeError("handler failed"))

    with caplog.at_level(logging.ERROR), pytest.raises(RuntimeError, match="handler"):
        _run(spec, catalog="dlh_dev")

    assert "R2 unreachable" in caplog.text


def test_backup_conflict_after_a_failed_command_keeps_the_original_error(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    """The conflict is reported, but it must not hide why the command failed."""

    def conflicting_backup(catalog_name: str) -> str:
        raise catalog_backup.CatalogBackupConflictError("latest.db changed")

    monkeypatch.setattr(
        catalog_backup, "backup_catalog_to_warehouse", conflicting_backup
    )
    spec, _ = _spec(error=RuntimeError("handler failed"))

    with caplog.at_level(logging.ERROR), pytest.raises(RuntimeError, match="handler"):
        _run(spec, catalog="dlh_dev")

    assert "latest.db changed" in caplog.text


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


@pytest.mark.parametrize("catalog", ["dlh_basin_poc", "dlh_basin"])
def test_a_rest_catalog_is_not_backed_up(backups: list[str], catalog: str) -> None:
    """No SQLite file to copy: a backup would upload an empty DB as latest.db.

    dlh_basin shares the production bucket, where that empty DB would land.
    """
    spec, _ = _spec()

    _run(spec, catalog=catalog)

    assert backups == []


def test_a_failed_command_on_a_rest_catalog_is_not_backed_up(
    backups: list[str],
) -> None:
    spec, _ = _spec(error=RuntimeError("x"))

    with pytest.raises(RuntimeError):
        _run(spec, catalog="dlh_basin_poc")

    assert backups == []
