"""The snapshot-expiry command: layers, retention defaults, dry run vs --delete."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

import main as main_module
from cli import catalog_backup_hook
from cli.commands import silver_admin


class _Recorder:
    """Stands in for the maintenance functions and records how they were called."""

    def __init__(self) -> None:
        self.expire_calls: list[dict[str, object]] = []
        self.orphan_calls: list[dict[str, object]] = []
        self.deleted: list[list[str]] = []
        self.backups: list[str] = []
        self.table_backups: list[str] = []
        self.events: list[str] = []

    def expire(self, catalog, identifier, older_than, dry_run=False):
        self.events.append(f"expire {identifier}")
        self.expire_calls.append(
            {"identifier": identifier, "older_than": older_than, "dry_run": dry_run}
        )
        return [1, 2]

    def find(self, catalog, identifier, client, bucket, excluding_snapshot_ids=()):
        self.events.append(f"find {identifier}")
        self.orphan_calls.append(
            {"identifier": identifier, "excluding": set(excluding_snapshot_ids)}
        )
        return [f"s3://{bucket}/{identifier}/data/orphan.parquet"]

    def backup(self, catalog_name, after=None):
        self.backups.append(catalog_name)

    def table_backup(self, catalog_name, after=None):
        self.events.append("backup")
        self.table_backups.append(catalog_name)

    def delete(self, client, bucket, keys):
        self.deleted.append(list(keys))
        return len(keys)


@pytest.fixture
def recorder(monkeypatch: pytest.MonkeyPatch) -> _Recorder:
    rec = _Recorder()
    monkeypatch.setattr(silver_admin, "get_catalog", lambda _: object())
    monkeypatch.setattr(silver_admin, "ObjectStorageClient", lambda: object())
    monkeypatch.setattr(silver_admin, "expire_old_snapshots", rec.expire)
    monkeypatch.setattr(silver_admin, "find_orphan_data_files", rec.find)
    monkeypatch.setattr(silver_admin, "delete_orphan_data_files", rec.delete)
    # main() backs the catalog up after a successful command; never let a test
    # upload this machine's catalog DB to the bucket.
    monkeypatch.setattr(catalog_backup_hook, "try_backup_catalog", rec.backup)
    monkeypatch.setattr(silver_admin, "try_backup_catalog", rec.table_backup)
    return rec


def _run(monkeypatch: pytest.MonkeyPatch, *argv: str) -> None:
    monkeypatch.setattr("sys.argv", ["main.py", *argv])
    main_module.main()


def _days_ago(when: object) -> float:
    assert isinstance(when, datetime)
    return (datetime.now(UTC) - when) / timedelta(days=1)


def test_without_delete_nothing_is_expired_or_removed(
    monkeypatch: pytest.MonkeyPatch, recorder: _Recorder
) -> None:
    # Arrange / Act
    _run(monkeypatch, "expire-snapshots", "--layer", "silver")

    # Assert
    assert recorder.expire_calls
    assert all(call["dry_run"] is True for call in recorder.expire_calls)
    assert recorder.deleted == []
    assert all(call["excluding"] == {1, 2} for call in recorder.orphan_calls)


def test_delete_expires_for_real_then_removes_the_orphans(
    monkeypatch: pytest.MonkeyPatch, recorder: _Recorder
) -> None:
    # Arrange / Act
    _run(monkeypatch, "expire-snapshots", "--layer", "silver", "--delete")

    # Assert
    assert all(call["dry_run"] is False for call in recorder.expire_calls)
    assert recorder.deleted
    assert all(call["excluding"] == set() for call in recorder.orphan_calls)


@pytest.mark.parametrize(
    ("layer", "days"), [("bronze", 30), ("silver", 7), ("gold", 7)]
)
def test_each_layer_has_its_own_default_retention(
    monkeypatch: pytest.MonkeyPatch, recorder: _Recorder, layer: str, days: int
) -> None:
    # Arrange / Act
    _run(monkeypatch, "expire-snapshots", "--layer", layer)

    # Assert
    assert recorder.expire_calls
    assert _days_ago(recorder.expire_calls[0]["older_than"]) == pytest.approx(
        days, abs=0.01
    )
    prefix = f"{layer}."
    assert all(str(c["identifier"]).startswith(prefix) for c in recorder.expire_calls)


def test_an_explicit_retention_overrides_the_layer_default(
    monkeypatch: pytest.MonkeyPatch, recorder: _Recorder
) -> None:
    # Arrange / Act
    _run(
        monkeypatch, "expire-snapshots", "--layer", "bronze", "--older-than-days", "90"
    )

    # Assert
    assert _days_ago(recorder.expire_calls[0]["older_than"]) == pytest.approx(
        90, abs=0.01
    )


def test_the_layer_is_required(monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(SystemExit):
        _run(monkeypatch, "expire-snapshots")


def test_the_old_silver_command_still_works_and_is_silver_only(
    monkeypatch: pytest.MonkeyPatch, recorder: _Recorder
) -> None:
    # Arrange / Act
    _run(monkeypatch, "expire-silver-snapshots", "--delete")

    # Assert
    assert recorder.deleted
    assert all(
        str(c["identifier"]).startswith("silver.") for c in recorder.expire_calls
    )
    assert _days_ago(recorder.expire_calls[0]["older_than"]) == pytest.approx(
        7, abs=0.01
    )


def test_a_layer_with_no_schema_files_is_a_usage_error(
    monkeypatch: pytest.MonkeyPatch, recorder: _Recorder, tmp_path: Path
) -> None:
    with pytest.raises(SystemExit):
        _run(
            monkeypatch,
            "expire-snapshots",
            "--layer",
            "gold",
            "--schema-dir",
            str(tmp_path / "missing"),
        )


def test_a_table_missing_from_the_catalog_is_skipped_not_fatal(
    monkeypatch: pytest.MonkeyPatch, recorder: _Recorder
) -> None:
    """One schema CSV without a table must not stop the rest of the layer."""
    # Arrange
    from pyiceberg.exceptions import NoSuchTableError

    def expire(catalog, identifier, older_than, dry_run=False):
        if identifier.endswith("jepx_spot_price"):
            raise NoSuchTableError(identifier)
        return recorder.expire(catalog, identifier, older_than, dry_run)

    monkeypatch.setattr(silver_admin, "expire_old_snapshots", expire)

    # Act
    _run(monkeypatch, "expire-snapshots", "--layer", "bronze", "--delete")

    # Assert
    assert len(recorder.expire_calls) > 1
    assert recorder.deleted


@pytest.mark.parametrize("days", ["0", "-3"])
def test_a_retention_below_one_day_is_rejected(
    monkeypatch: pytest.MonkeyPatch, recorder: _Recorder, days: str
) -> None:
    with pytest.raises(SystemExit):
        _run(
            monkeypatch,
            "expire-snapshots",
            "--layer",
            "bronze",
            "--older-than-days",
            days,
        )
    assert recorder.expire_calls == []


# The SQLite catalog: a REST one (the default) has no DB to back up.
EXPIRE_GOLD_SQLITE = (
    "expire-snapshots",
    "--layer",
    "gold",
    "--delete",
    "--catalog",
    "dlh_dev",
)


def test_the_catalog_is_backed_up_once_after_a_delete_run(
    monkeypatch: pytest.MonkeyPatch, recorder: _Recorder
) -> None:
    # Arrange / Act
    _run(monkeypatch, *EXPIRE_GOLD_SQLITE)

    # Assert
    assert recorder.backups == ["dlh_dev"]


def test_a_delete_run_backs_up_after_each_expiry_before_the_orphan_scan(
    monkeypatch: pytest.MonkeyPatch, recorder: _Recorder
) -> None:
    # Arrange / Act
    _run(monkeypatch, *EXPIRE_GOLD_SQLITE)

    # Assert: every table's expiry is backed up before its (slow) orphan scan,
    # so a run killed mid-scan leaves latest.db in step with storage.
    assert recorder.table_backups == ["dlh_dev"] * len(recorder.expire_calls)
    for index, event in enumerate(recorder.events):
        if event.startswith("expire "):
            assert recorder.events[index + 1] == "backup"
            assert recorder.events[index + 2].startswith("find ")


def test_a_dry_run_backs_nothing_up_per_table(
    monkeypatch: pytest.MonkeyPatch, recorder: _Recorder
) -> None:
    # Arrange / Act
    _run(monkeypatch, "expire-snapshots", "--layer", "gold")

    # Assert
    assert recorder.table_backups == []


def test_a_table_with_nothing_expired_is_not_backed_up(
    monkeypatch: pytest.MonkeyPatch, recorder: _Recorder
) -> None:
    # Arrange
    monkeypatch.setattr(silver_admin, "expire_old_snapshots", lambda *a, **k: [])

    # Act
    _run(monkeypatch, "expire-snapshots", "--layer", "gold", "--delete")

    # Assert
    assert recorder.table_backups == []


def test_a_delete_run_on_the_default_catalog_backs_nothing_up(
    monkeypatch: pytest.MonkeyPatch, recorder: _Recorder
) -> None:
    _run(monkeypatch, "expire-snapshots", "--layer", "gold", "--delete")

    assert recorder.expire_calls
    assert recorder.backups == []
