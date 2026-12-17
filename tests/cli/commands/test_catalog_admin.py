"""backup-catalog / restore-catalog / verify-catalog handlers.

The logic lives in common/iceberg/catalog_backup.py and is tested there; these
pin the command contract: a catalog that is behind or unreadable exits 1, and
--repair repoints the stale tables and then backs up the repaired catalog.
"""

from __future__ import annotations

import argparse
from typing import Any

import pytest

from cli.commands import catalog_admin
from common.iceberg.catalog_backup import CatalogCheck, TableDrift

DRIFT = TableDrift(
    "silver.b",
    "s3://b/silver/b/metadata/00002-x.metadata.json",
    "s3://b/silver/b/metadata/00005-y.metadata.json",
)
BEHIND = CatalogCheck(
    in_sync=("silver.a",), behind=(DRIFT,), unreadable=(), unregistered=()
)
IN_SYNC = CatalogCheck(
    in_sync=("silver.a", "silver.b"), behind=(), unreadable=(), unregistered=()
)


@pytest.fixture
def wiring(monkeypatch: pytest.MonkeyPatch) -> dict[str, list[Any]]:
    calls: dict[str, list[Any]] = {"repair": [], "backup": [], "restore": []}
    monkeypatch.setattr(catalog_admin, "get_catalog", lambda name: f"catalog:{name}")
    monkeypatch.setattr(catalog_admin, "ObjectStorageClient", lambda: "client")
    monkeypatch.setattr(catalog_admin, "warehouse_bucket", lambda name, env: "bucket")
    monkeypatch.setattr(
        catalog_admin,
        "repair_catalog",
        lambda catalog, check: calls["repair"].append(check) or ["silver.b"],
    )
    monkeypatch.setattr(
        catalog_admin,
        "backup_catalog_to_warehouse",
        lambda name: calls["backup"].append(name) or "key",
    )
    return calls


def _checks(monkeypatch: pytest.MonkeyPatch, *results: CatalogCheck) -> None:
    queue = list(results)
    monkeypatch.setattr(
        catalog_admin, "check_catalog", lambda catalog, client, bucket: queue.pop(0)
    )


def _args(**overrides: Any) -> argparse.Namespace:
    return argparse.Namespace(
        catalog="dlh_dev", repair=False, source_key=None, force=False, **overrides
    )


def test_verify_exits_1_when_a_table_is_behind(
    monkeypatch: pytest.MonkeyPatch, wiring: dict[str, list[Any]]
) -> None:
    _checks(monkeypatch, BEHIND)

    with pytest.raises(SystemExit) as exc:
        catalog_admin._handle_verify(_args(), argparse.ArgumentParser())

    assert exc.value.code == 1
    assert wiring["repair"] == [] and wiring["backup"] == []


def test_verify_repair_repoints_then_backs_up_the_repaired_catalog(
    monkeypatch: pytest.MonkeyPatch, wiring: dict[str, list[Any]]
) -> None:
    _checks(monkeypatch, BEHIND, IN_SYNC)
    args = argparse.Namespace(catalog="dlh_dev", repair=True)

    catalog_admin._handle_verify(args, argparse.ArgumentParser())

    assert wiring["repair"] == [BEHIND]
    assert wiring["backup"] == ["dlh_dev"]


def test_restore_checks_the_restored_catalog_and_exits_1_if_stale(
    monkeypatch: pytest.MonkeyPatch, wiring: dict[str, list[Any]]
) -> None:
    monkeypatch.setattr(
        catalog_admin,
        "restore_catalog",
        lambda client, bucket, name, **kw: (
            wiring["restore"].append((name, kw)) or "path"
        ),
    )
    _checks(monkeypatch, BEHIND)

    with pytest.raises(SystemExit) as exc:
        catalog_admin._handle_restore(_args(), argparse.ArgumentParser())

    assert exc.value.code == 1
    assert wiring["restore"] == [("dlh_dev", {"source_key": None, "force": False})]


def test_restore_and_verify_opt_out_of_the_automatic_backup() -> None:
    """Backing up right after a restore would overwrite latest.db with it."""
    by_name = {spec.name: spec for spec in catalog_admin.COMMANDS}

    assert not by_name["restore-catalog"].backs_up_catalog
    assert not by_name["verify-catalog"].backs_up_catalog
    assert not by_name["backup-catalog"].backs_up_catalog
