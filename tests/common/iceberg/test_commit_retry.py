"""Unit tests for retry_commit().

On Basin Catalog two writers can commit to one table at once, and PyIceberg
0.12 raises CommitFailedException instead of retrying (Basin PoC check 2,
docs/design/basin-catalog-poc.md). retry_commit() runs the whole attempt again,
reads included, so a retry never writes what a stale read decided.
"""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pytest
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import (
    CommitFailedException,
    CommitStateUnknownException,
    ValidationException,
)
from pyiceberg.table import Table

from common.iceberg.commit_retry import (
    COMMIT_MAX_ATTEMPTS,
    INTERNAL_RETRIES_PROPERTY,
    retry_commit,
    retry_read_then_write,
)


def _no_sleep(_: float) -> None:
    return None


def test_a_commit_that_succeeds_runs_once() -> None:
    calls: list[int] = []

    def attempt() -> str:
        calls.append(1)
        return "done"

    assert retry_commit(attempt, what="t", sleep=_no_sleep) == "done"
    assert len(calls) == 1


def test_a_lost_race_is_retried_until_it_commits() -> None:
    calls: list[int] = []
    slept: list[float] = []

    def attempt() -> int:
        calls.append(1)
        if len(calls) < 3:
            raise CommitFailedException("stale metadata")
        return len(calls)

    assert retry_commit(attempt, what="t", sleep=slept.append) == 3
    assert len(slept) == 2
    assert slept[1] > slept[0]


def test_giving_up_raises_the_last_commit_failure() -> None:
    calls: list[int] = []

    def attempt() -> None:
        calls.append(1)
        raise CommitFailedException(f"lost race {len(calls)}")

    with pytest.raises(CommitFailedException, match=f"lost race {COMMIT_MAX_ATTEMPTS}"):
        retry_commit(attempt, what="t", sleep=_no_sleep)
    assert len(calls) == COMMIT_MAX_ATTEMPTS


def test_a_failed_conflict_validation_is_retried() -> None:
    calls: list[int] = []

    def attempt() -> int:
        calls.append(1)
        if len(calls) == 1:
            raise ValidationException("conflicting files added")
        return len(calls)

    assert retry_commit(attempt, what="t", sleep=_no_sleep) == 2


def test_an_unknown_commit_state_is_not_retried() -> None:
    # The commit may have landed: retrying could write the rows twice.
    calls: list[int] = []

    def attempt() -> None:
        calls.append(1)
        raise CommitStateUnknownException("timeout")

    with pytest.raises(CommitStateUnknownException):
        retry_commit(attempt, what="t", sleep=_no_sleep)
    assert len(calls) == 1


def test_other_errors_are_not_retried() -> None:
    calls: list[int] = []

    def attempt() -> None:
        calls.append(1)
        raise ValueError("bad frame")

    with pytest.raises(ValueError, match="bad frame"):
        retry_commit(attempt, what="t", sleep=_no_sleep)
    assert len(calls) == 1


SCHEMA = pa.schema([pa.field("key", pa.string(), nullable=True)])


@pytest.fixture
def catalog(tmp_path: Path) -> SqlCatalog:
    catalog = SqlCatalog(
        "scratch",
        uri=f"sqlite:///{tmp_path / 'catalog.db'}",
        warehouse=(tmp_path / "warehouse").as_uri(),
    )
    catalog.create_namespace("ns")
    catalog.create_table("ns.t", schema=SCHEMA)
    return catalog


def _rows(*keys: str) -> pa.Table:
    return pa.table({"key": list(keys)}, schema=SCHEMA)


def test_pyiceberg_replays_a_stale_append_by_itself(catalog: SqlCatalog) -> None:
    # PyIceberg's own retry (commit.retry.num-retries, 4 by default) rebases
    # the same rows onto the newer metadata without reading again. Harmless
    # for a blind append; a write that decided its rows by reading the table
    # first needs those retries off and retry_commit() around it instead.
    stale = catalog.load_table("ns.t")
    catalog.load_table("ns.t").append(_rows("a"))

    stale.append(_rows("a"))

    assert catalog.load_table("ns.t").scan().to_arrow().num_rows == 2


def test_a_stale_overwrite_fails_validation_and_a_fresh_attempt_recovers(
    catalog: SqlCatalog,
) -> None:
    # A window replace from stale metadata is refused with ValidationException
    # (nothing committed); running the attempt again from a fresh load works.
    stale = catalog.load_table("ns.t")
    catalog.load_table("ns.t").overwrite(_rows("x"))
    tables = iter([stale])

    def replace() -> None:
        table = next(tables, None) or catalog.load_table("ns.t")
        table.overwrite(_rows("y"))

    retry_commit(replace, what="ns.t", sleep=_no_sleep)

    keys = catalog.load_table("ns.t").scan().to_arrow().column("key").to_pylist()
    assert keys == ["y"]


def test_a_retry_reads_again_so_it_never_writes_twice(catalog: SqlCatalog) -> None:
    # Append the keys the table lacks, with PyIceberg's own replay off. Another
    # writer commits the same key after the first read: the retry must see it
    # and append nothing.
    with catalog.load_table("ns.t").transaction() as txn:
        txn.set_properties({"commit.retry.num-retries": "0"})
    stale = catalog.load_table("ns.t")
    tables = iter([stale])

    def append_missing() -> int:
        table = next(tables, None) or catalog.load_table("ns.t")
        held = set(table.scan().to_arrow().column("key").to_pylist())
        missing = [key for key in ("a",) if key not in held]
        if missing:
            if table is stale:
                catalog.load_table("ns.t").append(_rows("a"))  # the other writer
            table.append(_rows(*missing))
        return len(missing)

    assert retry_commit(append_missing, what="ns.t", sleep=_no_sleep) == 0
    assert catalog.load_table("ns.t").scan().to_arrow().num_rows == 1


# ---------------------------------------------------------------------------
# retry_read_then_write(): bronze's read-then-append (Basin migration P2b)
# ---------------------------------------------------------------------------


def _internal_retries(catalog: SqlCatalog) -> str | None:
    return catalog.load_table("ns.t").properties.get(INTERNAL_RETRIES_PROPERTY)


def test_a_read_then_write_turns_pyicebergs_own_replay_off(
    catalog: SqlCatalog,
) -> None:
    retry_read_then_write(catalog, "ns.t", lambda table: None, sleep=_no_sleep)

    assert _internal_retries(catalog) == "0"


def test_the_replay_setting_is_committed_only_once(catalog: SqlCatalog) -> None:
    retry_read_then_write(catalog, "ns.t", lambda table: None, sleep=_no_sleep)
    metadata = catalog.load_table("ns.t").metadata_location

    retry_read_then_write(catalog, "ns.t", lambda table: None, sleep=_no_sleep)

    assert catalog.load_table("ns.t").metadata_location == metadata


def test_a_read_then_write_never_appends_what_another_writer_added(
    catalog: SqlCatalog,
) -> None:
    # The other writer commits the same key between this writer's read and
    # its append: the retry reads again and appends nothing.
    seen: list[int] = []

    def append_missing(table: Table) -> int:
        held = set(table.scan().to_arrow().column("key").to_pylist())
        missing = [key for key in ("a",) if key not in held]
        seen.append(len(missing))
        if missing and len(seen) == 1:
            catalog.load_table("ns.t").append(_rows("a"))  # the other writer
        if missing:
            table.append(_rows(*missing))
        return len(missing)

    appended = retry_read_then_write(catalog, "ns.t", append_missing, sleep=_no_sleep)

    assert (appended, seen) == (0, [1, 0])
    assert catalog.load_table("ns.t").scan().to_arrow().num_rows == 1
