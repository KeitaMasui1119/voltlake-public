"""The five basic data checks over small frames (no storage)."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import replace
from datetime import date, timedelta
from pathlib import Path

import polars as pl
import pytest

from common.data_checks import (
    CHECK_NAMES,
    STATUS_FAIL,
    STATUS_PASS,
    STATUS_SKIP,
    STATUS_WARN,
    CustomCheck,
    TableCheckSpec,
    run_table_checks,
)

TODAY = date(2026, 12, 28)
FROM = date(2026, 12, 24)
SPEC = TableCheckSpec(
    table="silver.x",
    date_column="target_date",
    key_columns=("target_date", "hour"),
    rows_per_day=2,
    max_age_days=3,
    value_columns=("demand",),
    zero_is_missing=True,
    custom=(CustomCheck("negative", pl.col("demand") < 0),),
)
SCHEMA = {"target_date": pl.Date, "hour": pl.Int64, "demand": pl.Int64}


def _rows(until: date = date(2026, 12, 27)) -> list[tuple[date, int, int | None]]:
    """Two filled hours for every day from FROM to ``until``."""
    count = (until - FROM).days + 1
    return [
        (FROM + timedelta(days=n), hour, 100) for n in range(count) for hour in (0, 1)
    ]


def _statuses(
    rows: Sequence[tuple[date, int, int | None]], spec: TableCheckSpec = SPEC
) -> dict[str, str]:
    frame = pl.DataFrame(rows, schema=SCHEMA, orient="row")
    results = run_table_checks(frame, spec, from_date=FROM, today=TODAY)
    # One result per item, always: a check that did not run must be visible.
    assert tuple(r.name for r in results) == CHECK_NAMES
    return {r.name: r.status for r in results}


def _all_pass_but(**expected: str) -> dict[str, str]:
    return dict.fromkeys(CHECK_NAMES, STATUS_PASS) | expected


def test_healthy_data_passes_all_five() -> None:
    assert _statuses(_rows()) == _all_pass_but()


def test_a_missing_day_in_between_fails_the_row_count_only() -> None:
    rows = [r for r in _rows() if r[0] != date(2026, 12, 25)]

    assert _statuses(rows) == _all_pass_but(row_count=STATUS_FAIL)


def test_a_repeated_key_fails_uniqueness_even_when_the_count_is_right() -> None:
    rows = _rows()
    rows[1] = rows[0]

    assert _statuses(rows) == _all_pass_but(unique_key=STATUS_FAIL)


@pytest.mark.parametrize("blank", [None, 0])
def test_a_wholly_blank_day_fails_and_a_partly_blank_one_warns(blank) -> None:
    day = date(2026, 12, 25)
    whole = [(d, h, blank if d == day else v) for d, h, v in _rows()]
    part = [(d, h, blank if d == day and h == 0 else v) for d, h, v in _rows()]

    assert _statuses(whole) == _all_pass_but(not_null=STATUS_FAIL)
    assert _statuses(part) == _all_pass_but(not_null=STATUS_WARN)


def test_zero_is_a_value_unless_the_spec_says_otherwise() -> None:
    rows = [(d, h, 0) for d, h, _ in _rows()]

    assert _statuses(rows, replace(SPEC, zero_is_missing=False)) == _all_pass_but()


def test_old_data_fails_freshness_only() -> None:
    """The days that never came are reported once, not as missing rows too."""
    spec = replace(SPEC, max_age_days=2)

    assert _statuses(_rows(date(2026, 12, 26)), spec) == _all_pass_but()
    assert _statuses(_rows(date(2026, 12, 25)), spec) == _all_pass_but(
        freshness=STATUS_FAIL
    )


def test_blank_rows_published_ahead_do_not_look_fresh() -> None:
    """Hokkaido's area supply-demand file holds blank rows to the month's end."""
    ahead = [(date(2026, 12, d), h, None) for d in range(25, 32) for h in (0, 1)]
    rows = _rows(date(2026, 12, 24)) + ahead

    assert _statuses(rows) == _all_pass_but(freshness=STATUS_FAIL)


def test_a_day_still_being_filled_is_not_judged() -> None:
    rows = [*_rows(), (TODAY, 0, 100)]

    assert _statuses(rows) == _all_pass_but()


@pytest.mark.parametrize("status", [STATUS_WARN, STATUS_FAIL])
def test_a_custom_rule_reports_with_its_own_severity(status) -> None:
    rows = _rows()
    rows[0] = (*rows[0][:2], -5)
    spec = replace(SPEC, custom=(replace(SPEC.custom[0], status=status),))

    assert _statuses(rows, spec) == _all_pass_but(custom=status)


def test_checks_left_undefined_say_so() -> None:
    spec = replace(SPEC, value_columns=(), custom=(), rows_per_day=None)

    assert _statuses(_rows(), spec) == _all_pass_but(
        not_null=STATUS_SKIP, custom=STATUS_SKIP
    )


def test_an_empty_table_fails() -> None:
    statuses = _statuses([])

    assert statuses["row_count"] == STATUS_FAIL
    assert statuses["freshness"] == STATUS_FAIL


def test_columns_are_every_column_the_checks_read() -> None:
    spec = replace(SPEC, custom=(CustomCheck("x", pl.col("a") > pl.col("b")),))

    assert set(spec.columns) == {"target_date", "hour", "demand", "a", "b"}


def test_the_fill_in_template_runs_as_written() -> None:
    """A renamed field must not leave the template behind."""
    root = Path(__file__).resolve().parents[2]
    text = (root / "docs/templates/silver_checks.md").read_text(encoding="utf-8")
    code = text.split("```python\n")[1].split("```")[0]
    namespace: dict[str, object] = {}
    exec(compile(code, "silver_checks.md", "exec"), namespace)  # noqa: S102 -- our own doc

    (spec,) = namespace["silver_check_specs"]("all")  # type: ignore[operator]

    assert isinstance(spec, TableCheckSpec)
