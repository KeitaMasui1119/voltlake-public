"""The five basic data checks, run over one table in one call.

A dataset fills in a ``TableCheckSpec`` (which columns, how many rows a day,
how old is too old) and ``run_table_checks`` answers all five items of
docs/templates/pipeline.md section 5.2: row count, key uniqueness, missing
values, freshness, and whatever is particular to the dataset. It always
returns five results, so a check nobody defined shows as ``skip`` instead of
being absent. How to fill one in: docs/templates/silver_checks.md.

The checks only read, and each returns a result rather than raising, so one
run reports every problem instead of stopping at the first.
"""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import date, timedelta

import polars as pl

STATUS_PASS = "pass"  # noqa: S105 -- a check status, not a credential
STATUS_WARN = "warn"
STATUS_FAIL = "fail"
STATUS_SKIP = "skip"

CHECK_ROW_COUNT = "row_count"
CHECK_UNIQUE_KEY = "unique_key"
CHECK_NOT_NULL = "not_null"
CHECK_FRESHNESS = "freshness"
CHECK_CUSTOM = "custom"
CHECK_NAMES = (
    CHECK_ROW_COUNT,
    CHECK_UNIQUE_KEY,
    CHECK_NOT_NULL,
    CHECK_FRESHNESS,
    CHECK_CUSTOM,
)

# How many days a message names before it only counts the rest.
_MAX_DAYS_NAMED = 5


@dataclass(frozen=True)
class QualityCheckResult:
    """Outcome of one quality check.

    ``fail`` means the data is wrong; ``warn`` means it is unusual but can be
    real; ``skip`` means the check is not defined or had nothing to judge.
    """

    name: str
    status: str
    detail: str
    expected: int | None = None
    actual: int | None = None


@dataclass(frozen=True)
class CustomCheck:
    """A dataset's own rule: rows for which ``bad_rows`` is true break it."""

    description: str
    bad_rows: pl.Expr
    status: str = STATUS_WARN


@dataclass(frozen=True)
class TableCheckSpec:
    """What the five checks need to know about one table."""

    table: str
    date_column: str
    key_columns: tuple[str, ...]
    # Rows a complete day has. None: at least one.
    rows_per_day: int | None
    # Fail when the newest day with a value is older than this (JST days).
    max_age_days: int
    # Columns that must hold a value. Empty: missing values are not checked,
    # and any row counts as a value for freshness.
    value_columns: tuple[str, ...] = ()
    # Treat 0 as missing too, for a value that is never really zero.
    zero_is_missing: bool = False
    # Days younger than this may still be incomplete, so row counts and
    # missing values are not judged for them. 1: yesterday must be complete.
    settled_after_days: int = 1
    custom: tuple[CustomCheck, ...] = ()

    @property
    def columns(self) -> tuple[str, ...]:
        """Every column the checks read, so a scan can leave out the rest."""
        custom = [c for check in self.custom for c in check.bad_rows.meta.root_names()]
        return tuple(
            dict.fromkeys(
                [self.date_column, *self.key_columns, *self.value_columns, *custom]
            )
        )


def _has_value(spec: TableCheckSpec, column: str) -> pl.Expr:
    present = pl.col(column).is_not_null()
    if spec.zero_is_missing:
        present = present & (pl.col(column) != 0)
    return present.fill_null(value=False)


def _newest_value_date(frame: pl.DataFrame, spec: TableCheckSpec) -> date | None:
    """The newest day with a value.

    Not the newest row: some sources publish blank rows up to the month's end.
    """
    if spec.value_columns:
        frame = frame.filter(
            pl.any_horizontal(_has_value(spec, c) for c in spec.value_columns)
        )
    return max(frame[spec.date_column].to_list(), default=None)


def _name_days(days: Iterable[str]) -> str:
    named = list(days)
    text = ", ".join(named[:_MAX_DAYS_NAMED])
    rest = len(named) - _MAX_DAYS_NAMED
    return f"{text} ほか {rest} 件" if rest > 0 else text


def _check_row_count(
    frame: pl.DataFrame, spec: TableCheckSpec, days: list[date]
) -> QualityCheckResult:
    if frame.is_empty():
        return QualityCheckResult(CHECK_ROW_COUNT, STATUS_FAIL, "対象の期間に行がない")
    if not days:
        return QualityCheckResult(
            CHECK_ROW_COUNT, STATUS_SKIP, "判定できる日がまだない"
        )
    counts = dict(frame.group_by(spec.date_column).len().iter_rows())
    wrong = [
        f"{day} ({counts.get(day, 0)} 行)"
        for day in days
        if (
            counts.get(day, 0) == 0
            if spec.rows_per_day is None
            else counts.get(day, 0) != spec.rows_per_day
        )
    ]
    want = "1 行以上" if spec.rows_per_day is None else f"1 日 {spec.rows_per_day} 行"
    if wrong:
        return QualityCheckResult(
            CHECK_ROW_COUNT, STATUS_FAIL, f"{want}でない日: {_name_days(wrong)}"
        )
    return QualityCheckResult(
        CHECK_ROW_COUNT, STATUS_PASS, f"{days[0]}..{days[-1]} の全日が{want}"
    )


def _check_unique_key(frame: pl.DataFrame, spec: TableCheckSpec) -> QualityCheckResult:
    duplicates = frame.height - frame.select(spec.key_columns).n_unique()
    key = " × ".join(spec.key_columns)
    if duplicates:
        return QualityCheckResult(
            CHECK_UNIQUE_KEY, STATUS_FAIL, f"{key} の重複が {duplicates} 行"
        )
    return QualityCheckResult(CHECK_UNIQUE_KEY, STATUS_PASS, f"{key} に重複なし")


def _check_not_null(
    frame: pl.DataFrame, spec: TableCheckSpec, days: list[date]
) -> QualityCheckResult:
    """A day with no value at all fails; one with gaps only warns."""
    if not spec.value_columns:
        return QualityCheckResult(CHECK_NOT_NULL, STATUS_SKIP, "値の列の指定なし")
    settled = frame.filter(pl.col(spec.date_column).is_in(days))
    if settled.is_empty():
        return QualityCheckResult(CHECK_NOT_NULL, STATUS_SKIP, "判定できる日がまだない")
    filled = (
        settled.group_by(spec.date_column)
        .agg(
            pl.len().alias("__rows"),
            *(_has_value(spec, c).sum().alias(c) for c in spec.value_columns),
        )
        .sort(spec.date_column)
    )
    empty: list[str] = []
    partial: list[str] = []
    for row in filled.iter_rows(named=True):
        for column in spec.value_columns:
            where = f"{row[spec.date_column]} の {column}"
            if row[column] == 0:
                empty.append(where)
            elif row[column] < row["__rows"]:
                partial.append(f"{where} ({row[column]}/{row['__rows']})")
    parts = []
    if empty:
        parts.append(f"1 日まるごと空: {_name_days(empty)}")
    if partial:
        parts.append(f"一部が空: {_name_days(partial)}")
    if not parts:
        return QualityCheckResult(
            CHECK_NOT_NULL, STATUS_PASS, f"{', '.join(spec.value_columns)} に空なし"
        )
    return QualityCheckResult(
        CHECK_NOT_NULL, STATUS_FAIL if empty else STATUS_WARN, "。".join(parts)
    )


def _check_freshness(
    newest: date | None, spec: TableCheckSpec, today: date
) -> QualityCheckResult:
    if newest is None:
        return QualityCheckResult(
            CHECK_FRESHNESS, STATUS_FAIL, "対象の期間に値のある日がない"
        )
    age = (today - newest).days
    return QualityCheckResult(
        CHECK_FRESHNESS,
        STATUS_PASS if age <= spec.max_age_days else STATUS_FAIL,
        f"値のある最新日 {newest}({age} 日前、上限 {spec.max_age_days} 日)",
        expected=spec.max_age_days,
        actual=age,
    )


def _check_custom(frame: pl.DataFrame, spec: TableCheckSpec) -> QualityCheckResult:
    if not spec.custom:
        return QualityCheckResult(CHECK_CUSTOM, STATUS_SKIP, "定義なし")
    broken = [
        (check, count)
        for check in spec.custom
        if (count := frame.filter(check.bad_rows).height)
    ]
    if not broken:
        names = "、".join(check.description for check in spec.custom)
        return QualityCheckResult(CHECK_CUSTOM, STATUS_PASS, f"違反なし: {names}")
    failed = any(check.status == STATUS_FAIL for check, _ in broken)
    return QualityCheckResult(
        CHECK_CUSTOM,
        STATUS_FAIL if failed else STATUS_WARN,
        "。".join(f"{check.description}: 違反 {count} 行" for check, count in broken),
    )


def run_table_checks(
    frame: pl.DataFrame, spec: TableCheckSpec, *, from_date: date, today: date
) -> list[QualityCheckResult]:
    """Run the five checks over ``frame``, the table's rows since ``from_date``.

    Row counts and missing values are judged for every day up to the newest
    one with a value, so a missing day in between is seen. Days after it are
    freshness's to report, once.
    """
    newest = _newest_value_date(frame, spec)
    settled = today - timedelta(days=spec.settled_after_days)
    last = settled if newest is None else min(newest, settled)
    days = [from_date + timedelta(days=n) for n in range((last - from_date).days + 1)]
    return [
        _check_row_count(frame, spec, days),
        _check_unique_key(frame, spec),
        _check_not_null(frame, spec, days),
        _check_freshness(newest, spec, today),
        _check_custom(frame, spec),
    ]


def has_failures(results: Iterable[QualityCheckResult]) -> bool:
    """Whether any result is a ``fail`` (warnings do not count)."""
    return any(result.status == STATUS_FAIL for result in results)
