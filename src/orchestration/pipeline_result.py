"""Shared result type for orchestrated pipeline steps.

Extracted from pl_jepx_spot_price.py: it has nothing JEPX-specific in it, and
pl_occto_unit_generation_actuals.py needs the same shape rather than a copy.
"""

from __future__ import annotations

from collections.abc import Collection, Iterable
from dataclasses import dataclass, replace
from datetime import date, datetime, timedelta

from common.utils import get_now_utc, resolve_default_target_date

STATUS_SUCCESS = "success"
STATUS_SKIPPED = "skipped"
STATUS_FAILED = "failed"


@dataclass(frozen=True)
class PipelineStepResult:
    """Represents the status of a single orchestrated pipeline step.

    A step that moves rows also records how many it expected to move against
    how many it observed. Both JEPX backfill incidents ended in a step that
    logged success while silver went unwritten, so a step that cannot show
    those two numbers agreeing has no basis to call itself successful. Steps
    that move no rows (scraping) leave both counts unset.

    ``started_at`` / ``ended_at`` are stamped by the orchestrator around the
    call rather than set by the step itself, so a step that returns from
    several places does not have to remember to time each of them. They stay
    unset for a result nobody timed: the run log records that as null instead
    of a zero duration, which would read as an instant step.
    """

    name: str
    status: str
    detail: str
    expected_row_count: int | None = None
    actual_row_count: int | None = None
    started_at: datetime | None = None
    ended_at: datetime | None = None

    @property
    def duration_seconds(self) -> float | None:
        """Wall-clock seconds the step took, or None when it was not timed."""
        if self.started_at is None or self.ended_at is None:
            return None
        return (self.ended_at - self.started_at).total_seconds()


def stamp_step_timing(
    result: PipelineStepResult,
    *,
    started_at: datetime,
    ended_at: datetime | None = None,
) -> PipelineStepResult:
    """Return a copy of a step result carrying its wall-clock window.

    The caller notes ``started_at`` before invoking the step and lets this
    close the window, which keeps the timing at the call site even for the
    steps that return a tuple rather than a bare result.
    """
    return replace(result, started_at=started_at, ended_at=ended_at or get_now_utc())


def has_failed_step(results: Iterable[PipelineStepResult]) -> bool:
    """Report whether any step failed, so a caller can exit non-zero."""
    return any(result.status == STATUS_FAILED for result in results)


def verify_silver_row_counts(
    *,
    staged_row_count: int,
    expected_row_count: int,
    actual_row_count: int | None,
    target_description: str,
) -> tuple[str, str]:
    """Judge a bronze-to-silver run from its row counts.

    Returns the step's status and, when it failed, the reason. Both silver
    transforms stage rows, drop the ones that fail validation, and replace a
    window with what is left, so all three ways of quietly writing nothing
    look the same from the outside:

    - nothing was staged. Bronze held no row in scope, which means either a
      scope that was never ingested or a date column that stopped parsing --
      the scope filter discards unparseable dates before validation runs, so
      the run reports dropped=0/written=0 and leaves silver untouched. This is
      the shape both JEPX backfill incidents took.
    - every staged row failed validation. Nothing is written, so the target
      window keeps whatever an earlier run left there.
    - fewer (or more) rows reached the table than the staged rows account
      for, meaning rows went missing between the staging relation and the
      write.

    No case is carved out as a legitimate zero: an orchestrated run always
    builds silver over a scope it has just ingested, so bronze necessarily
    holds rows for it, and a standalone rebuild of a scope that was never
    ingested is a mistake worth surfacing rather than reporting as success.
    """
    if staged_row_count == 0:
        return (
            STATUS_FAILED,
            "no bronze rows reached the staging relation, so silver was not "
            "written; check the run's scope and that the date column still parses",
        )
    if expected_row_count == 0:
        return (
            STATUS_FAILED,
            f"all {staged_row_count} staged rows failed validation, so the "
            "target window still holds whatever an earlier run wrote",
        )
    if actual_row_count != expected_row_count:
        return (
            STATUS_FAILED,
            f"expected {expected_row_count} rows in {target_description} but "
            f"wrote {actual_row_count}",
        )
    return STATUS_SUCCESS, ""


def verify_silver_wrote_rows(
    rows_written: int, *, target_description: str
) -> tuple[str, str]:
    """Judge a silver step that rebuilds its whole table every run.

    Bronze only grows, so a rebuild that finds nothing means the transform
    dropped everything; the table keeps what an earlier run wrote.
    """
    if rows_written == 0:
        return STATUS_FAILED, f"no rows reached {target_description}"
    return STATUS_SUCCESS, ""


def verify_silver_is_fresh(
    newest_date: date | None,
    *,
    today: date,
    max_age_days: int,
    target_description: str,
) -> tuple[str, str]:
    """Judge silver by the newest date that holds a value, not by row counts.

    Some sources publish blank rows up to the end of the month, so the rows
    are all there from its first day and say nothing about whether values
    still arrive.
    """
    if newest_date is None:
        return STATUS_FAILED, f"no value in {target_description}"
    age = (today - newest_date).days
    if age > max_age_days:
        return (
            STATUS_FAILED,
            f"the newest value in {target_description} is from {newest_date}, "
            f"{age} days ago (limit {max_age_days})",
        )
    return STATUS_SUCCESS, ""


def verify_dates_reached_silver(
    *,
    required_dates: Collection[date],
    written_dates: Collection[date],
    target_description: str,
) -> tuple[str, str]:
    """Judge a silver step by day: every required day must have rows.

    A row count is a total over the whole range, so one day with no rows hides
    behind the others. The days that did arrive are already written.
    """
    missing = sorted(set(required_dates) - set(written_dates))
    if missing:
        days = ", ".join(day.isoformat() for day in missing)
        return STATUS_FAILED, f"no rows reached {target_description} for {days}"
    return STATUS_SUCCESS, ""


def newest_day_surely_published(now: datetime) -> date:
    """The day before yesterday, JST.

    For a source that leaves a day out of its file until it is published,
    rather than failing the request: yesterday may still be missing early in
    the day, and the next run covers it again.
    """
    return resolve_default_target_date(now) - timedelta(days=1)


def resolve_required_dates(
    *,
    from_date: date,
    to_date: date,
    silver_window: tuple[date | None, date | None],
    newest: date | None = None,
) -> list[date]:
    """The days a run fetched that its silver rebuild also covers.

    Only fetched days are required: a wider ``--silver-from-date`` range may
    span days that were never collected, and those are not a failure. Days
    after ``newest`` are left out too (see ``newest_day_surely_published``).
    """
    window_from, window_to = silver_window
    days = [
        from_date + timedelta(days=offset)
        for offset in range((to_date - from_date).days + 1)
    ]
    return [
        day
        for day in days
        if (window_from is None or window_from <= day)
        and (window_to is None or day <= window_to)
        and (newest is None or day <= newest)
    ]


def resolve_silver_target_date_window(
    *,
    silver_from_date: date | None,
    silver_to_date: date | None,
    silver_all_dates: bool,
    snapshot_from_date: date,
    snapshot_to_date: date,
) -> tuple[date | None, date | None]:
    """Decide which target_date range the silver step rebuilds.

    A run defaults to the range it just ingested. Rebuilding every date on
    every run scales with how much history the table holds rather than
    with the new data (the same problem JEPX's fiscal-year default
    avoids), so a full refresh has to be asked for explicitly.
    """
    if silver_all_dates:
        return None, None
    if silver_from_date is not None:
        return silver_from_date, silver_to_date or silver_from_date
    return snapshot_from_date, snapshot_to_date


def describe_silver_scope(from_date: date | None, to_date: date | None) -> str:
    """Name the dates a silver run covers, for logs and the run log."""
    if from_date is None:
        return "all dates"
    return f"target_date={from_date}..{to_date}"


def failed_step_result(name: str, error: BaseException) -> PipelineStepResult:
    """Describe a step that raised, so the run log records the failure.

    An orchestrator re-raises after recording this: the run log is the only
    durable record of a run, and a run that died on a network error must not
    be missing from it just because nothing returned.
    """
    return PipelineStepResult(
        name=name,
        status=STATUS_FAILED,
        detail=f"{type(error).__name__}: {error}",
    )
