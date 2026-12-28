"""``check-silver``: the five basic data checks over silver, in one command.

Read-only. A dataset joins by exporting ``silver_check_specs(area)`` and
``DEFAULT_CHECK_AREAS`` from its own folder and getting a row in ``DATASETS``
(docs/templates/silver_checks.md).
"""

from __future__ import annotations

import argparse
from collections.abc import Callable
from dataclasses import dataclass
from datetime import date, timedelta

import polars as pl
from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.expressions import GreaterThanOrEqual

from cli.args import add_catalog_arg
from cli.registry import CommandSpec
from common.data_checks import (
    CHECK_CUSTOM,
    CHECK_FRESHNESS,
    CHECK_NOT_NULL,
    CHECK_ROW_COUNT,
    CHECK_UNIQUE_KEY,
    STATUS_FAIL,
    STATUS_PASS,
    STATUS_SKIP,
    STATUS_WARN,
    QualityCheckResult,
    TableCheckSpec,
    has_failures,
    run_table_checks,
)
from common.iceberg.catalog import get_catalog
from common.iceberg_window_write import column_bound
from common.timezones import JST
from common.utils import get_now_utc
from pipeline.area_supply_demand import silver_checks_area_supply_demand
from pipeline.power_usage import silver_checks_power_usage

DEFAULT_DAYS = 7

# The names docs/templates/pipeline.md section 5.2 uses.
LABELS = {
    CHECK_ROW_COUNT: "件数",
    CHECK_UNIQUE_KEY: "主キーの一意性",
    CHECK_NOT_NULL: "必須列の NULL",
    CHECK_FRESHNESS: "鮮度",
    CHECK_CUSTOM: "データ固有",
}
MARKS = {
    STATUS_PASS: "OK  ",
    STATUS_WARN: "注意",
    STATUS_FAIL: "NG  ",
    STATUS_SKIP: "--  ",
}


@dataclass(frozen=True)
class CheckedDataset:
    """One dataset's areas and how to get an area's specs."""

    default_areas: tuple[str, ...]
    specs: Callable[[str], tuple[TableCheckSpec, ...]]


DATASETS: dict[str, CheckedDataset] = {
    "power_usage": CheckedDataset(
        silver_checks_power_usage.DEFAULT_CHECK_AREAS,
        silver_checks_power_usage.silver_check_specs,
    ),
    "area_supply_demand": CheckedDataset(
        silver_checks_area_supply_demand.DEFAULT_CHECK_AREAS,
        silver_checks_area_supply_demand.silver_check_specs,
    ),
}


def _at_least_one(value: str) -> int:
    days = int(value)
    if days < 1:
        raise argparse.ArgumentTypeError(f"must be at least 1, got {days}")
    return days


def check_table(
    catalog: Catalog, spec: TableCheckSpec, *, days: int, today: date
) -> list[QualityCheckResult]:
    """Read one table's recent rows and run the five checks over them.

    The window reaches back past the freshness limit, so a table that is just
    old enough to pass still has days to judge.
    """
    from_date = today - timedelta(days=spec.max_age_days + days)
    try:
        table = catalog.load_table(spec.table)
    except NoSuchTableError:
        return [QualityCheckResult(CHECK_ROW_COUNT, STATUS_FAIL, "テーブルがない")]
    frame = pl.from_arrow(
        table.scan(
            row_filter=column_bound(spec.date_column, GreaterThanOrEqual, from_date),
            selected_fields=spec.columns,
        ).to_arrow()
    )
    assert isinstance(frame, pl.DataFrame)  # noqa: S101 -- an Arrow table, not a column
    return run_table_checks(frame, spec, from_date=from_date, today=today)


def _configure(parser: argparse.ArgumentParser) -> None:
    add_catalog_arg(parser)
    parser.add_argument(
        "--dataset", choices=sorted(DATASETS), help="Check one dataset (default: all)"
    )
    parser.add_argument(
        "--area",
        help="Check one area of --dataset (default: the ones loaded every day)",
    )
    parser.add_argument(
        "--days",
        type=_at_least_one,
        default=DEFAULT_DAYS,
        help="How many days to check, on top of the table's freshness limit"
        f" (default: {DEFAULT_DAYS})",
    )


def _resolve_specs(
    args: argparse.Namespace, parser: argparse.ArgumentParser
) -> list[TableCheckSpec]:
    if args.area and not args.dataset:
        parser.error("--area needs --dataset")
    names = [args.dataset] if args.dataset else list(DATASETS)
    specs: list[TableCheckSpec] = []
    for name in names:
        dataset = DATASETS[name]
        for area in [args.area] if args.area else dataset.default_areas:
            try:
                specs.extend(dataset.specs(area))
            except KeyError:
                parser.error(f"Unknown area of {name}: {area}")
    return specs


def _handle(args: argparse.Namespace, parser: argparse.ArgumentParser) -> None:
    specs = _resolve_specs(args, parser)
    today = get_now_utc().astimezone(JST).date()
    catalog = get_catalog(args.catalog)
    failed: list[str] = []
    warned: list[str] = []
    for spec in specs:
        results = check_table(catalog, spec, days=args.days, today=today)
        print(f"\n{spec.table}")
        for result in results:
            print(f"  {MARKS[result.status]} {LABELS[result.name]}: {result.detail}")
        if has_failures(results):
            failed.append(spec.table)
        elif any(result.status == STATUS_WARN for result in results):
            warned.append(spec.table)

    print(f"\n{len(specs)} テーブル中 NG {len(failed)}、注意 {len(warned)}")
    for table in failed:
        print(f"  NG   {table}")
    for table in warned:
        print(f"  注意 {table}")
    # Exit non-zero so a scheduler or shell sees it; warnings do not count.
    if failed:
        raise SystemExit(1)


COMMANDS = [
    CommandSpec(
        name="check-silver",
        help="Run the five basic data checks (row count, unique key, missing"
        " values, freshness, dataset rules) over silver tables (read-only)",
        configure=_configure,
        handler=_handle,
        backs_up_catalog=False,
    ),
]
