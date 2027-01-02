"""Regression net for src/main.py's CLI surface.

Pins down the current argparse structure (25 subcommands, their defaults,
and the parser.error() validations that fire before any external system is
touched).
Intentionally does not exercise the dispatch bodies that call object storage/
Iceberg/DuckDB; no test runs those end to end yet (issue #120).
"""

from __future__ import annotations

import argparse
from pathlib import Path

import pytest

import main as main_module

# Resolved from this file, not imported from common.repo_paths: the defaults
# under test are built from that module, so reusing it would make the
# expected values agree with the code by construction.
REPO_ROOT = Path(__file__).resolve().parents[1]
SCHEMA_ROOT = REPO_ROOT / "configuration" / "iceberg" / "schema"

JEPX_BRONZE_SCHEMA_PATH = str(
    SCHEMA_ROOT / "bronze" / "jepx_spot_price" / "jepx_spot_price.csv"
)
OCCTO_BRONZE_SCHEMA_PATH = str(
    SCHEMA_ROOT
    / "bronze"
    / "occto_unit_generation_actuals"
    / "occto_unit_generation_actuals.csv"
)
JEPX_SILVER_SCHEMA_DIR = str(SCHEMA_ROOT / "silver" / "jepx_spot_price")
OCCTO_SILVER_SCHEMA_DIR = str(SCHEMA_ROOT / "silver" / "occto_unit_generation_actuals")
JEPX_GOLD_SCHEMA_DIR = str(SCHEMA_ROOT / "gold" / "jepx_spot_price")
POWER_USAGE_HOKURIKU_SILVER_SCHEMA_DIR = str(
    SCHEMA_ROOT / "silver" / "power_usage_hokuriku"
)


def _power_usage_commands(area: str) -> dict[str, tuple[list[str], dict[str, object]]]:
    """The three power_usage commands of a company added after Hokuriku.

    Same arguments and defaults as Hokuriku's, which are spelled out above.
    """
    return {
        f"scrape-power-usage-{area}": (
            [],
            {"bucket": "jp-power-grid-dev", "target_date": None, "to_date": None},
        ),
        f"ingest-power-usage-{area}-raw-to-bronze": (
            ["--target-date", "2026-08-16"],
            {
                "bucket": "jp-power-grid-dev",
                "object_key": None,
                "source_file_name": None,
                "target_date": "2026-08-16",
                "catalog": "dlh_basin",
                "allow_duplicate_source": False,
                "use_ingestion_log": False,
                "require_unprocessed": False,
            },
        ),
        f"ingest-power-usage-{area}-bronze-to-silver": (
            [],
            {
                "catalog": "dlh_basin",
                "schema_dir": str(SCHEMA_ROOT / "silver" / f"power_usage_{area}"),
                "target_date": None,
                "from_date": None,
                "to_date": None,
            },
        ),
    }


# command -> (minimal args needed to satisfy required=True fields, expected defaults)
EXPECTED_COMMANDS: dict[str, tuple[list[str], dict[str, object]]] = {
    "bootstrap-storage": ([], {"buckets": None}),
    "scrape-jepx": (
        [],
        {"bucket": "jp-power-grid-dev", "timestamp_ms": None, "fiscal_year": None},
    ),
    "ingest-jepx-raw-to-bronze": (
        [],
        {
            "bucket": "jp-power-grid-dev",
            "object_key": None,
            "source_file_name": None,
            "timestamp_ms": None,
            "catalog": "dlh_basin",
            "table": "bronze.jepx_spot_price",
            "schema_path": JEPX_BRONZE_SCHEMA_PATH,
            "allow_duplicate_source": False,
            "use_ingestion_log": False,
            "require_unprocessed": False,
        },
    ),
    "run-jepx-raw-pipeline": (
        [],
        {
            "bucket": "jp-power-grid-dev",
            "timestamp_ms": None,
            "catalog": "dlh_basin",
            "table": "bronze.jepx_spot_price",
            "schema_path": JEPX_BRONZE_SCHEMA_PATH,
            "allow_duplicate_source": False,
        },
    ),
    "run-jepx-orchestrator": (
        [],
        {
            "bucket": "jp-power-grid-dev",
            "timestamp_ms": None,
            "catalog": "dlh_basin",
            "bronze_table": "bronze.jepx_spot_price",
            "bronze_schema_path": JEPX_BRONZE_SCHEMA_PATH,
            "allow_duplicate_source": False,
            "bronze_location": None,
            "silver_schema_dir": JEPX_SILVER_SCHEMA_DIR,
            "silver_fiscal_year": None,
            "silver_all_fiscal_years": False,
            "gold_schema_dir": JEPX_GOLD_SCHEMA_DIR,
            "run_gold_step": False,
        },
    ),
    "ingest-occto-raw-to-bronze": (
        [],
        {
            "bucket": "jp-power-grid-dev",
            "object_key": None,
            "source_file_name": None,
            "target_date": None,
            "catalog": "dlh_basin",
            "table": "bronze.occto_unit_generation_actuals",
            "schema_path": OCCTO_BRONZE_SCHEMA_PATH,
            "allow_duplicate_source": False,
            "use_ingestion_log": False,
            "require_unprocessed": False,
        },
    ),
    "ingest-power-usage-hokuriku-raw-to-bronze": (
        ["--target-date", "2026-08-16"],
        {
            "bucket": "jp-power-grid-dev",
            "object_key": None,
            "source_file_name": None,
            "target_date": "2026-08-16",
            "catalog": "dlh_basin",
            "allow_duplicate_source": False,
            "use_ingestion_log": False,
            "require_unprocessed": False,
        },
    ),
    "ingest-supply-demand-actuals-raw-to-bronze-tohoku": (
        ["--object-key", "x", "--target-date", "2026-08-16"],
        {
            "bucket": "jp-power-grid-dev",
            "source_file_name": None,
            "catalog": "dlh_basin",
            "allow_duplicate_target_date": False,
        },
    ),
    "ingest-supply-demand-actuals-raw-to-bronze-chugoku": (
        ["--object-key", "x", "--target-date", "2026-08-16"],
        {
            "bucket": "jp-power-grid-dev",
            "source_file_name": None,
            "catalog": "dlh_basin",
            "allow_duplicate_target_date": False,
        },
    ),
    "ingest-supply-demand-actuals-raw-to-bronze-shikoku": (
        ["--object-key", "x", "--target-date", "2026-08-16"],
        {
            "bucket": "jp-power-grid-dev",
            "source_file_name": None,
            "catalog": "dlh_basin",
            "allow_duplicate_target_date": False,
        },
    ),
    "ingest-supply-demand-actuals-bronze-to-silver-tohoku": (
        [],
        {
            "catalog": "dlh_basin",
            "target_date": None,
            "from_date": None,
            "to_date": None,
        },
    ),
    "ingest-supply-demand-actuals-bronze-to-silver-chugoku": (
        [],
        {
            "catalog": "dlh_basin",
            "target_date": None,
            "from_date": None,
            "to_date": None,
        },
    ),
    "ingest-supply-demand-actuals-bronze-to-silver-shikoku": (
        [],
        {
            "catalog": "dlh_basin",
            "target_date": None,
            "from_date": None,
            "to_date": None,
        },
    ),
    "ingest-power-usage-hokuriku-bronze-to-silver": (
        [],
        {
            "catalog": "dlh_basin",
            "schema_dir": POWER_USAGE_HOKURIKU_SILVER_SCHEMA_DIR,
            "target_date": None,
            "from_date": None,
            "to_date": None,
        },
    ),
    "ingest-occto-bronze-to-silver": (
        [],
        {
            "catalog": "dlh_basin",
            "bronze_location": None,
            "schema_dir": OCCTO_SILVER_SCHEMA_DIR,
            "target_date": None,
            "from_date": None,
            "to_date": None,
        },
    ),
    "run-occto-orchestrator": (
        [],
        {
            "bucket": "jp-power-grid-dev",
            "target_date": None,
            "to_date": None,
            "catalog": "dlh_basin",
            "bronze_table": "bronze.occto_unit_generation_actuals",
            "bronze_schema_path": OCCTO_BRONZE_SCHEMA_PATH,
            "allow_duplicate_source": False,
            "bronze_location": None,
            "silver_schema_dir": OCCTO_SILVER_SCHEMA_DIR,
            "silver_from_date": None,
            "silver_to_date": None,
            "silver_all_dates": False,
        },
    ),
    "run-power-usage-orchestrator": (
        ["--area", "hokuriku"],
        {
            "area": "hokuriku",
            "bucket": "jp-power-grid-dev",
            "target_date": None,
            "to_date": None,
            "catalog": "dlh_basin",
            "allow_duplicate_source": False,
            "silver_from_date": None,
            "silver_to_date": None,
            "silver_all_dates": False,
        },
    ),
    "run-supply-demand-actuals-orchestrator": (
        ["--company", "tohoku"],
        {
            "company": "tohoku",
            "bucket": "jp-power-grid-dev",
            "target_date": None,
            "to_date": None,
            "catalog": "dlh_basin",
            "allow_duplicate_source": False,
            "silver_from_date": None,
            "silver_to_date": None,
            "silver_all_dates": False,
        },
    ),
    "scrape-occto": (
        [],
        {"bucket": "jp-power-grid-dev", "target_date": None, "to_date": None},
    ),
    "scrape-power-usage-hokuriku": (
        [],
        {"bucket": "jp-power-grid-dev", "target_date": None, "to_date": None},
    ),
    **_power_usage_commands("chubu"),
    **_power_usage_commands("okinawa"),
    **_power_usage_commands("chugoku"),
    **_power_usage_commands("kansai"),
    **_power_usage_commands("hokkaido"),
    **_power_usage_commands("tokyo"),
    "scrape-jma-forecast": (
        [],
        {"bucket": "jp-power-grid-dev"},
    ),
    "scrape-jma-xml": (
        [],
        {"bucket": "jp-power-grid-dev", "feed": "long", "run_log_catalog": None},
    ),
    "reconcile-jma-raw-log": (
        [],
        {"bucket": "jp-power-grid-dev"},
    ),
    "scrape-area-supply-demand": (
        ["--area", "tokyo"],
        {
            "area": "tokyo",
            "bucket": "jp-power-grid-dev",
            "from_month": None,
            "to_month": None,
        },
    ),
    "ingest-area-supply-demand-raw-to-bronze": (
        ["--area", "tokyo"],
        {
            "area": "tokyo",
            "bucket": "jp-power-grid-dev",
            "catalog": "dlh_basin",
            "object_key": None,
        },
    ),
    "ingest-area-supply-demand-bronze-to-silver": (
        ["--area", "tokyo"],
        {
            "area": "tokyo",
            "catalog": "dlh_basin",
            "from_date": None,
            "to_date": None,
        },
    ),
    "run-area-supply-demand-orchestrator": (
        ["--area", "tokyo"],
        {
            "area": "tokyo",
            "bucket": "jp-power-grid-dev",
            "from_month": None,
            "to_month": None,
            "catalog": "dlh_basin",
        },
    ),
    "run-hjks-orchestrator": (
        ["--list", "outages"],
        {"hjks_list": "outages", "bucket": "jp-power-grid-dev", "catalog": "dlh_basin"},
    ),
    "run-occto-area-demand-actuals-orchestrator": (
        [],
        {
            "bucket": "jp-power-grid-dev",
            "from_date": None,
            "to_date": None,
            "catalog": "dlh_basin",
        },
    ),
    "scrape-hjks-outages": (
        [],
        {"bucket": "jp-power-grid-dev"},
    ),
    "ingest-hjks-outages-raw-to-bronze": (
        [],
        {
            "bucket": "jp-power-grid-dev",
            "catalog": "dlh_basin",
            "object_key": None,
        },
    ),
    "ingest-hjks-outages-bronze-to-silver": (
        [],
        {"bucket": "jp-power-grid-dev", "catalog": "dlh_basin"},
    ),
    "scrape-hjks-units": (
        [],
        {"bucket": "jp-power-grid-dev"},
    ),
    "ingest-hjks-units-raw-to-bronze": (
        [],
        {
            "bucket": "jp-power-grid-dev",
            "catalog": "dlh_basin",
            "object_key": None,
        },
    ),
    "ingest-hjks-units-bronze-to-silver": (
        [],
        {"catalog": "dlh_basin"},
    ),
    "scrape-open-meteo-forecast-leads": ([], {"bucket": "jp-power-grid-dev"}),
    "ingest-open-meteo-forecast-leads-raw-to-bronze": (
        [],
        {"bucket": "jp-power-grid-dev", "catalog": "dlh_basin"},
    ),
    "run-jepx-price-forecast-orchestrator": (
        [],
        {"bucket": "jp-power-grid-dev", "catalog": "dlh_basin"},
    ),
    "scrape-occto-area-demand-actuals": (
        [],
        {"bucket": "jp-power-grid-dev", "from_date": None, "to_date": None},
    ),
    "ingest-occto-area-demand-actuals-raw-to-bronze": (
        [],
        {
            "bucket": "jp-power-grid-dev",
            "catalog": "dlh_basin",
            "object_key": None,
        },
    ),
    "ingest-occto-area-demand-actuals-bronze-to-silver": (
        [],
        {
            "catalog": "dlh_basin",
            "target_date": None,
            "from_date": None,
            "to_date": None,
        },
    ),
    "ingest-jma-forecast-raw-to-bronze": (
        [],
        {
            "bucket": "jp-power-grid-dev",
            "catalog": "dlh_basin",
            "object_key": None,
            "allow_duplicate_source": False,
        },
    ),
    "ingest-jma-forecast-bronze-to-silver": (
        [],
        {
            "catalog": "dlh_basin",
            "bronze_location": None,
            "schema_dir": str(SCHEMA_ROOT / "silver" / "jma_forecast"),
            "target_date": None,
            "from_date": None,
            "to_date": None,
        },
    ),
    "run-jma-orchestrator": (
        [],
        {
            "bucket": "jp-power-grid-dev",
            "catalog": "dlh_basin",
            "allow_duplicate_source": False,
            "from_raw": False,
            "bronze_location": None,
            "schema_dir": str(SCHEMA_ROOT / "silver" / "jma_forecast"),
            "target_date": None,
            "from_date": None,
            "to_date": None,
        },
    ),
    "scrape-supply-demand-actuals-tohoku": (
        [],
        {"bucket": "jp-power-grid-dev", "target_date": None},
    ),
    "scrape-supply-demand-actuals-chugoku": (
        [],
        {"bucket": "jp-power-grid-dev", "target_date": None},
    ),
    "scrape-supply-demand-actuals-shikoku": (
        [],
        {"bucket": "jp-power-grid-dev", "target_date": None},
    ),
    "provision-silver-tables": (
        [],
        {
            "catalog": "dlh_basin",
            "schema_dir": str(SCHEMA_ROOT / "silver"),
        },
    ),
    "evolve-silver-partition-spec": (
        [],
        {
            "catalog": "dlh_basin",
            "schema_dir": str(SCHEMA_ROOT / "silver"),
        },
    ),
    "expire-silver-snapshots": (
        [],
        {
            "catalog": "dlh_basin",
            "layer": "silver",
            "schema_dir": None,
            "bucket": "jp-power-grid-dev",
            "older_than_days": None,
            "delete": False,
        },
    ),
    "expire-snapshots": (
        ["--layer", "bronze"],
        {
            "catalog": "dlh_basin",
            "layer": "bronze",
            "schema_dir": None,
            "bucket": "jp-power-grid-dev",
            "older_than_days": None,
            "delete": False,
        },
    ),
    "backup-catalog": ([], {"catalog": "dlh_basin"}),
    "restore-catalog": (
        [],
        {"catalog": "dlh_basin", "source_key": None, "force": False},
    ),
    "verify-catalog": ([], {"catalog": "dlh_basin", "repair": False}),
    "provision-metadata-tables": (
        [],
        {
            "catalog": "dlh_basin",
            "schema_dir": str(SCHEMA_ROOT / "metadata"),
        },
    ),
    "ingest-jepx-bronze-to-silver": (
        [],
        {
            "catalog": "dlh_basin",
            "bronze_location": None,
            "schema_dir": JEPX_SILVER_SCHEMA_DIR,
            "fiscal_year": None,
        },
    ),
    "ingest-jepx-silver-to-gold": (
        [],
        {
            "catalog": "dlh_basin",
            "area_location": None,
            "base_location": None,
            "schema_dir": JEPX_GOLD_SCHEMA_DIR,
            "fiscal_year": None,
        },
    ),
    "check-jepx-gold": (
        [],
        {
            "daily_location": None,
            "profile_location": None,
            "area_spread_location": None,
            "max_age_days": 3,
        },
    ),
    "run-gold-orchestrator": (
        ["--dataset", "occto_area_demand"],
        {
            "catalog": "dlh_basin",
            "dataset": ["occto_area_demand"],
            "allow_shrink": False,
        },
    ),
    "check-silver": (
        [],
        {"catalog": "dlh_basin", "dataset": None, "area": None, "days": 7},
    ),
    "backfill-jepx": (
        ["--from-fiscal-year", "2005"],
        {
            "from_fiscal_year": 2005,
            "to_fiscal_year": None,
            "from_raw": False,
            "request_delay_seconds": 3.0,
            "bucket": "jp-power-grid-dev",
            "catalog": "dlh_basin",
            "bronze_table": "bronze.jepx_spot_price",
            "bronze_schema_path": JEPX_BRONZE_SCHEMA_PATH,
            "allow_duplicate_source": False,
            "bronze_location": None,
            "silver_schema_dir": JEPX_SILVER_SCHEMA_DIR,
        },
    ),
}


def _subparsers_action(parser: argparse.ArgumentParser) -> argparse._SubParsersAction:
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            return action
    raise AssertionError("no subparsers action registered on the top-level parser")


@pytest.fixture
def parser() -> argparse.ArgumentParser:
    return main_module.build_parser()


def test_registers_exactly_the_expected_command_set(
    parser: argparse.ArgumentParser,
) -> None:
    registered = set(_subparsers_action(parser).choices)
    assert registered == set(EXPECTED_COMMANDS)


@pytest.mark.parametrize("command", sorted(EXPECTED_COMMANDS))
def test_command_defaults(parser: argparse.ArgumentParser, command: str) -> None:
    minimal_args, expected_defaults = EXPECTED_COMMANDS[command]
    args = parser.parse_args([command, *minimal_args])
    for dest, expected_value in expected_defaults.items():
        assert getattr(args, dest) == expected_value, (
            f"{command}: unexpected default for --{dest.replace('_', '-')}"
        )


@pytest.mark.parametrize(
    "command",
    [
        "ingest-power-usage-hokuriku-raw-to-bronze",
        "ingest-supply-demand-actuals-raw-to-bronze-tohoku",
        "ingest-supply-demand-actuals-raw-to-bronze-chugoku",
        "ingest-supply-demand-actuals-raw-to-bronze-shikoku",
    ],
)
def test_required_target_date_is_enforced(
    parser: argparse.ArgumentParser, command: str
) -> None:
    minimal_args, _ = EXPECTED_COMMANDS[command]
    args_without_target_date = [
        a for a in minimal_args if a not in {"--target-date", "2026-08-16"}
    ]
    with pytest.raises(SystemExit):
        parser.parse_args([command, *args_without_target_date])


@pytest.mark.parametrize(
    "argv",
    [
        pytest.param(
            [
                "run-jepx-orchestrator",
                "--silver-all-fiscal-years",
                "--silver-fiscal-year",
                "2026",
            ],
            id="jepx-orchestrator-mutually-exclusive-silver-scope",
        ),
        pytest.param(
            [
                "run-occto-orchestrator",
                "--silver-all-dates",
                "--silver-from-date",
                "2026-08-01",
            ],
            id="occto-orchestrator-mutually-exclusive-silver-scope",
        ),
        pytest.param(
            ["run-occto-orchestrator", "--silver-to-date", "2026-12-01"],
            id="occto-orchestrator-silver-to-date-without-from-date",
        ),
        pytest.param(
            ["run-occto-orchestrator", "--target-date", "not-a-date"],
            id="occto-orchestrator-invalid-target-date",
        ),
        pytest.param(
            ["run-occto-orchestrator", "--to-date", "not-a-date"],
            id="occto-orchestrator-invalid-to-date",
        ),
        pytest.param(
            ["run-occto-orchestrator", "--silver-from-date", "not-a-date"],
            id="occto-orchestrator-invalid-silver-from-date",
        ),
        pytest.param(
            [
                "run-occto-orchestrator",
                "--silver-from-date",
                "2026-12-01",
                "--silver-to-date",
                "not-a-date",
            ],
            id="occto-orchestrator-invalid-silver-to-date",
        ),
        pytest.param(
            [
                "ingest-occto-raw-to-bronze",
                "--object-key",
                "x",
                "--target-date",
                "not-a-date",
            ],
            id="occto-bronze-invalid-target-date",
        ),
        pytest.param(
            [
                "ingest-power-usage-hokuriku-raw-to-bronze",
                "--target-date",
                "not-a-date",
            ],
            id="power-usage-hokuriku-bronze-invalid-target-date",
        ),
        pytest.param(
            [
                "backfill-jepx",
                "--from-fiscal-year",
                "2026",
                "--to-fiscal-year",
                "2005",
            ],
            id="backfill-jepx-reversed-fiscal-year-range",
        ),
        pytest.param(
            [
                "scrape-occto-area-demand-actuals",
                "--from-date",
                "2026-12-14",
                "--to-date",
                "2026-12-13",
            ],
            id="occto-area-demand-reversed-range",
        ),
        pytest.param(
            [
                "scrape-occto-area-demand-actuals",
                "--from-date",
                "2026-01-01",
                "--to-date",
                "2026-12-13",
            ],
            id="occto-area-demand-range-over-the-cap",
        ),
        pytest.param(
            ["scrape-occto-area-demand-actuals", "--to-date", "not-a-date"],
            id="occto-area-demand-invalid-to-date",
        ),
    ],
)
def test_dispatch_validation_exits_before_touching_external_systems(
    monkeypatch: pytest.MonkeyPatch, argv: list[str]
) -> None:
    """These parser.error() calls sit before the first
    ObjectStorageClient()/catalog call in main()'s dispatch body, so this
    exercises main() end-to-end without needing object storage/Iceberg --
    see docs/tasks/tasks.md section 8.2's unaddressed test gap.
    """
    monkeypatch.setattr("sys.argv", ["main.py", *argv])
    with pytest.raises(SystemExit):
        main_module.main()


def test_backfill_jepx_requires_a_starting_fiscal_year(
    parser: argparse.ArgumentParser,
) -> None:
    """Without a range the command has nothing to rebuild; there is no default."""
    with pytest.raises(SystemExit):
        parser.parse_args(["backfill-jepx"])


def test_backfill_jepx_accepts_a_single_fiscal_year(
    parser: argparse.ArgumentParser,
) -> None:
    """--to-fiscal-year is optional; omitting it rebuilds the one year given."""
    args = parser.parse_args(["backfill-jepx", "--from-fiscal-year", "2005"])

    assert args.from_fiscal_year == 2005
    assert args.to_fiscal_year is None


def _run_check_jepx_gold(
    monkeypatch: pytest.MonkeyPatch, parser: argparse.ArgumentParser, status: str
) -> None:
    from cli.commands import jepx
    from common.data_checks import QualityCheckResult

    monkeypatch.setattr(
        jepx,
        "run_jepx_gold_quality_check",
        lambda **_: [QualityCheckResult(name="x", status=status, detail="d")],
    )
    args = parser.parse_args(["check-jepx-gold"])
    jepx._handle_check_gold(args, parser)


def test_check_jepx_gold_exits_nonzero_when_a_check_fails(
    monkeypatch: pytest.MonkeyPatch, parser: argparse.ArgumentParser
) -> None:
    with pytest.raises(SystemExit) as excinfo:
        _run_check_jepx_gold(monkeypatch, parser, "fail")

    assert excinfo.value.code == 1


def test_check_jepx_gold_returns_normally_on_warnings_only(
    monkeypatch: pytest.MonkeyPatch, parser: argparse.ArgumentParser
) -> None:
    _run_check_jepx_gold(monkeypatch, parser, "warn")


def test_no_command_prints_usage_and_exits_2(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """It used to run bootstrap-storage, which creates buckets."""
    monkeypatch.setattr("sys.argv", ["main.py"])
    monkeypatch.setattr(
        main_module, "dispatch", lambda *_, **__: pytest.fail("a command was run")
    )

    with pytest.raises(SystemExit) as exit_info:
        main_module.main()

    assert exit_info.value.code == 2
    assert "usage:" in capsys.readouterr().err
