"""``python -m analysis.jepx export`` and ``... report``.

``export`` reads the catalog and storage; ``report`` only reads the exported
file. Neither writes to the lake, which is why these are not src/main.py
commands: those back the catalog up after running.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence
from datetime import date, timedelta
from pathlib import Path

import polars as pl

from analysis.jepx.battery_report import run_battery
from analysis.jepx.drivers_report import DEFAULT_SPLIT, run_drivers
from analysis.jepx.forecast_areas import (
    SERIES,
    read_series,
    refuse_reserved_days,
    score_series,
    write_series,
)
from analysis.jepx.forecast_areas_report import run_forecast_areas
from analysis.jepx.forecast_weather import FIRST_TEST_YEAR, run_forecast_weather
from analysis.jepx.load import (
    export_outages,
    export_prices,
    export_supply,
    read_prices,
    read_supply,
)
from analysis.jepx.models_backtest import RUNS, run_model, write_run
from analysis.jepx.models_judgement import PLAN, run_judge_models
from analysis.jepx.models_report import run_compare_models
from analysis.jepx.outages_report import run_outages
from analysis.jepx.report import run_report
from analysis.jepx.short_windows import SAVED, run_window
from analysis.jepx.short_windows_judgement import (
    refuse_unseen_days,
    run_judge_windows,
)
from analysis.jepx.short_windows_report import run_compare_windows
from analysis.jepx.weather import (
    export_weather,
    read_weather,
)
from analysis.jepx.weather_leads import FIRST_DAY, export_weather_leads
from cli.defaults import default_catalog
from common.repo_paths import REPO_ROOT

DEFAULT_DATA = REPO_ROOT / "data" / "analysis" / "jepx" / "area_spread.parquet"
DEFAULT_SUPPLY = REPO_ROOT / "data" / "analysis" / "jepx" / "area_supply_demand.parquet"
DEFAULT_WEATHER = REPO_ROOT / "data" / "analysis" / "jepx" / "weather.parquet"
DEFAULT_LEADS = REPO_ROOT / "data" / "analysis" / "jepx" / "weather_leads.parquet"
DEFAULT_OUTAGES = REPO_ROOT / "data" / "analysis" / "jepx" / "outages.parquet"
DEFAULT_AREA_FORECASTS = REPO_ROOT / "data" / "analysis" / "jepx" / "area_forecast"
DEFAULT_MODEL_FORECASTS = REPO_ROOT / "data" / "analysis" / "jepx" / "model_forecast"
DEFAULT_OUT = REPO_ROOT / "docs" / "analysis" / "jepx" / "img"


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m analysis.jepx")
    commands = parser.add_subparsers(dest="command", required=True)
    export = commands.add_parser("export", help="copy the gold prices to Parquet")
    export.add_argument("--catalog", default=default_catalog())
    export.add_argument("--data", type=Path, default=DEFAULT_DATA)
    report = commands.add_parser("report", help="charts and tables from the export")
    report.add_argument("--data", type=Path, default=DEFAULT_DATA)
    report.add_argument("--out", type=Path, default=DEFAULT_OUT)
    report.add_argument("--until", type=date.fromisoformat, help="last delivery day")
    supply = commands.add_parser(
        "export-supply", help="copy the four areas' silver supply and demand"
    )
    supply.add_argument("--catalog", default=default_catalog())
    supply.add_argument("--supply", type=Path, default=DEFAULT_SUPPLY)
    weather = commands.add_parser(
        "export-weather", help="hourly weather per area from Open-Meteo.com (CC BY 4.0)"
    )
    weather.add_argument("--weather", type=Path, default=DEFAULT_WEATHER)
    weather.add_argument("--from", dest="start", type=date.fromisoformat)
    weather.add_argument(
        "--until",
        type=date.fromisoformat,
        help="last day (default: 7 days ago; the archive lags a few days)",
    )
    leads = commands.add_parser(
        "export-weather-leads",
        help="forecasts issued 2 to 7 days ahead, from Open-Meteo.com (CC BY 4.0)",
    )
    leads.add_argument("--leads", type=Path, default=DEFAULT_LEADS)
    leads.add_argument(
        "--from", dest="start", type=date.fromisoformat, default=FIRST_DAY
    )
    leads.add_argument("--until", type=date.fromisoformat, required=True)
    ahead = commands.add_parser(
        "forecast-weather", help="stage 4b: the week ahead with weather forecasts"
    )
    ahead.add_argument("--data", type=Path, default=DEFAULT_DATA)
    ahead.add_argument("--leads", type=Path, default=DEFAULT_LEADS)
    ahead.add_argument("--until", type=date.fromisoformat, help="last delivery day")
    backtest = commands.add_parser(
        "backtest-areas", help="stage 6: forecast each area price and save the scores"
    )
    backtest.add_argument("--data", type=Path, default=DEFAULT_DATA)
    backtest.add_argument("--leads", type=Path, default=DEFAULT_LEADS)
    backtest.add_argument("--forecasts", type=Path, default=DEFAULT_AREA_FORECASTS)
    backtest.add_argument("--series", nargs="+", choices=SERIES, default=SERIES)
    backtest.add_argument(
        "--score-reserved-days",
        action="store_true",
        help="allow --until past 2026-12-05, the days kept for the final judgement",
    )
    backtest.add_argument(
        "--until", type=date.fromisoformat, required=True, help="last delivery day"
    )
    areas = commands.add_parser(
        "forecast-areas", help="stage 6: tables and charts from backtest-areas"
    )
    areas.add_argument("--forecasts", type=Path, default=DEFAULT_AREA_FORECASTS)
    areas.add_argument("--out", type=Path, default=DEFAULT_OUT)
    areas.add_argument(
        "--until", type=date.fromisoformat, required=True, help="last delivery day"
    )
    battery = commands.add_parser(
        "battery", help="stage 7: what the forecasts would earn with a battery"
    )
    battery.add_argument("--data", type=Path, default=DEFAULT_DATA)
    battery.add_argument("--forecasts", type=Path, default=DEFAULT_AREA_FORECASTS)
    battery.add_argument("--out", type=Path, default=DEFAULT_OUT)
    battery.add_argument(
        "--score-reserved-days", action="store_true", help="as for backtest-areas"
    )
    battery.add_argument(
        "--until", type=date.fromisoformat, required=True, help="last delivery day"
    )
    models = commands.add_parser(
        "backtest-models", help="stage 8: run the compared models and save the scores"
    )
    models.add_argument("--data", type=Path, default=DEFAULT_DATA)
    models.add_argument("--leads", type=Path, default=DEFAULT_LEADS)
    models.add_argument("--forecasts", type=Path, default=DEFAULT_MODEL_FORECASTS)
    models.add_argument("--models", nargs="+", choices=RUNS, default=RUNS)
    models.add_argument(
        "--first-year",
        type=int,
        default=FIRST_TEST_YEAR,
        help="first fiscal year to judge (default: %(default)s)",
    )
    models.add_argument(
        "--score-reserved-days",
        action="store_true",
        help="allow --until past 2026-12-05, the days kept for the final judgement",
    )
    models.add_argument(
        "--until", type=date.fromisoformat, required=True, help="last delivery day"
    )
    compared = commands.add_parser(
        "compare-models", help="stage 8: average, judge and chart backtest-models"
    )
    compared.add_argument("--forecasts", type=Path, default=DEFAULT_MODEL_FORECASTS)
    compared.add_argument("--out", type=Path, default=DEFAULT_OUT)
    compared.add_argument(
        "--until", type=date.fromisoformat, required=True, help="last delivery day"
    )
    judged = commands.add_parser(
        "judge-models",
        help="stage 8: the one check on the days kept unseen, on or after 2027-04-01; "
        f"needs backtest-models --until {PLAN.reserved[1]} --score-reserved-days",
    )
    judged.add_argument("--forecasts", type=Path, default=DEFAULT_MODEL_FORECASTS)
    windows = commands.add_parser(
        "backtest-windows", help="stage 10: LASSO learned every day on recent days"
    )
    windows.add_argument("--data", type=Path, default=DEFAULT_DATA)
    windows.add_argument("--leads", type=Path, default=DEFAULT_LEADS)
    windows.add_argument("--forecasts", type=Path, default=DEFAULT_MODEL_FORECASTS)
    windows.add_argument(
        "--windows", nargs="+", choices=tuple(SAVED), default=tuple(SAVED)
    )
    added = commands.add_parser(
        "compare-windows",
        help="stage 10: what they add to the average; after backtest-models",
    )
    added.add_argument("--forecasts", type=Path, default=DEFAULT_MODEL_FORECASTS)
    added.add_argument("--out", type=Path, default=DEFAULT_OUT)
    daily = commands.add_parser(
        "judge-windows",
        help="stage 10: the one check of the daily LASSO, after judge-models; "
        f"needs backtest-windows --until {PLAN.reserved[1]}",
    )
    daily.add_argument("--forecasts", type=Path, default=DEFAULT_MODEL_FORECASTS)
    for command in (windows, added):
        command.add_argument(
            "--until", type=date.fromisoformat, required=True, help="last delivery day"
        )
    drivers = commands.add_parser("drivers", help="stage 3: what moves the price")
    drivers.add_argument("--data", type=Path, default=DEFAULT_DATA)
    drivers.add_argument("--supply", type=Path, default=DEFAULT_SUPPLY)
    drivers.add_argument("--out", type=Path, default=DEFAULT_OUT)
    drivers.add_argument("--until", type=date.fromisoformat, help="last delivery day")
    drivers.add_argument("--weather", type=Path, default=DEFAULT_WEATHER)
    drivers.add_argument("--split", type=date.fromisoformat, default=DEFAULT_SPLIT)
    outage_rows = commands.add_parser(
        "export-outages", help="copy the gold daily outages to Parquet"
    )
    outage_rows.add_argument("--catalog", default=default_catalog())
    outage_rows.add_argument("--outages", type=Path, default=DEFAULT_OUTAGES)
    outages = commands.add_parser("outages", help="stage 5: do outages move the price")
    outages.add_argument("--data", type=Path, default=DEFAULT_DATA)
    outages.add_argument("--outages", type=Path, default=DEFAULT_OUTAGES)
    outages.add_argument("--weather", type=Path, default=DEFAULT_WEATHER)
    outages.add_argument("--out", type=Path, default=DEFAULT_OUT)
    outages.add_argument(
        "--until", type=date.fromisoformat, required=True, help="last delivery day"
    )
    return parser


def _export_from_catalog(args: argparse.Namespace) -> None:
    if args.command == "export":
        path, rows = args.data, export_prices(args.catalog, args.data)
    elif args.command == "export-supply":
        path, rows = args.supply, export_supply(args.catalog, args.supply)
    else:
        path, rows = args.outages, export_outages(args.catalog, args.outages)
    print(f"wrote {rows} rows to {path}")


def _forecast_areas(args: argparse.Namespace) -> None:
    if args.command == "forecast-areas":
        frames = read_series(args.forecasts, SERIES, args.until)
        print(run_forecast_areas(frames, args.out))
        return
    refuse_reserved_days(args.until, allowed=args.score_reserved_days)
    if args.command == "battery":
        frames = read_series(args.forecasts, SERIES, args.until)
        print(run_battery(read_prices(args.data, args.until), frames, args.out))
        return
    prices, leads = read_prices(args.data, args.until), read_weather(args.leads)
    for series in args.series:
        scores = score_series(prices, leads, series)
        path = write_series(scores, args.forecasts, series, args.until)
        print(f"wrote {scores.height} rows to {path}", flush=True)


def _models(args: argparse.Namespace) -> None:
    if args.command == "compare-models":
        print(run_compare_models(args.forecasts, args.until, args.out))
        return
    if args.command == "judge-models":
        print(run_judge_models(args.forecasts))
        return
    refuse_reserved_days(args.until, allowed=args.score_reserved_days)
    prices, leads = read_prices(args.data, args.until), read_weather(args.leads)
    for name in args.models:
        frame, details = run_model(name, prices, leads, args.first_year)
        path = write_run(frame, details, args.forecasts, name, args.until)
        print(f"wrote {frame.height} rows to {path}", flush=True)


def _windows(args: argparse.Namespace) -> None:
    if args.command == "judge-windows":
        print(run_judge_windows(args.forecasts))
        return
    refuse_unseen_days(args.until, for_the_check=args.command == "backtest-windows")
    if args.command == "compare-windows":
        print(run_compare_windows(args.forecasts, args.until, args.out))
        return
    prices, leads = read_prices(args.data, args.until), read_weather(args.leads)
    for name in args.windows:
        frame, details = run_window(name, prices, leads)
        path = write_run(frame, details, args.forecasts, name, args.until)
        print(f"wrote {frame.height} rows to {path}", flush=True)


def main(argv: Sequence[str] | None = None) -> None:
    args = _parser().parse_args(argv)
    if args.command in ("export", "export-supply", "export-outages"):
        _export_from_catalog(args)
        return
    if args.command == "outages":
        print(
            run_outages(
                read_prices(args.data, args.until),
                pl.read_parquet(args.outages),
                read_weather(args.weather),
                args.out,
                until=args.until,
            )
        )
        return
    if args.command == "export-weather":
        start = args.start or date(2024, 1, 1)
        until = args.until or date.today() - timedelta(days=7)
        rows = export_weather(args.weather, start, until)
        print(f"wrote {rows} rows to {args.weather}")
        return
    if args.command == "export-weather-leads":
        rows = export_weather_leads(
            args.leads, args.leads.with_suffix(""), args.start, args.until
        )
        print(f"wrote {rows} rows to {args.leads}")
        return
    if args.command == "forecast-weather":
        prices = read_prices(args.data, args.until)
        print(run_forecast_weather(prices, read_weather(args.leads)))
        return
    if args.command in ("backtest-areas", "forecast-areas", "battery"):
        _forecast_areas(args)
        return
    if args.command in ("backtest-models", "compare-models", "judge-models"):
        _models(args)
        return
    if args.command in ("backtest-windows", "compare-windows", "judge-windows"):
        _windows(args)
        return
    if args.command == "drivers":
        print(
            run_drivers(
                read_prices(args.data, args.until),
                read_supply(args.supply, args.until),
                args.out,
                args.split,
                read_weather(args.weather) if args.weather.exists() else None,
            )
        )
        return
    print(run_report(read_prices(args.data, args.until), args.out))


if __name__ == "__main__":
    main()
