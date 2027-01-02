"""``python -m analysis.epf download``, ``... backtest`` and ``... report``.

Reads only the open benchmark. It never opens the catalog or object storage.
"""

from __future__ import annotations

import argparse
import logging
from collections.abc import Sequence
from pathlib import Path

from analysis.epf.backtest import run_market, write_run
from analysis.epf.data import MARKETS, download, read_market
from analysis.epf.report import run_report
from common.repo_paths import REPO_ROOT

DEFAULT_DATA = REPO_ROOT / "data" / "analysis" / "epf"
DEFAULT_RUNS = DEFAULT_DATA / "runs"
DEFAULT_OUT = REPO_ROOT / "docs" / "analysis" / "epf" / "img"


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="python -m analysis.epf")
    commands = parser.add_subparsers(dest="command", required=True)
    fetch = commands.add_parser("download", help="get the five markets' files once")
    fetch.add_argument("--data", type=Path, default=DEFAULT_DATA)
    backtest = commands.add_parser(
        "backtest", help="forecast the last two years; needs LightGBM"
    )
    backtest.add_argument("--data", type=Path, default=DEFAULT_DATA)
    backtest.add_argument("--runs", type=Path, default=DEFAULT_RUNS)
    backtest.add_argument(
        "--markets", nargs="+", choices=tuple(MARKETS), default=tuple(MARKETS)
    )
    report = commands.add_parser("report", help="tables, answers and charts")
    report.add_argument("--runs", type=Path, default=DEFAULT_RUNS)
    report.add_argument("--out", type=Path, default=DEFAULT_OUT)
    return parser


def main(argv: Sequence[str] | None = None) -> None:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    args = _parser().parse_args(argv)
    if args.command == "download":
        download(args.data)
    elif args.command == "backtest":
        for name in args.markets:
            frame, details = run_market(read_market(args.data, name))
            print(f"saved {write_run(frame, details, args.runs, name)}")
    else:
        print(run_report(args.runs, args.out))


if __name__ == "__main__":
    main()
