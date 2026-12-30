"""Command registry: builds/dispatches the top-level argparse parser from a
list of CommandSpec definitions contributed by src/cli/commands/*.
"""

from __future__ import annotations

import argparse
import logging
from collections.abc import Callable
from dataclasses import dataclass

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class CommandSpec:
    """One subcommand: its name/help text, argument wiring, and dispatch body.

    handler takes the top-level parser (not the subparser) so it can call
    parser.error() the same way the pre-extraction main() did -- every
    parser.error() call in this codebase prints the full top-level usage
    listing all commands, not just the matched subcommand's usage. That is
    pre-existing behavior this refactor intentionally preserves.

    backs_up_catalog: whether a successful run is followed by a backup of the
    --catalog it used (see cli/catalog_backup_hook.py). Only commands that
    restore or inspect the catalog opt out.
    """

    name: str
    help: str
    configure: Callable[[argparse.ArgumentParser], None]
    handler: Callable[[argparse.Namespace, argparse.ArgumentParser], None]
    backs_up_catalog: bool = True


def build_parser(commands: list[CommandSpec]) -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Data platform orchestrator")
    subparsers = parser.add_subparsers(dest="command", required=True)
    for spec in commands:
        sub = subparsers.add_parser(spec.name, help=spec.help)
        spec.configure(sub)
    return parser


def dispatch(
    commands: list[CommandSpec],
    args: argparse.Namespace,
    parser: argparse.ArgumentParser,
    *,
    after_success: Callable[[CommandSpec, argparse.Namespace], None] | None = None,
    after_failure: Callable[[CommandSpec, argparse.Namespace], None] | None = None,
) -> None:
    """Run the matching handler, then after_success if it returned.

    after_failure runs when it raised an Exception or was interrupted
    (KeyboardInterrupt), and the original error is re-raised afterwards whatever
    after_failure does. SystemExit is left out: parser.error() raises it before
    anything is written. Neither hook may hide why the command failed.
    """
    by_name = {spec.name: spec for spec in commands}
    spec = by_name[args.command]
    try:
        spec.handler(args, parser)
    except Exception, KeyboardInterrupt:
        if after_failure is not None:
            try:
                after_failure(spec, args)
            except Exception:
                logger.exception(
                    "The after-failure step of %s failed; "
                    "re-raising the command's own error",
                    spec.name,
                )
        raise
    if after_success is not None:
        after_success(spec, args)
