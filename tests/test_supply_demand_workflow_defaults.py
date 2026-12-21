"""The scheduled supply-demand workflow's default companies and areas.

Tohoku is left out of the daily run while its site is down
(setsuden.nw.tohoku-epco.co.jp stopped resolving around 2026-12-18 and the
operator reports maintenance): every run failed on it, which turned the whole
job red although the other companies and OCCTO had loaded. It stays accepted as
a manual ``companies`` / ``areas`` input, so it can be caught up by hand, and
goes back into the default in the PR that restores it.
"""

from __future__ import annotations

import re

from common.repo_paths import REPO_ROOT

WORKFLOW = REPO_ROOT / ".github" / "workflows" / "supply-demand-pipeline.yml"
# What runs every day. Add Tohoku back here only in the PR that puts it back in
# the workflow's defaults, once its host resolves again.
SCHEDULED_COMPANIES = {"chugoku", "shikoku"}
SCHEDULED_AREAS = {
    "hokkaido",
    "tokyo",
    "chubu",
    "hokuriku",
    "kansai",
    "chugoku",
    "shikoku",
}
ACCEPTED_COMPANIES = {"tohoku", "chugoku", "shikoku"}
ACCEPTED_AREAS = {
    "hokkaido",
    "tohoku",
    "tokyo",
    "chubu",
    "hokuriku",
    "kansai",
    "chugoku",
    "shikoku",
}


def _workflow_text() -> str:
    return WORKFLOW.read_text(encoding="utf-8")


def _default(variable: str) -> set[str]:
    match = re.search(rf'{variable}:-([a-z ]+)}}"', _workflow_text())
    assert match is not None, f"no default found for {variable}"
    return set(match.group(1).split())


def _accepted_by_case() -> list[set[str]]:
    """The names each ``case`` accepts, in file order (companies, then areas)."""
    found = re.findall(r"((?:[a-z]+ \| )+[a-z]+)\) ;;", _workflow_text())
    return [set(group.split(" | ")) for group in found]


def test_tohoku_is_not_in_the_default_companies() -> None:
    assert _default("COMPANIES_INPUT") == SCHEDULED_COMPANIES


def test_tohoku_is_not_in_the_default_areas() -> None:
    assert _default("AREAS_INPUT") == SCHEDULED_AREAS


def test_tohoku_is_still_accepted_as_a_manual_input() -> None:
    companies, areas = _accepted_by_case()

    assert companies == ACCEPTED_COMPANIES
    assert areas == ACCEPTED_AREAS


def test_the_input_descriptions_state_the_defaults() -> None:
    text = _workflow_text()

    assert "(default: chugoku shikoku)" in text
    assert "(default: all but tohoku)" in text
