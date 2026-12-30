"""The scheduled supply-demand workflow's default companies and areas.

Every company the workflow accepts runs every day. Tohoku was left out from
2026-12-22 while its site (setsuden.nw.tohoku-epco.co.jp) did not resolve:
every run failed on it, which turned the whole job red although the others had
loaded. If a site goes down like that again, take the company out of the
defaults and out of the SCHEDULED sets here, and leave it accepted by hand.
"""

from __future__ import annotations

import re

from common.repo_paths import REPO_ROOT

WORKFLOW = REPO_ROOT / ".github" / "workflows" / "supply-demand-pipeline.yml"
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
# What runs every day.
SCHEDULED_COMPANIES = ACCEPTED_COMPANIES
SCHEDULED_AREAS = ACCEPTED_AREAS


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


def test_every_company_runs_by_default() -> None:
    assert _default("COMPANIES_INPUT") == SCHEDULED_COMPANIES


def test_every_area_runs_by_default() -> None:
    assert _default("AREAS_INPUT") == SCHEDULED_AREAS


def test_the_accepted_inputs() -> None:
    companies, areas = _accepted_by_case()

    assert companies == ACCEPTED_COMPANIES
    assert areas == ACCEPTED_AREAS


def test_the_input_descriptions_state_the_defaults() -> None:
    text = _workflow_text()

    assert "(default: all three)" in text
    assert "(default: all eight)" in text
