"""The scheduled power_usage workflow's areas.

A company's tables are created and backfilled by hand before it joins the
scheduled run (a run that meets a company with no tables fails), so the default
areas are a deliberate list; but every company in the table must still be
accepted as a manual ``areas`` input.
"""

from __future__ import annotations

import re

from common.repo_paths import REPO_ROOT
from pipeline.power_usage.power_usage_common import AREAS

WORKFLOW = REPO_ROOT / ".github" / "workflows" / "power-usage-pipeline.yml"
# Companies whose tables exist and that run every day. Add one here only in the
# PR that adds it to the workflow's default, after its backfill.
SCHEDULED_BY_DEFAULT = {"hokkaido", "tokyo", "hokuriku", "chubu", "chugoku", "kansai"}


def _workflow_text() -> str:
    return WORKFLOW.read_text(encoding="utf-8")


def test_the_default_areas_are_the_ones_already_backfilled() -> None:
    match = re.search(r'AREAS_INPUT:-([a-z ]+)}"', _workflow_text())

    assert match is not None
    assert set(match.group(1).split()) == SCHEDULED_BY_DEFAULT


def test_every_company_is_accepted_as_a_manual_input() -> None:
    match = re.search(r"((?:[a-z]+ \| )+[a-z]+\)) ;;", _workflow_text())

    assert match is not None
    accepted = set(match.group(1).rstrip(")").split(" | "))
    assert accepted == set(AREAS)
