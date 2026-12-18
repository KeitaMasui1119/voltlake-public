"""The Slack failure notice covers every workflow that runs without a PR.

``workflow_run`` takes workflow names, not a wildcard, so a new scheduled or
dispatched workflow is silently left out unless it is added to the list in
``notify-failure.yml``. CI is left out on purpose (its failures show on the PR),
and so is the notifier itself, which would otherwise trigger itself.
"""

from __future__ import annotations

from typing import Any

import yaml

from common.repo_paths import REPO_ROOT

WORKFLOWS_DIR = REPO_ROOT / ".github" / "workflows"
NOTIFIER = WORKFLOWS_DIR / "notify-failure.yml"
NOT_NOTIFIED = {"CI"}


def _load(path: Any) -> dict[Any, Any]:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _triggers(workflow: dict[Any, Any]) -> dict[str, Any]:
    # PyYAML reads the bare key `on` as True.
    on = workflow.get("on", workflow.get(True))
    if isinstance(on, str):
        return {on: None}
    if isinstance(on, list):
        return dict.fromkeys(on)
    return dict(on or {})


def _notified() -> set[str]:
    return set(_triggers(_load(NOTIFIER))["workflow_run"]["workflows"])


def test_every_workflow_except_ci_is_notified() -> None:
    names = {
        _load(path)["name"] for path in WORKFLOWS_DIR.glob("*.yml") if path != NOTIFIER
    }

    assert _notified() == names - NOT_NOTIFIED


def test_the_notifier_does_not_watch_itself() -> None:
    assert _load(NOTIFIER)["name"] not in _notified()
