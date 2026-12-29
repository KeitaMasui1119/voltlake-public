"""Production secrets are reachable only through the GitHub Environments.

The token that writes to production (``R2_PRD_*``), the Cloudflare deploy token
and the Basin catalog token live in the ``production`` / ``production-admin``
GitHub Environments, both limited to ``main`` (docs/secrets.md). A job sees
an environment secret only when it declares that environment, so a job that
references one without the declaration would read an empty string and fail at
its "secrets set?" step -- or, if someone re-created the secret at repository
level to make it pass, quietly undo the branch rule. This test makes the
declaration part of review instead.

``production-admin`` waits for a reviewer, so a scheduled job must never use it
(the schedule would sit waiting for approval), and the admin workflows must
never fall back to ``production`` (they would run without approval).
"""

from __future__ import annotations

import re
from pathlib import Path
from typing import Any

import pytest
import yaml

from common.repo_paths import REPO_ROOT

WORKFLOWS_DIR = REPO_ROOT / ".github" / "workflows"

PRODUCTION = "production"
ADMIN = "production-admin"

# Secrets that exist only inside the two environments.
ENVIRONMENT_SECRETS = re.compile(
    r"secrets\.(R2_PRD_[A-Z_]+|CLOUDFLARE_[A-Z_]+|BASIN_(?:URI|WAREHOUSE|TOKEN))\b"
)

# Workflows whose every run changes production in a way that needs approval.
ADMIN_WORKFLOWS = {"prd-admin.yml", "basin-migrate.yml", "deploy-worker.yml"}

# Iceberg maintenance runs on a schedule (no approval possible) but a manual
# run with `apply` deletes for real, so it picks its environment per run.
MAINTENANCE_EXPRESSION = (
    "${{ (github.event_name == 'workflow_dispatch' && inputs.apply) "
    "&& 'production-admin' || 'production' }}"
)


def _load(path: Path) -> dict[Any, Any]:
    return yaml.safe_load(path.read_text(encoding="utf-8"))


def _triggers(workflow: dict[Any, Any]) -> set[str]:
    # PyYAML reads the bare key `on` as True.
    on = workflow.get("on", workflow.get(True))
    if isinstance(on, str):
        return {on}
    return set(on or [])


def _environment_name(job: dict[str, Any]) -> str | None:
    env = job.get("environment")
    if isinstance(env, dict):
        return env.get("name")
    return env


def _jobs_with_environment_secrets() -> list[tuple[str, str, dict[str, Any]]]:
    found = []
    for path in sorted(WORKFLOWS_DIR.glob("*.yml")):
        for job_id, job in _load(path)["jobs"].items():
            if ENVIRONMENT_SECRETS.search(yaml.safe_dump(job)):
                found.append((path.name, job_id, job))
    return found


def test_some_jobs_use_environment_secrets() -> None:
    # Guards the pattern itself: a rename that it no longer matches would
    # make every test below pass vacuously.
    assert len(_jobs_with_environment_secrets()) >= 10


@pytest.mark.parametrize(
    ("workflow", "job_id", "job"),
    _jobs_with_environment_secrets(),
    ids=lambda value: value if isinstance(value, str) else "",
)
def test_job_declares_the_right_environment(
    workflow: str, job_id: str, job: dict[str, Any]
) -> None:
    env = _environment_name(job)
    if workflow in ADMIN_WORKFLOWS:
        assert env == ADMIN, f"{workflow}:{job_id} must run in {ADMIN}"
    elif workflow == "iceberg-maintenance.yml":
        assert env == MAINTENANCE_EXPRESSION
    else:
        assert env == PRODUCTION, f"{workflow}:{job_id} must run in {PRODUCTION}"


def test_no_workflow_reads_the_old_repository_secret_names() -> None:
    # DEV_R2_* were repository secrets, visible to a run from any branch. They
    # became R2_PRD_* in the environments on 2026-12-28 (docs/secrets.md).
    for path in WORKFLOWS_DIR.glob("*.yml"):
        assert "DEV_R2_" not in path.read_text(encoding="utf-8"), path.name


def test_scheduled_workflows_never_wait_for_approval() -> None:
    for path in sorted(WORKFLOWS_DIR.glob("*.yml")):
        workflow = _load(path)
        if "schedule" not in _triggers(workflow):
            continue
        for job_id, job in workflow["jobs"].items():
            env = _environment_name(job)
            assert env != ADMIN, f"{path.name}:{job_id} is scheduled"
