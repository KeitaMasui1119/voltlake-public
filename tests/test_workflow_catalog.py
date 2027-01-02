"""Every pipeline workflow writes the one production catalog, dlh_basin.

Since the cutover (docs/design/basin-catalog-migration.md, P5) the catalog is
Basin, a service: nothing restores a SQLite copy before a run or backs one up
after it. A workflow left on dlh_dev would keep writing the old tables, which
nobody reads any more and which are the rollback copy -- and it would do so
without failing. A step without the BASIN_* secrets could not open the catalog.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest
import yaml

from common.repo_paths import REPO_ROOT
from common.target_env import STAGE1_DEFAULT_CATALOG

WORKFLOWS_DIR = REPO_ROOT / ".github" / "workflows"
BASIN_SECRETS = ("BASIN_URI", "BASIN_WAREHOUSE", "BASIN_TOKEN")

# Copies dlh_dev to dlh_basin, so it is the one that still names dlh_dev.
MIGRATION = "basin-migrate.yml"
# The proof of concept has a catalog and a bucket of its own.
POC = "basin-poc.yml"
# Raw only: it names the catalog for its bucket and never opens it.
RAW_ONLY = {"jma-forecast.yml"}
CATALOG_WORKFLOWS = [
    "hjks-pipeline.yml",
    "iceberg-maintenance.yml",
    "jepx-forecast.yml",
    "jepx-pipeline.yml",
    "jma-pipeline.yml",
    "jma-xml.yml",
    "occto-pipeline.yml",
    "power-usage-pipeline.yml",
    "prd-admin.yml",
    "supply-demand-pipeline.yml",
]
SHARED_GROUP = {"group": "dlh-dev-catalog", "cancel-in-progress": False}
# A long download inside a catalog workflow: it saves raw only, so it neither
# holds up the other writers nor sees the catalog's token.
RAW_ONLY_JOBS = {"jepx-forecast.yml": "weather-raw"}
# jma-xml.yml only appends to the run log, and must not be cancelled by a
# pipeline run waiting in the shared group. A workflow with a raw-only job puts
# its other jobs in the group one by one.
GROUPED_WORKFLOWS = [
    name for name in CATALOG_WORKFLOWS if name not in {"jma-xml.yml", *RAW_ONLY_JOBS}
]


def _load(name: str) -> dict[Any, Any]:
    return yaml.safe_load((WORKFLOWS_DIR / name).read_text(encoding="utf-8"))


def _catalog_jobs(name: str) -> dict[str, dict[str, Any]]:
    """The workflow's jobs, but for one that only saves raw."""
    jobs = _load(name)["jobs"]
    return {key: job for key, job in jobs.items() if key != RAW_ONLY_JOBS.get(name)}


def _cli_steps(name: str) -> list[dict[str, Any]]:
    return [
        step
        for job in _catalog_jobs(name).values()
        for step in job["steps"]
        if "src/main.py" in step.get("run", "")
    ]


def _targeting_workflows() -> list[Path]:
    """Every workflow that chooses a catalog, the migration and the PoC aside."""
    return [
        path
        for path in sorted(WORKFLOWS_DIR.glob("*.yml"))
        if path.name not in {MIGRATION, POC}
        and "VOLTLAKE_CATALOG" in (_load(path.name).get("env") or {})
    ]


def test_the_lists_above_cover_every_workflow_that_names_a_catalog() -> None:
    assert {path.name for path in _targeting_workflows()} == (
        set(CATALOG_WORKFLOWS) | RAW_ONLY
    )


def test_every_workflow_targets_the_default_catalog() -> None:
    targets = {
        path.name: _load(path.name)["env"]["VOLTLAKE_CATALOG"]
        for path in _targeting_workflows()
    }

    assert set(targets.values()) == {STAGE1_DEFAULT_CATALOG}, targets


def test_no_workflow_but_the_migration_touches_the_old_catalog() -> None:
    for path in sorted(WORKFLOWS_DIR.glob("*.yml")):
        if path.name == MIGRATION:
            continue
        # What a run does, not what a comment says.
        text = "\n".join(
            step.get("run", "")
            for job in _load(path.name)["jobs"].values()
            for step in job["steps"]
        )
        for word in ("restore-catalog", "backup-catalog", "verify-catalog"):
            assert word not in text, f"{path.name}: {word}"


@pytest.mark.parametrize("name", CATALOG_WORKFLOWS)
def test_every_command_gets_the_basin_secrets(name: str) -> None:
    steps = _cli_steps(name)

    assert steps
    for step in steps:
        env = step.get("env", {})
        for secret in BASIN_SECRETS:
            assert env.get(secret) == f"${{{{ secrets.{secret} }}}}", step["name"]


@pytest.mark.parametrize("name", CATALOG_WORKFLOWS)
def test_missing_basin_secrets_stop_the_run_at_the_first_step(name: str) -> None:
    for job in _catalog_jobs(name).values():
        checks = [s for s in job["steps"] if "missing+=" in s.get("run", "")]
        if not checks:  # jepx's backup-needed job uses no secret
            continue
        for secret in BASIN_SECRETS:
            assert secret in checks[0]["env"]
            assert f'missing+=("{secret}")' in checks[0]["run"]


@pytest.mark.parametrize("name", sorted(RAW_ONLY))
def test_a_raw_only_workflow_is_not_given_the_catalog_token(name: str) -> None:
    assert "BASIN_" not in (WORKFLOWS_DIR / name).read_text(encoding="utf-8")


@pytest.mark.parametrize("name", GROUPED_WORKFLOWS)
def test_catalog_writers_still_run_one_at_a_time(name: str) -> None:
    # Basin allows concurrent writers, but colliding commits are retried and
    # can still lose; and the maintenance must not see a half-finished upload.
    assert _load(name)["concurrency"] == SHARED_GROUP


@pytest.mark.parametrize(("name", "raw_job"), RAW_ONLY_JOBS.items())
def test_a_raw_only_job_stays_out_of_the_shared_group(name: str, raw_job: str) -> None:
    workflow = _load(name)

    assert workflow["concurrency"]["group"] != SHARED_GROUP["group"]
    assert "concurrency" not in workflow["jobs"][raw_job]
    assert "BASIN_" not in str(workflow["jobs"][raw_job])
    for key, job in _catalog_jobs(name).items():
        assert job["concurrency"] == SHARED_GROUP, key


def test_the_jma_xml_run_is_recorded_in_the_run_log() -> None:
    (step,) = _cli_steps("jma-xml.yml")

    assert '--run-log-catalog "$VOLTLAKE_CATALOG"' in step["run"]


def test_no_step_waits_for_a_step_that_does_not_exist() -> None:
    # `steps.<id>.outcome` of an unknown id is an empty string: the step would
    # be skipped every time and the run would stay green.
    for path in sorted(WORKFLOWS_DIR.glob("*.yml")):
        for job in _load(path.name)["jobs"].values():
            ids = {step.get("id") for step in job["steps"]}
            for step in job["steps"]:
                condition = str(step.get("if", ""))
                for part in condition.split("steps.")[1:]:
                    assert part.split(".")[0] in ids, f"{path.name}: {condition}"
