"""How power-usage-pipeline.yml turns its inputs into the silver window.

``silver_from_date`` makes silver drop the days before ``from_date`` that no
accepted file backs any more, so a wrong value must stop the run before it
reaches the catalog. The step's own shell is run here, not a copy of it.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path
from typing import Any

import pytest
import yaml

from common.repo_paths import REPO_ROOT

WORKFLOW = REPO_ROOT / ".github" / "workflows" / "power-usage-pipeline.yml"
BASH = shutil.which("bash")

pytestmark = pytest.mark.skipif(BASH is None, reason="needs bash")


def _step(**wanted: str) -> dict[str, Any]:
    jobs = yaml.safe_load(WORKFLOW.read_text(encoding="utf-8"))["jobs"]
    steps = [step for job in jobs.values() for step in job["steps"]]
    [found] = [s for s in steps if all(s.get(k) == v for k, v in wanted.items())]
    return found


def _resolve(
    tmp_path: Path, **inputs: str
) -> tuple[subprocess.CompletedProcess[str], dict[str, str]]:
    """Run the step that checks the inputs; also return the outputs it set."""
    assert BASH is not None
    output = tmp_path / "output"
    output.touch()
    names = ("FROM_INPUT", "TO_INPUT", "AREAS_INPUT", "SILVER_FROM_INPUT")
    result = subprocess.run(  # noqa: S603 -- the workflow's own script
        [BASH, "-e", "-c", _step(id="target")["run"]],
        env={
            "PATH": os.environ["PATH"],
            "GITHUB_OUTPUT": str(output),
            **{name: inputs.get(name, "") for name in names},
        },
        capture_output=True,
        text=True,
        check=False,
    )
    lines = output.read_text(encoding="utf-8").splitlines()
    return result, dict(line.split("=", 1) for line in lines)


def test_silver_covers_the_fetched_days_by_default(tmp_path: Path) -> None:
    result, outputs = _resolve(tmp_path, FROM_INPUT="2026-12-01", TO_INPUT="2026-12-07")

    assert result.returncode == 0, result.stdout
    assert outputs["from"] == "2026-12-01"
    assert outputs["silver_from"] == "2026-12-01"


def test_silver_can_start_before_the_fetched_days_for_one_area(tmp_path: Path) -> None:
    result, outputs = _resolve(
        tmp_path,
        FROM_INPUT="2020-12-31",
        TO_INPUT="2020-12-31",
        AREAS_INPUT="hokuriku",
        SILVER_FROM_INPUT="2020-04-01",
    )

    assert result.returncode == 0, result.stdout
    assert outputs["from"] == "2020-12-31"
    assert outputs["silver_from"] == "2020-04-01"


@pytest.mark.parametrize(
    ("silver_from", "areas", "message"),
    [
        ("2020-13-01", "hokuriku", "Not a YYYY-MM-DD date"),
        ("2021-01-01", "hokuriku", "is after from_date"),
        ("2020-04-01", "hokuriku chubu", "exactly one area"),
        ("2020-04-01", "", "exactly one area"),
    ],
)
def test_a_wrong_silver_start_stops_the_run(
    tmp_path: Path, silver_from: str, areas: str, message: str
) -> None:
    result, outputs = _resolve(
        tmp_path,
        FROM_INPUT="2020-12-31",
        TO_INPUT="2020-12-31",
        AREAS_INPUT=areas,
        SILVER_FROM_INPUT=silver_from,
    )

    assert result.returncode == 1
    assert message in result.stdout
    assert outputs == {}


def test_the_pipeline_step_passes_the_silver_window() -> None:
    step = _step(name="Raw, bronze and silver for each area")

    assert step["env"]["SILVER_FROM_DATE"] == "${{ steps.target.outputs.silver_from }}"
    assert '--silver-from-date "$SILVER_FROM_DATE"' in step["run"]
    assert '--silver-to-date "$TO_DATE"' in step["run"]
