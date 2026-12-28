"""jma-pipeline.yml must go through the orchestrator, starting from raw.

It used to call the two single-layer commands, so nothing checked what silver
wrote (a table with no rows still ended in success) and the run never reached
``metadata.pipeline_run_log``. Without ``--from-raw`` it would fetch from JMA
as well and double up the Worker's collection.
"""

from __future__ import annotations

from common.repo_paths import REPO_ROOT

WORKFLOW = REPO_ROOT / ".github" / "workflows" / "jma-pipeline.yml"


def _commands() -> list[str]:
    lines = WORKFLOW.read_text(encoding="utf-8").splitlines()
    return [
        line.split("src/main.py", 1)[1].strip()
        for line in lines
        if "src/main.py" in line and not line.lstrip().startswith("#")
    ]


def test_the_daily_job_runs_the_orchestrator_from_raw() -> None:
    orchestrated = [c for c in _commands() if c.startswith("run-jma-orchestrator")]

    assert len(orchestrated) == 1
    assert "--from-raw" in orchestrated[0]


def test_the_daily_job_calls_no_single_layer_command() -> None:
    assert not [c for c in _commands() if c.startswith(("ingest-", "scrape-"))]
