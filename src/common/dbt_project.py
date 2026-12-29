"""Run the dbt project in src/dbt/voltlake against a throwaway DuckDB file.

dbt runs as a separate process: it keeps global state (logging, an adapter
that holds its connection open), and DuckDB refuses a second connection to one
file with other settings while the first is open. What the caller needs back is
in the two JSON files dbt writes, target/manifest.json and
target/run_results.json. Design: docs/design/gold-dbt.md.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
from collections.abc import Collection, Mapping
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from common.repo_paths import REPO_ROOT
from common.utils import get_logger

logger = get_logger(__name__)

DBT_PROJECT_DIR = REPO_ROOT / "src" / "dbt" / "voltlake"
MARTS_DIR = DBT_PROJECT_DIR / "models" / "marts"
# Read by src/dbt/voltlake/profiles.yml.
BUILD_DB_ENV_VAR = "VOLTLAKE_DBT_DB"

_BAD_RESULT_STATUSES = frozenset({"error", "fail", "runtime error", "skipped"})
_MARTS_FOLDER = "marts"


@dataclass(frozen=True)
class SourceTable:
    """An Iceberg table a model reads, and the view the build file has for it."""

    namespace: str
    table: str
    build_schema: str


@dataclass(frozen=True)
class MartModel:
    """A dbt model that is published as ``gold.<name>``."""

    unique_id: str
    name: str
    dataset: str
    build_schema: str


@dataclass(frozen=True)
class DbtWorkspace:
    """The files of one build: the DuckDB database and dbt's own output."""

    directory: Path

    @property
    def database(self) -> Path:
        return self.directory / "build.duckdb"

    @property
    def target_dir(self) -> Path:
        return self.directory / "target"

    @property
    def log_dir(self) -> Path:
        return self.directory / "logs"

    def read_artifact(self, name: str) -> dict[str, Any]:
        """Parse one of dbt's JSON artifacts (manifest, run_results)."""
        path = self.target_dir / f"{name}.json"
        return json.loads(path.read_text(encoding="utf-8"))


def mart_datasets() -> tuple[str, ...]:
    """The datasets that have marts: the folders under models/marts."""
    return tuple(sorted(path.name for path in MARTS_DIR.iterdir() if path.is_dir()))


def run_dbt(
    workspace: DbtWorkspace,
    command: str,
    *arguments: str,
    variables: Mapping[str, str],
) -> int:
    """Run one dbt command and return its exit code; output goes to stdout."""
    process = subprocess.run(  # noqa: S603 - a fixed program, no shell
        [
            sys.executable,
            "-m",
            "dbt.cli.main",
            command,
            *arguments,
            "--project-dir",
            str(DBT_PROJECT_DIR),
            "--profiles-dir",
            str(DBT_PROJECT_DIR),
            "--target-path",
            str(workspace.target_dir),
            "--log-path",
            str(workspace.log_dir),
            "--vars",
            json.dumps(dict(variables)),
        ],
        env={**os.environ, BUILD_DB_ENV_VAR: str(workspace.database)},
        check=False,
    )
    return process.returncode


def dataset_marts(manifest: Mapping[str, Any], dataset: str) -> list[MartModel]:
    """The models under models/marts/<dataset>, in name order."""
    marts = []
    for unique_id, node in manifest["nodes"].items():
        # fqn is [project, "marts", <dataset>, <model>] for a mart.
        folders = node["fqn"][1:-1]
        if node["resource_type"] != "model" or folders != [_MARTS_FOLDER, dataset]:
            continue
        marts.append(
            MartModel(
                unique_id=unique_id,
                name=node["name"],
                dataset=dataset,
                build_schema=node["schema"],
            )
        )
    if not marts:
        raise ValueError(f"No dbt model under {MARTS_DIR / dataset}")
    return sorted(marts, key=lambda mart: mart.name)


def upstream_sources(
    manifest: Mapping[str, Any], unique_ids: Collection[str]
) -> list[SourceTable]:
    """Every source table the given models read, directly or through others."""
    parents: Mapping[str, list[str]] = manifest["parent_map"]
    seen: set[str] = set()
    queue = list(unique_ids)
    while queue:
        unique_id = queue.pop()
        if unique_id not in seen:
            seen.add(unique_id)
            queue.extend(parents.get(unique_id, []))
    sources = manifest["sources"]
    return sorted(
        (
            SourceTable(
                namespace=sources[unique_id]["source_name"],
                table=sources[unique_id]["identifier"],
                build_schema=sources[unique_id]["schema"],
            )
            for unique_id in seen
            if unique_id in sources
        ),
        key=lambda source: (source.namespace, source.table),
    )


def failed_results(run_results: Mapping[str, Any]) -> list[str]:
    """``<node>: <status>`` for each model or test that did not pass."""
    return [
        f"{result['unique_id'].split('.', 2)[-1]}: {result['status']}"
        for result in run_results["results"]
        if result["status"] in _BAD_RESULT_STATUSES
    ]


def warned_results(run_results: Mapping[str, Any]) -> list[str]:
    """The tests of severity ``warn`` that found something."""
    return [
        result["unique_id"].split(".", 2)[-1]
        for result in run_results["results"]
        if result["status"] == "warn"
    ]
