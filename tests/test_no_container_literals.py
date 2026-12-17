"""Guard against the DevContainer layout creeping back into the code.

`/workspace` (the container's mount point) and `rustfs` (a Compose service
name) only resolve inside the Compose stack. Paths now come from
common/repo_paths.py and the storage endpoint from AWS_ENDPOINT_URL, so a new
literal of either kind would silently tie the pipeline to the container again.

Notebooks live in notebooks/, outside src/, and are not
scanned (they are prototypes with recorded outputs).
"""

from __future__ import annotations

import re
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[1]
SCANNED_GLOBS = ("src/**/*.py", "src/**/*.yml", "configuration/**/*.yaml")
CONTAINER_LITERAL = re.compile(r"/workspace\b|\brustfs:\d+|//rustfs\b")


def _scanned_files() -> list[Path]:
    files = {
        path
        for pattern in SCANNED_GLOBS
        for path in REPO_ROOT.glob(pattern)
        if path.is_file()
    }
    # Hidden files are skipped by glob's "*", and .pyiceberg.yaml is the one
    # that used to carry both literals.
    files.add(REPO_ROOT / "configuration" / "iceberg" / ".pyiceberg.yaml")
    return sorted(files)


@pytest.mark.parametrize(
    "path", _scanned_files(), ids=lambda p: str(p.relative_to(REPO_ROOT))
)
def test_no_container_only_path_or_host(path: Path) -> None:
    hits = [
        f"{line_no}: {line.strip()}"
        for line_no, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1)
        if CONTAINER_LITERAL.search(line)
    ]
    assert hits == []
