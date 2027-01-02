"""Ratchet: the bucket and catalog names must not spread any further.

`jp-power-grid-*` (the object-storage buckets) and `dlh_basin` / `dlh_sandbox` /
`dlh_dev` (the Iceberg catalogs) tie code to one environment.
docs/design/dev-prd-environment-separation.md removed them from `src/`: the
target is chosen by VOLTLAKE_CATALOG
(`common.target_env`), and buckets and table locations are derived from the
catalog's warehouse. This test keeps the remaining few from spreading again.

How it works: every file's occurrences are counted and compared with
ALLOWED_OCCURRENCES below.

* A file with *more* than its allowance fails -- a new literal, or a new file
  that carries one. Read the name from `cli.defaults` or derive it from the
  catalog (`common.iceberg.catalog.table_location`) instead.
* A file with *fewer* also fails, until its entry is lowered or deleted. That is
  deliberate: without it a removed literal could be put back unnoticed, because
  the slack would still be on the books.

Notebooks live in notebooks/, outside src/, and are not
scanned (prototypes with recorded outputs);
configuration/iceberg/.pyiceberg.yaml is where the catalog name is supposed to
live.
"""

from __future__ import annotations

import re
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[1]
SOURCE_ROOT = REPO_ROOT / "src"
ENVIRONMENT_NAME = re.compile(r"jp-power-grid|dlh_dev|dlh_sandbox|dlh_basin")

# Path (relative to the repo root) -> occurrences allowed today. Only ever lower
# these. Entries that are legitimate rather than debt are noted.
ALLOWED_OCCURRENCES: dict[str, int] = {
    # The single definition: the stage 1 default catalog. Every bucket, table
    # location and CLI default is derived from VOLTLAKE_CATALOG and the
    # catalog's warehouse in .pyiceberg.yaml.
    "src/common/target_env.py": 1,
    # A comment saying production is the existing bucket.
    "src/cli/commands/storage.py": 1,
    # A comment about the catalog DB file name.
    "src/common/repo_paths.py": 1,
    # A docstring saying why the REST catalog on this bucket is never backed up.
    "src/common/iceberg/catalog_backup.py": 1,
}


def _scanned_files(source_root: Path = SOURCE_ROOT) -> list[Path]:
    return sorted(
        path
        for path in source_root.rglob("*.py")
        if "Jupyter" not in path.parts and "__pycache__" not in path.parts
    )


def _occurrences(
    source_root: Path = SOURCE_ROOT, repo_root: Path = REPO_ROOT
) -> dict[str, int]:
    counts = {
        path.relative_to(repo_root).as_posix(): len(
            ENVIRONMENT_NAME.findall(path.read_text(encoding="utf-8"))
        )
        for path in _scanned_files(source_root)
    }
    return {name: count for name, count in counts.items() if count}


def _grew(found: dict[str, int], allowed: dict[str, int]) -> dict[str, tuple[int, int]]:
    return {
        name: (count, allowed.get(name, 0))
        for name, count in found.items()
        if count > allowed.get(name, 0)
    }


def _stale(
    found: dict[str, int], allowed: dict[str, int]
) -> dict[str, tuple[int, int]]:
    return {
        name: (found.get(name, 0), count)
        for name, count in allowed.items()
        if found.get(name, 0) < count
    }


def test_environment_names_do_not_spread() -> None:
    grew = _grew(_occurrences(), ALLOWED_OCCURRENCES)

    assert grew == {}, (
        "A bucket or catalog name was written into source. Take it from "
        "cli.defaults or derive it from the catalog instead of repeating the "
        f"literal. (path: (found, allowed)) {grew}"
    )


def test_allowance_matches_the_code_exactly() -> None:
    stale = _stale(_occurrences(), ALLOWED_OCCURRENCES)

    assert stale == {}, (
        "A literal was removed: lower or delete the entry in "
        f"ALLOWED_OCCURRENCES so it cannot come back. (path: (found, allowed)) {stale}"
    )


def test_allowlisted_files_exist() -> None:
    missing = [name for name in ALLOWED_OCCURRENCES if not (REPO_ROOT / name).is_file()]

    assert missing == []


# The tests below do not look at the real src/. They build a throwaway tree and
# check that the ratchet itself trips, so it cannot rot into a test that always
# passes.


def _fake_tree(tmp_path: Path, files: dict[str, str]) -> dict[str, int]:
    source_root = tmp_path / "src"
    for name, text in files.items():
        target = source_root / name
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(text, encoding="utf-8")
    return _occurrences(source_root, tmp_path)


def test_an_added_literal_in_an_allowed_file_fails(tmp_path: Path) -> None:
    allowed = {"src/a.py": 1}
    found = _fake_tree(tmp_path, {"a.py": 'X = "dlh_dev"\nY = "jp-power-grid-dev"\n'})

    assert _grew(found, allowed) == {"src/a.py": (2, 1)}


def test_a_literal_in_a_new_file_fails(tmp_path: Path) -> None:
    found = _fake_tree(tmp_path, {"new_module.py": 'BUCKET = "jp-power-grid-prd"\n'})

    assert _grew(found, {}) == {"src/new_module.py": (1, 0)}


def test_a_removed_literal_with_a_stale_allowance_fails(tmp_path: Path) -> None:
    allowed = {"src/a.py": 2}
    found = _fake_tree(tmp_path, {"a.py": 'X = "dlh_dev"\n'})

    assert _stale(found, allowed) == {"src/a.py": (1, 2)}
    assert _grew(found, allowed) == {}


def test_a_matching_allowance_passes_and_notebooks_are_skipped(tmp_path: Path) -> None:
    allowed = {"src/a.py": 1}
    found = _fake_tree(
        tmp_path,
        {"a.py": 'X = "dlh_dev"\n', "Jupyter/nb.py": 'Y = "jp-power-grid-dev"\n'},
    )

    assert _grew(found, allowed) == {}
    assert _stale(found, allowed) == {}
