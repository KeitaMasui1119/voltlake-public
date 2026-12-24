"""Guards the one-folder-per-data-source layout of src/pipeline.

Each source can be read, changed or removed on its own only while no source
imports from another. Two scrapers once borrowed a timezone constant from the
JMA one, which is how such a link starts; what two sources need belongs in
src/common/.
"""

from __future__ import annotations

import ast
from pathlib import Path

PIPELINE_ROOT = Path(__file__).resolve().parents[1] / "src" / "pipeline"


def _imported_modules(tree: ast.AST) -> set[str]:
    modules: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            modules.update(alias.name for alias in node.names)
        elif isinstance(node, ast.ImportFrom) and node.module:
            modules.add(node.module)
            # `from pipeline import jma` names the source in the alias.
            modules.update(f"{node.module}.{alias.name}" for alias in node.names)
    return modules


def _other_sources(tree: ast.AST, source: str) -> set[str]:
    parts = (module.split(".") for module in _imported_modules(tree))
    return {p[1] for p in parts if p[0] == "pipeline" and len(p) > 1} - {source}


def test_no_source_imports_from_another_source() -> None:
    modules = sorted(PIPELINE_ROOT.glob("*/*.py"))
    assert modules, f"no modules under {PIPELINE_ROOT}; update the path"

    crossing = {
        path.relative_to(PIPELINE_ROOT).as_posix(): others
        for path in modules
        if (
            others := _other_sources(
                ast.parse(path.read_text(encoding="utf-8")), path.parent.name
            )
        )
    }

    assert crossing == {}


def test_every_module_sits_in_a_source_folder() -> None:
    loose = {path.name for path in PIPELINE_ROOT.glob("*.py")} - {"__init__.py"}

    assert loose == set()


def test_an_import_from_another_source_is_seen() -> None:
    tree = ast.parse(
        "from pipeline.jma.source_to_raw_jma_forecast import JMA_OFFICES\n"
        "from pipeline import hjks\n"
        "import pipeline.occto.occto_area_demand_common\n"
        "from pipeline.jepx.jepx_common import resolve_fiscal_year\n"
        "from common.timezones import JST\n"
    )

    assert _other_sources(tree, "jepx") == {"jma", "hjks", "occto"}
