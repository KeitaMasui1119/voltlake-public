"""Generate the files for a new calendar-year CSV dataset.

    uv run python tools/scaffold/new_dataset.py \\
        --dataset example_area_demand \\
        --url-template 'https://example.invalid/demand/juyo_{year}.csv'

The shape is the one the Tohoku / Chugoku / Shikoku supply_demand_actuals
datasets share: the source publishes one file per calendar year that grows as
the year goes on, so raw snapshots are keyed by year and bronze ingests one
target_date at a time. A source that is keyed by date, or is not CSV, is not
covered; copy the nearest existing dataset instead. A further company of a source
that already has a company table is a row in that table, not a new dataset.

What it writes is a starting point, not a finished dataset: the column mapping
and the file's quirks (the lines above the header, how DATE is written) start
from the supply_demand_actuals values and are marked TODO.

The generated code names no bucket and no catalog. They are required arguments
of every pipeline function, and the CLI takes its defaults from cli.defaults.
tests/test_no_hardcoded_environment_names.py keeps it that way.

The generator never overwrites: if any of the nine files exists it stops before
writing anything.
"""

from __future__ import annotations

import argparse
import codecs
import re
import string
import sys
from collections.abc import Sequence
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import urlparse

REPO_ROOT = Path(__file__).resolve().parents[2]
TEMPLATE_DIR = Path(__file__).resolve().parent / "templates"

# Template file -> where its output goes, relative to the repo root.
OUTPUTS: dict[str, str] = {
    "raw.py.tmpl": "src/pipeline/{dataset}/source_to_raw_{dataset}.py",
    "bronze.py.tmpl": "src/pipeline/{dataset}/raw_to_bronze_{dataset}.py",
    "silver.py.tmpl": "src/pipeline/{dataset}/bronze_to_silver_{dataset}.py",
    "cli.py.tmpl": "src/cli/commands/{dataset}.py",
    "schema_bronze.csv.tmpl": (
        "configuration/iceberg/schema/bronze/{dataset}/{dataset}.csv"
    ),
    "schema_silver.csv.tmpl": (
        "configuration/iceberg/schema/silver/{dataset}/{dataset}.csv"
    ),
    "test_raw.py.tmpl": "tests/pipeline/{dataset}/test_source_to_raw_{dataset}.py",
    "test_bronze.py.tmpl": "tests/pipeline/{dataset}/test_raw_to_bronze_{dataset}.py",
    "test_silver.py.tmpl": (
        "tests/pipeline/{dataset}/test_bronze_to_silver_{dataset}.py"
    ),
}

_DATASET_NAME = re.compile(r"[a-z][a-z0-9]*(_[a-z0-9]+)*")
# Plain http(s), and nothing that could end a Python string literal or start a
# template placeholder: the URL is written into source as a string.
_PLAIN_URL = re.compile(r"https?://[^\s\"'\\$]+")
_CODEC_NAME = re.compile(r"[A-Za-z0-9_\-]+")


@dataclass(frozen=True)
class ScaffoldSpec:
    """Validated inputs. Build one with build_spec(), never by hand."""

    dataset: str
    url_template: str
    encoding: str
    header_skip_rows: int

    @property
    def class_prefix(self) -> str:
        return "".join(part.capitalize() for part in self.dataset.split("_"))

    @property
    def dash(self) -> str:
        return self.dataset.replace("_", "-")

    @property
    def file_name_template(self) -> str:
        """The URL's own file name if it carries the year, else a generic one."""
        name = urlparse(self.url_template).path.rsplit("/", 1)[-1]
        if "{year}" in name:
            return name
        return f"{self.dataset}_{{year}}.csv"


def _check_url(url: str) -> None:
    if not _PLAIN_URL.fullmatch(url):
        raise ValueError(
            f"url must be a plain http(s) URL without spaces, quotes, backslashes "
            f"or '$', got {url!r}"
        )
    try:
        fields = list(string.Formatter().parse(url))
    except ValueError as error:
        raise ValueError(f"url has unbalanced braces: {error}") from error
    named = [(name, spec, conversion) for _, name, spec, conversion in fields if name]
    if not named or any(field != ("year", "", None) for field in named):
        raise ValueError(
            f"url must contain {{year}} and no other replacement field, got {url!r}"
        )


def build_spec(
    dataset: str,
    url_template: str,
    encoding: str = "cp932",
    header_skip_rows: int = 1,
) -> ScaffoldSpec:
    """Validate the inputs, since they end up inside generated Python source."""
    if not _DATASET_NAME.fullmatch(dataset):
        raise ValueError(
            "dataset must be snake_case (lowercase letters and digits joined by "
            f"single underscores, starting with a letter), got {dataset!r}"
        )
    _check_url(url_template)
    if not _CODEC_NAME.fullmatch(encoding):
        raise ValueError(f"encoding must be a plain codec name, got {encoding!r}")
    try:
        codecs.lookup(encoding)
    except LookupError as error:
        raise ValueError(f"encoding is not a known codec: {encoding!r}") from error
    if header_skip_rows < 0:
        raise ValueError(f"header_skip_rows cannot be negative, got {header_skip_rows}")
    return ScaffoldSpec(dataset, url_template, encoding, header_skip_rows)


def render(spec: ScaffoldSpec) -> dict[str, str]:
    """Return {path relative to the repo root: file content}. Writes nothing."""
    values = {
        "dataset": spec.dataset,
        "dash": spec.dash,
        "class_prefix": spec.class_prefix,
        "url_template": spec.url_template,
        "file_name_template": spec.file_name_template,
        "encoding": spec.encoding,
        "header_skip_rows": str(spec.header_skip_rows),
    }
    rendered: dict[str, str] = {}
    for template_name, pattern in OUTPUTS.items():
        template = string.Template(
            (TEMPLATE_DIR / template_name).read_text(encoding="utf-8")
        )
        rendered[pattern.format(dataset=spec.dataset)] = template.substitute(values)
    return rendered


def write_files(spec: ScaffoldSpec, root: Path) -> list[Path]:
    """Write every file under `root`, or none of them if any already exists."""
    targets = {root / relative: text for relative, text in render(spec).items()}
    existing = sorted(path for path in targets if path.exists())
    if existing:
        raise FileExistsError(
            f"{len(existing)} file(s) already exist; nothing was written: "
            + ", ".join(path.relative_to(root).as_posix() for path in existing)
        )
    for path, text in targets.items():
        path.parent.mkdir(parents=True, exist_ok=True)
        # "x" refuses an existing file even if one appeared since the check.
        with path.open("x", encoding="utf-8") as handle:
            handle.write(text)
    return list(targets)


def checklist(spec: ScaffoldSpec) -> str:
    """The steps the generator does not do for you."""
    ds, dash = spec.dataset, spec.dash
    return f"""\
Next steps for {ds}:

 1. Resolve the TODOs. The column mapping starts from supply_demand_actuals:
    the two schema CSVs (names, and source_name must match the file's header
    exactly), ENCODING / HEADER_SKIP_ROWS / DATE_FORMAT in
    src/pipeline/{ds}/raw_to_bronze_{ds}.py, and the docstrings.
 2. Register the commands in src/cli/commands/__init__.py: add {ds} to the
    import list and *{ds}.COMMANDS to ALL_COMMANDS.
 3. Add the three commands to the expectations in tests/test_main_cli.py:
    scrape-{dash}, ingest-{dash}-raw-to-bronze, ingest-{dash}-bronze-to-silver.
 4. Format and check: uv run nox -s fmt && uv run nox
 5. Create the tables.
    bronze: uv run python -m setup.manage_iceberg table --name bronze.{ds} \\
              --csv configuration/iceberg/schema/bronze/{ds}/{ds}.csv create
    silver: uv run python src/main.py provision-silver-tables
 6. Update the docs: README.md (dataset table), docs/commands.md (a commands section),
    docs/architecture/data_model.md, docs/architecture/infrastructures.md
    (the OBJECT_PREFIX list), docs/tasks/tasks.md and CLAUDE.md (dataset list).

The generated code names no bucket or catalog; keep it that way
(tests/test_no_hardcoded_environment_names.py will fail if one appears).
"""


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Generate the files for a new calendar-year CSV dataset."
    )
    parser.add_argument(
        "--dataset",
        required=True,
        help="snake_case name; becomes DATASET_NAME and the bronze/silver table name",
    )
    parser.add_argument(
        "--url-template",
        required=True,
        help="source URL with a {year} field, e.g. https://host/juyo_{year}.csv",
    )
    parser.add_argument(
        "--encoding", default="cp932", help="file encoding (default: cp932)"
    )
    parser.add_argument(
        "--header-skip-rows",
        type=int,
        default=1,
        help="lines above the DATE,TIME,... header row (default: 1)",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=REPO_ROOT,
        help="repo root to write into (default: this repository)",
    )
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    try:
        spec = build_spec(
            args.dataset, args.url_template, args.encoding, args.header_skip_rows
        )
    except ValueError as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    try:
        written = write_files(spec, args.root)
    except FileExistsError as error:
        print(f"error: {error}", file=sys.stderr)
        return 1
    for path in written:
        print(f"created {path.relative_to(args.root).as_posix()}")
    print()
    print(checklist(spec))
    return 0


if __name__ == "__main__":
    sys.exit(main())
