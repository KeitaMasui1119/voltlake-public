"""Unit tests for the new-dataset scaffold generator (tools/scaffold).

The generator turns a dataset name and a source URL into the nine files a
calendar-year CSV dataset needs. These tests pin what makes the output safe to
hand to a developer: the files exist and parse, no placeholder is left behind,
no bucket or catalog name is written into anything, nothing existing is
overwritten, and the inputs that end up inside Python string literals are
checked first.
"""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest
from scaffold import new_dataset as scaffold

DATASET = "supply_demand_actuals_sample"
URL = "https://example.invalid/demand/juyo_{year}_sample.csv"
ENVIRONMENT_NAME = re.compile(r"jp-power-grid|dlh_dev")
UNFILLED_PLACEHOLDER = re.compile(r"\$\{?[A-Za-z_]")

EXPECTED_OUTPUTS = {
    f"src/pipeline/{DATASET}/source_to_raw_{DATASET}.py",
    f"src/pipeline/{DATASET}/raw_to_bronze_{DATASET}.py",
    f"src/pipeline/{DATASET}/bronze_to_silver_{DATASET}.py",
    f"src/cli/commands/{DATASET}.py",
    f"configuration/iceberg/schema/bronze/{DATASET}/{DATASET}.csv",
    f"configuration/iceberg/schema/silver/{DATASET}/{DATASET}.csv",
    f"tests/pipeline/{DATASET}/test_source_to_raw_{DATASET}.py",
    f"tests/pipeline/{DATASET}/test_raw_to_bronze_{DATASET}.py",
    f"tests/pipeline/{DATASET}/test_bronze_to_silver_{DATASET}.py",
}


@pytest.fixture
def spec() -> scaffold.ScaffoldSpec:
    return scaffold.build_spec(DATASET, URL)


def test_renders_exactly_the_expected_files(spec: scaffold.ScaffoldSpec) -> None:
    assert set(scaffold.render(spec)) == EXPECTED_OUTPUTS


def test_every_generated_python_file_parses(spec: scaffold.ScaffoldSpec) -> None:
    for path, text in scaffold.render(spec).items():
        if path.endswith(".py"):
            ast.parse(text, filename=path)


def test_no_placeholder_is_left_unfilled(spec: scaffold.ScaffoldSpec) -> None:
    leftovers = {
        path: UNFILLED_PLACEHOLDER.findall(text)
        for path, text in scaffold.render(spec).items()
        if UNFILLED_PLACEHOLDER.search(text)
    }

    assert leftovers == {}


def test_nothing_generated_or_templated_names_a_bucket_or_catalog(
    spec: scaffold.ScaffoldSpec,
) -> None:
    sources = {
        **scaffold.render(spec),
        **{
            path.name: path.read_text(encoding="utf-8")
            for path in scaffold.TEMPLATE_DIR.glob("*.tmpl")
        },
    }

    hits = {name: ENVIRONMENT_NAME.findall(text) for name, text in sources.items()}

    assert {name: found for name, found in hits.items() if found} == {}


def test_every_template_is_used_and_every_output_has_a_template() -> None:
    on_disk = {path.name for path in scaffold.TEMPLATE_DIR.glob("*.tmpl")}

    assert on_disk == set(scaffold.OUTPUTS)


def test_generated_entrypoints_follow_the_naming_convention(
    spec: scaffold.ScaffoldSpec,
) -> None:
    rendered = scaffold.render(spec)

    assert (
        f"def run_source_to_raw_{DATASET}("
        in rendered[f"src/pipeline/{DATASET}/source_to_raw_{DATASET}.py"]
    )
    assert (
        f"def run_raw_to_bronze_{DATASET}("
        in rendered[f"src/pipeline/{DATASET}/raw_to_bronze_{DATASET}.py"]
    )
    assert (
        f"def run_bronze_to_silver_{DATASET}("
        in rendered[f"src/pipeline/{DATASET}/bronze_to_silver_{DATASET}.py"]
    )


def test_source_specific_settings_land_in_the_bronze_module() -> None:
    spec = scaffold.build_spec(DATASET, URL, encoding="utf-8", header_skip_rows=2)

    bronze = scaffold.render(spec)[f"src/pipeline/{DATASET}/raw_to_bronze_{DATASET}.py"]

    assert 'ENCODING = "utf-8"' in bronze
    assert "HEADER_SKIP_ROWS = 2" in bronze


def test_class_prefix_is_the_camel_cased_dataset_name(
    spec: scaffold.ScaffoldSpec,
) -> None:
    assert spec.class_prefix == "SupplyDemandActualsSample"


def test_file_name_comes_from_the_url_when_the_url_names_the_year() -> None:
    spec = scaffold.build_spec(DATASET, URL)

    assert spec.file_name_template == "juyo_{year}_sample.csv"


def test_file_name_falls_back_to_the_dataset_when_the_year_is_in_the_path() -> None:
    spec = scaffold.build_spec(DATASET, "https://example.invalid/{year}/download")

    assert spec.file_name_template == f"{DATASET}_{{year}}.csv"


def test_write_files_creates_every_file_under_the_root(
    spec: scaffold.ScaffoldSpec, tmp_path: Path
) -> None:
    written = scaffold.write_files(spec, tmp_path)

    assert {path.relative_to(tmp_path).as_posix() for path in written} == (
        EXPECTED_OUTPUTS
    )
    assert all(path.read_text(encoding="utf-8") for path in written)


def test_write_refuses_to_overwrite_and_writes_nothing(
    spec: scaffold.ScaffoldSpec, tmp_path: Path
) -> None:
    existing = tmp_path / f"src/cli/commands/{DATASET}.py"
    existing.parent.mkdir(parents=True)
    existing.write_text("# hand-written, must survive\n", encoding="utf-8")

    with pytest.raises(FileExistsError, match=DATASET):
        scaffold.write_files(spec, tmp_path)

    assert existing.read_text(encoding="utf-8") == "# hand-written, must survive\n"
    assert [p for p in tmp_path.rglob("*") if p.is_file()] == [existing]


@pytest.mark.parametrize(
    "name",
    ["", "Upper", "1starts_with_digit", "has-dash", "double__underscore", "trailing_"],
)
def test_dataset_name_must_be_snake_case(name: str) -> None:
    with pytest.raises(ValueError, match="dataset"):
        scaffold.build_spec(name, URL)


@pytest.mark.parametrize(
    "url",
    [
        "https://example.invalid/data.csv",
        "https://example.invalid/{year}/{other}.csv",
        "ftp://example.invalid/{year}.csv",
        'https://example.invalid/"{year}.csv',
        "https://example.invalid/${year}.csv",
        "https://example.invalid/a b/{year}.csv",
        "https://example.invalid/{year!r}.csv",
    ],
)
def test_url_must_be_plain_http_and_name_only_the_year(url: str) -> None:
    with pytest.raises(ValueError, match="url"):
        scaffold.build_spec(DATASET, url)


def test_encoding_must_be_a_known_codec() -> None:
    with pytest.raises(ValueError, match="encoding"):
        scaffold.build_spec(DATASET, URL, encoding="no-such-codec")


def test_header_skip_rows_cannot_be_negative() -> None:
    with pytest.raises(ValueError, match="header"):
        scaffold.build_spec(DATASET, URL, header_skip_rows=-1)


def test_checklist_names_each_manual_step(spec: scaffold.ScaffoldSpec) -> None:
    text = scaffold.checklist(spec)

    assert "cli/commands/__init__.py" in text
    assert f"*{DATASET}.COMMANDS" in text
    assert "tests/test_main_cli.py" in text
    assert "setup.manage_iceberg" in text
    assert "provision-silver-tables" in text
    assert "nox -s fmt" in text


def test_main_writes_the_files_and_prints_the_checklist(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = scaffold.main(
        ["--dataset", DATASET, "--url-template", URL, "--root", str(tmp_path)]
    )

    assert code == 0
    assert (tmp_path / f"src/cli/commands/{DATASET}.py").is_file()
    assert "nox -s fmt" in capsys.readouterr().out


def test_main_stops_when_a_file_exists(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    argv = ["--dataset", DATASET, "--url-template", URL, "--root", str(tmp_path)]
    assert scaffold.main(argv) == 0
    capsys.readouterr()

    code = scaffold.main(argv)

    assert code == 1
    assert "already exist" in capsys.readouterr().err


def test_main_rejects_bad_input_without_writing(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    code = scaffold.main(
        [
            "--dataset",
            DATASET,
            "--url-template",
            "https://example.invalid/no-year.csv",
            "--root",
            str(tmp_path),
        ]
    )

    assert code == 2
    assert "url" in capsys.readouterr().err
    assert list(tmp_path.rglob("*")) == []


def test_generated_bronze_appends_only_new_or_changed_rows(
    spec: scaffold.ScaffoldSpec,
) -> None:
    rendered = scaffold.render(spec)
    bronze = rendered[f"src/pipeline/{DATASET}/raw_to_bronze_{DATASET}.py"]

    assert "rows_changed_since_latest" in bronze
    assert "def changed_rows(" in bronze
    # The old "does this date already exist" shortcut would hide a corrected day.
    assert "target_date_exists" not in bronze
    assert "skip_if_exists" not in bronze


def test_generated_cli_has_no_duplicate_target_date_switch(
    spec: scaffold.ScaffoldSpec,
) -> None:
    cli = scaffold.render(spec)[f"src/cli/commands/{DATASET}.py"]

    assert "allow-duplicate-target-date" not in cli
    assert "skip_if_exists" not in cli


def test_generated_bronze_test_covers_the_row_comparison(
    spec: scaffold.ScaffoldSpec,
) -> None:
    text = scaffold.render(spec)[
        f"tests/pipeline/{DATASET}/test_raw_to_bronze_{DATASET}.py"
    ]

    assert "changed_rows" in text


def test_generated_cli_uses_the_bucket_default_function_not_a_removed_constant(
    spec: scaffold.ScaffoldSpec,
) -> None:
    cli = scaffold.render(spec)[f"src/cli/commands/{DATASET}.py"]

    assert "from cli.defaults import default_bucket" in cli
    assert "DEFAULT_BUCKET" not in cli


def test_generated_raw_test_routes_the_conditional_log_io(
    spec: scaffold.ScaffoldSpec,
) -> None:
    text = scaffold.render(spec)[
        f"tests/pipeline/{DATASET}/test_source_to_raw_{DATASET}.py"
    ]

    assert "route_conditional_io" in text
