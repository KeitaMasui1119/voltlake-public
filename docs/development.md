# Development

How to set up the project, how the code is laid out, and the gates every change
passes. Commands for running the pipeline are in [`commands.md`](commands.md).

## Environment Setup

1. Work directly on the host (WSL or Linux) with `uv`. No container and no
	local storage service is needed: storage is R2, reached through the `AWS_*`
	variables in step 4, and every path resolves from the repo root.

	This is the only supported setup. The dev container and the local RustFS
	service it ran beside were removed in issue #119, and the `prd` / `dashboard`
	images (Dockerfile, compose.yaml, deploy.yml) on 2026-11-03: nothing ran
	them. Docker is not used anywhere.

2. Install dependencies:

	```bash
	uv sync --locked
	```

	`--locked` fails when `uv.lock` no longer matches `pyproject.toml`, which is
	what CI does as well -- a dependency edit that never got relocked should be
	an error, not a silent re-resolve. Drop the flag only when you intend to
	update the lock.

	The environment is `.venv` in the repo; the shared VS Code and Zed settings
	point the interpreter at it, so the editor and `uv run` cannot end up using
	different environments.

3. Install the pre-commit hooks:

	```bash
	uv run pre-commit install
	```

	Re-run it by hand if the virtualenv is ever recreated somewhere else:
	`.git/hooks/pre-commit` is generated with an absolute interpreter path
	baked in, and fails with `pre-commit not found` once that path stops
	existing.

4. Supply the S3-compatible credentials and endpoint. The preferred way keeps
	them in Bitwarden Secrets Manager and runs commands through
	`tools/secrets/bws-run.sh` (`docs/secrets.md`); the fallback is to copy
	`.env.example` to `.env` and fill it in. Either way, locally these are the
	read-only token:

	- `AWS_ACCESS_KEY_ID`
	- `AWS_SECRET_ACCESS_KEY`
	- `AWS_REGION`
	- `AWS_ENDPOINT_URL`

	These four are the only thing that decides which object storage the
	pipeline talks to -- boto3, DuckDB, PyIceberg and dbt all read them -- so
	pointing at a different S3-compatible store is a matter of changing them,
	not the code.

## Python 3.14, and when to move again

PyIceberg, Polars and DuckDB carry every silver and gold transform, so the
Python version follows them. The project moved from 3.13 to 3.14 once all
three published 3.14 wheels (PyIceberg 0.12.0, DuckDB 1.4.2, Polars via its
abi3 wheels), and the catalog and gold reads were checked against the 3.13
results before the switch. `requires-python`
on each is loose enough that a resolver will happily install them under a
newer Python before they support it, which would put the core of the pipeline
on wheels their own CI never tested -- so 3.15 waits until all three ship for
it.

`.python-version` is the source of truth -- CI reads it through
`.github/actions/setup-python-with-uv` rather than repeating the number.
`ruff.toml`'s `target-version` and `pyrightconfig.json`'s `pythonVersion` are
separate declarations that have to
be kept in agreement by hand. Renovate is configured not to propose Python
updates at all, so this does not resurface as a recurring PR.

## Adding a dataset

For a source that publishes one CSV per calendar year (the shape the Tohoku,
Chugoku and Shikoku `supply_demand_actuals` share), generate the starting files
instead of copying a sibling by hand:

```bash
uv run python tools/scaffold/new_dataset.py \
	--dataset example_area_demand \
	--url-template 'https://example.invalid/demand/juyo_{year}.csv' \
	[--encoding cp932] [--header-skip-rows 1]
```

A further company of a source that already has a company table (such as
`supply_demand_actuals`) is a row in that table, not a new dataset.

It writes nine files (raw, bronze and silver modules, a `cli/commands/` module,
both schema CSVs, three test files), refuses to overwrite any of them, and
prints the steps it leaves to you: resolving the `TODO`s (the column mapping and
the file's quirks start from `supply_demand_actuals`), registering the commands,
creating the tables, formatting with `uv run nox -s fmt`, and the docs.

The generated code names no bucket or catalog -- they are required arguments --
and `tests/test_no_hardcoded_environment_names.py` stops new literals from
appearing in `src/`. A source keyed by date, or not CSV, is not covered. Design:
`docs/design/dataset-scaffold.md`.

## Code Structure

- `src/main.py`: thin CLI entry point -- builds the parser from `src/cli/`'s
	command registry and dispatches to the matching handler, execution flow only
- `src/cli/`: argparse wiring, split out of `main.py`. `commands/*.py` (one file per dataset:
	`jepx.py`, `jma.py`, `occto.py`, `power_usage.py`, `supply_demand.py`,
	`silver_admin.py`, `storage.py`) each build a list of `CommandSpec`s; `commands/__init__.py`
	concatenates them into `ALL_COMMANDS`. `registry.py` turns that list into the
	actual argparse parser and dispatch table; `args.py` holds `add_argument()`
	helpers shared across commands; `dates.py` / `defaults.py` /
	`scraping.py` hold the remaining cross-command helpers extracted the same way
- `src/orchestration/`: end-to-end pipeline orchestrators, one per dataset that has one (`pl_<pipeline>.py`), and the run log
- `src/pipeline/<source>/`: one folder per data source, named after the first segment
	of its raw keys (`raw/<source>/...`): `jepx`, `occto`, `area_supply_demand`,
	`supply_demand_actuals`, `power_usage`, `hjks`, `jma`. The file name says the layer:
	- `source_to_raw_<dataset>.py`: HTTP scraping and raw-layer upload
	- `raw_to_bronze_<dataset>.py`: raw-to-bronze ingestion
	- `bronze_to_silver_<dataset>.py`: bronze-to-silver DuckDB transforms
	- `silver_to_gold_<dataset>.py`: silver-to-gold aggregation (JEPX only)
	- `*_common.py`: what the source's layers share (company table, fiscal year, ...)

	A source never imports from another source's folder
	(`tests/test_pipeline_layout.py`); what two of them need goes in `src/common/`
- `src/common/`: dataset-agnostic shared primitives (`BaseHttpScraper`, `ObjectStorageClient`,
	Polars/DuckDB utilities, the window-replace silver write path, `common/iceberg/`
	catalog+schema+maintenance helpers) -- anything dataset-specific belongs under `src/pipeline/` instead
- `src/setup/`: infra provisioning (bucket creation, `manage_iceberg.py` admin CLI --
	`build_parser()` / `handle_namespace()` / `handle_table()` are split out and
	independently testable; see `tests/setup/`)
- `src/dbt/voltlake/`: dbt project that builds the gold tables other than JEPX's,
	in a throwaway DuckDB file; `orchestration/pl_gold.py` publishes them to Iceberg
	only when every data test passed ([design](design/gold-dbt.md)). `nox -s lint`
	runs SQLFluff over its models
- `src/analysis/`: read-only analyses of the gold tables, outside the pipeline. JEPX price analysis: [`docs/analysis/jepx/`](analysis/jepx/README.md)
- `notebooks/`: ad-hoc analysis notebooks (not part of the production path). Start a new one by copying `notebooks/_template.ipynb` (read-only Gold query, source line, parameters cell); the `nbstripout` pre-commit hook removes cell outputs on commit
- `tests/`: pytest tests mirroring `src/`'s package layout (`pipeline/`,
	`orchestration/`, `common/`, `dashboard/`, `setup/`, one file per module).
	`integration` marks a test that needs object storage/Iceberg/DuckDB-on-storage;
	everything else is `unit` by default -- see Quality Gates below for how CI
	and `nox` use the split

Issue and pull request numbers written in the docs and comments before 2026-12-18 (up to `#275`)
belong to the repository this one was published from. They do not match the numbers here.

## Pipeline Design Notes

The project uses a Python module + CLI orchestration model instead of notebook-first orchestration.

Mapping from the notebook-based model to this repository:

| Practice | Repository pattern |
|---|---|
| Databricks Notebook | Python module / function |
| Azure Data Factory Pipeline | CLI orchestration layer |
| Pipeline parameters | CLI args / config |
| Secrets / Linked Services | `.env` + config |

Implementation guidance:

- Keep each task as a reusable Python module or function.
- Keep orchestration thin and push business logic into testable modules.
- Use the Bronze layer for string-preserving ingestion only.
- Use the Silver layer for casting, timestamp derivation, and deduplication.
- Namespace tables as `{layer}.{table_name}` (e.g. `bronze.jepx_spot_price`,
	`silver.power_usage_hokuriku_hourly`) -- flat, underscore-joined names, not
	nested namespaces.

## Development Rules

- Use feature branches for each task; avoid direct work on `main`
- Keep orchestration separated from reusable processing logic
- Prefer dependency injection (pass clients/catalog to functions)
- Validate touched files with narrow checks first:

```bash
uv run ruff check <changed paths>
```

## Quality Gates

Three layers, each catching what the previous one cannot.

### pre-commit (local, on every commit)

```bash
uv run pre-commit run --all-files   # run the whole set by hand
```

| Hook | Covers |
|---|---|
| `end-of-file-fixer`, `trailing-whitespace` | whitespace hygiene |
| `check-json`, `check-toml`, `check-yaml`, `check-xml` | config files parse |
| `detect-private-key` | keys committed by accident |
| `ruff`, `ruff-format` | Python lint, format, security (`S`, the bandit port), and complexity (`C90`, max 10) |
| `actionlint` | GitHub Actions workflow files |
| `pyright` | static types |
| `pytest` | unit tests -- **manual stage only**, run with `pre-commit run pytest --hook-stage manual` |

The ruff pin appears twice, in `pyproject.toml` and as the `ruff-pre-commit`
rev. They must move together: pre-commit runs ruff from its own isolated
environment, so a drift means the hook guarding a commit and the CI guarding a
merge enforce different rules. Renovate groups the two for this reason.

Security linting runs through ruff's `S` rules rather than a separate bandit
install -- `S` *is* bandit, ported. One rule is switched off: `S608` fires on
all 45 of the silver/gold DuckDB queries, which interpolate Iceberg table and
column names from the schema CSVs and bound literals like a fiscal year. The
one caller-supplied fragment is a table location (`--bronze-location`, …), and
every `iceberg_scan('…')` is built by `common/duckdb_utils.iceberg_scan_relation()`,
which refuses anything but a plain `s3://` path (issue #175). Everything else
in the set stays on, including `S602`, which is the rule that catches a real
shell injection. Should a query ever take any other caller-supplied fragment,
drop the `S608` entry from `ruff.toml` and annotate the safe sites individually
instead.

### GitHub Actions (on push and pull request to `main`)

`ci.yml` runs seven jobs: `lint`, `format`, `typecheck`, `test`, `worker`,
`audit` and `actionlint`. All but `actionlint` share
`.github/actions/setup-python-with-uv`, which reads `.python-version`, installs
uv with caching and runs `uv sync --locked`, and each one delegates to a nox
session (`uv run nox -s lint`, `-s test`, …) rather than spelling the command
out. `noxfile.py` is where the flags live, so what CI enforces and what you get
locally cannot drift apart -- see Task runner below.

There is no image build or deploy step. The `prd` / `dashboard` Docker images
were built and pushed to GHCR on every merge until 2026-11-03, but nothing
pulled them, so the Dockerfile and `deploy.yml` were removed; git history has
them if a VM deployment ever needs an image.

The `test` job enforces a coverage floor with `--cov-fail-under=91`, measured
with `--cov-branch`. That is 1 point below the 92.2% measured on 2026-12-31
(92.5% in CI), not a target. It stood at 71 until then, under the first
measurement of 71.81%, and is raised when the measured figure has moved well
above it. The floor exists to catch regressions, not to describe what "good"
looks like.

That first number was lower than the line-only figure it replaced (75.01%) because
branch coverage is the stricter measure, not because coverage fell. Line
coverage marks an `if` covered as soon as either side runs; branch coverage
wants both. The paths that go untaken are where this pipeline's bugs have
actually lived -- a scope filter that matched nothing, a date column that
stopped parsing -- so the stricter measure is the one worth gating on.
`.coveragerc` holds the settings.

`pytest -m "not integration"` skips the tests that need real R2, but not the
end-to-end tests in `tests/e2e/`: they run the JEPX pipeline (source -> raw ->
bronze -> silver -> gold) against an in-process moto S3 server, replacing only
the HTTP download with a canned CSV. The other datasets are covered from the
download to silver too, and every dbt gold table is built from hand-written
silver rows (issue #120). What a green CI run cannot see is a source that changed its
format, and R2-specific behaviour -- the weekly
run below covers that. The coverage number does not include the
integration-marked tests that exercise `common/storage_client.py`, so its low
line in the report is an artifact of the CI-only run, not a real gap.

`integration.yml` runs those tests weekly (Monday 03:17 JST, or by hand from the
Actions tab) against R2, using the `R2_ENDPOINT_URL` / `R2_ACCESS_KEY_ID` /
`R2_SECRET_ACCESS_KEY` repository secrets; it fails rather than going green
when they are missing. Locally, `uv run nox -s integration` with the same
`R2_*` in `.env`. Every one of them is an R2 storage-path check in the shared
verification bucket `jp-power-grid-r2-poc`; the pipeline itself is covered by
`tests/e2e/` in PR CI, not here.

### Task runner

```bash
uv run nox                 # lint, format check, typecheck, test
uv run nox -s test         # one session
uv run nox -s test -- -k jepx -x   # extra pytest args pass through
uv run nox -s fmt          # rewrite files instead of checking them
uv run nox -s integration  # R2 storage checks PR CI skips; needs R2_* (see above)
```

Sessions run against the project virtualenv (`default_venv_backend = "none"`)
rather than building one each. uv already pins everything through `uv.lock`, and
a per-session environment would reinstall the same packages from a second
resolver.

### Renovate (weekly)

`renovate.json` splits automerge by blast radius, which follows directly from
the gap above:

| Scope | Behaviour |
|---|---|
| GitHub Actions (minor/patch/digest) | grouped, automerged -- CI failing *is* the test |
| dev dependencies (minor/patch) | grouped, automerged -- build-only, no data path |
| `polars`, `pyiceberg`, `duckdb`, `pyarrow`, `boto3`, dbt | PR for review, held 7 days after release |
| `python` | updates disabled entirely (see the ceiling above) |

Lock file maintenance runs monthly and is never automerged.

> Renovate does nothing until its GitHub App is installed on the repository.
