"""Task definitions shared by local runs and CI.

The point is that `nox -s lint` here and the `lint` job in ci.yml run the same
command. Before this file existed the CI job held the only copy of each
invocation, so a flag drifted the moment someone typed a shorter version
locally -- and the shorter version is the one that passes.

Sessions reuse the project virtualenv rather than building their own: uv
already resolves and pins everything through uv.lock, and a second environment
per session would install the same packages again from a different resolver.

    uv run nox              # lint, format check, typecheck, tests
    uv run nox -s test      # one session
    uv run nox -s fmt       # rewrite files instead of checking them
    uv run nox -s audit     # known vulnerabilities in the locked dependencies
"""

from __future__ import annotations

import nox

nox.options.default_venv_backend = "none"
nox.options.sessions = [
    "lint",
    "format_check",
    "typecheck",
    "test",
    "worker",
    "audit",
]

PYTHON_PATHS = ("src/", "tests/", "tools/")

# Its rules are in src/dbt/voltlake/.sqlfluff.
DBT_MODELS_DIR = "src/dbt/voltlake/models"

# The one non-Python piece: a Cloudflare Worker (issue #178). Plain JavaScript
# with no dependencies at test time, so the session needs only `node`.
WORKER_DIR = "infra/cloudflare/jma-dispatch"

# Keep in step with the `test` job in .github/workflows/ci.yml. Branch coverage
# is on because an untaken else-path is where this pipeline's bugs live; the
# floor sits just under the current measurement and ratchets up as the untested
# surface shrinks.
COVERAGE_FLOOR = "71"

# Known vulnerabilities that have no fixed release yet, by advisory ID (issue
# #158). Add one only together with an issue that tracks it, and name that
# issue in a comment beside the ID. Each is passed as --ignore-until-fixed, never
# --ignore: the entry stops applying by itself the day a fix ships, so the
# audit goes red again until uv.lock is upgraded and the entry is removed.
AUDIT_IGNORE_UNTIL_FIXED: tuple[str, ...] = (
    "GHSA-rr9w-vmjp-9cg9",  # Pillow ImageMath, no fix yet (issue #34)
    "GHSA-fhjh-xqqj-cjf5",  # LightGBM loading a crafted model (issue #103)
)


@nox.session
def lint(session: nox.Session) -> None:
    """Ruff lint, including the S (bandit) security rules, and SQLFluff on dbt."""
    session.run("ruff", "check", *PYTHON_PATHS, external=True)
    session.run("sqlfluff", "lint", DBT_MODELS_DIR, external=True)


@nox.session(name="format_check")
def format_check(session: nox.Session) -> None:
    """Fail if anything is unformatted. `fmt` is the one that rewrites."""
    session.run("ruff", "format", "--check", *PYTHON_PATHS, external=True)


@nox.session
def fmt(session: nox.Session) -> None:
    """Rewrite files: format, then apply the fixable lint rules."""
    session.run("ruff", "format", *PYTHON_PATHS, external=True)
    session.run("ruff", "check", "--fix", *PYTHON_PATHS, external=True)


@nox.session
def typecheck(session: nox.Session) -> None:
    """Pyright over the paths pyrightconfig.json names."""
    session.run("pyright", external=True)


@nox.session
def test(session: nox.Session) -> None:
    """Unit tests with the coverage gate. Excludes integration by default.

    Pass positional args through, e.g. `nox -s test -- -k jepx -x`.

    Runs in parallel: the gold tests each start dbt, and one at a time the
    suite took 8 minutes on a 16-core machine against 2 with eight workers.
    Capped at eight, because each worker loads Polars, DuckDB and Iceberg.
    `-- -n 0` runs it in one process, which `--pdb` needs.
    """
    session.run(
        "pytest",
        "-m",
        "not integration",
        "-n",
        "auto",
        "--maxprocesses=8",
        "--dist=worksteal",
        "--cov=src",
        "--cov-branch",
        "--cov-report=term-missing",
        f"--cov-fail-under={COVERAGE_FLOOR}",
        *session.posargs,
        external=True,
    )


@nox.session
def worker(session: nox.Session) -> None:
    """Unit tests of the Cloudflare Worker that dispatches the JMA workflow."""
    session.chdir(WORKER_DIR)
    session.run("node", "--test", external=True)


@nox.session
def audit(session: nox.Session) -> None:
    """Fail on any known vulnerability in uv.lock or the Worker's npm lockfile.

    Every dependency group is audited: uv resolves one version per package
    across all groups, so a vulnerable pin in any of them holds the same
    package back for the runtime too. Queries OSV, so it needs the network.
    """
    ignores = [f"--ignore-until-fixed={vuln}" for vuln in AUDIT_IGNORE_UNTIL_FIXED]
    session.run("uv", "audit", "--locked", *ignores, external=True)
    session.chdir(WORKER_DIR)
    session.run("npm", "audit", "--audit-level=low", external=True)


@nox.session
def integration(session: nox.Session) -> None:
    """The tests PR CI does not run: R2 storage-path checks over the network.

    Needs the R2_* variables (.env.example); the fixtures skip without them.
    .github/workflows/integration.yml runs this nightly. These cover boto3,
    PyIceberg and DuckDB against R2, not a pipeline end-to-end run -- so a
    green result here is not evidence the pipeline ingests either.
    """
    session.run("pytest", "-m", "integration", *session.posargs, external=True)
