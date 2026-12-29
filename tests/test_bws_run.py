"""tools/secrets/bws-run.sh, against a stand-in `bws` on PATH.

The real Bitwarden CLI is never called: the stub injects one fake secret the
way `bws run` does (an environment variable named after the key) and answers
`bws secret list` with fixed JSON. No real secret is involved anywhere.
"""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

import pytest

from common.repo_paths import REPO_ROOT

SCRIPT = REPO_ROOT / "tools" / "secrets" / "bws-run.sh"

FAKE_BWS = r"""#!/usr/bin/env bash
set -euo pipefail
case "$1" in
  run)
    # bws-run.sh calls: bws run --shell bash -- "<command>"
    [ "$2" = "--shell" ] && [ "$3" = "bash" ] && [ "$4" = "--" ] || exit 64
    [ -n "${BWS_ACCESS_TOKEN:-}" ] || exit 65
    export FAKE_SECRET="from-bitwarden"
    exec bash -c "$5"
    ;;
  secret)
    echo '[{"key": "AWS_ACCESS_KEY_ID", "value": "x"},'
    echo ' {"key": "ONLY_IN_BW", "value": "y"}]'
    ;;
esac
"""

EXAMPLE = """# comment=not a name
AWS_ENDPOINT_URL=
AWS_REGION=auto
AWS_ACCESS_KEY_ID=
PYTHONPATH=src
"""

BASH = shutil.which("bash")

pytestmark = pytest.mark.skipif(BASH is None, reason="needs bash")


@pytest.fixture
def env(tmp_path: Path) -> dict[str, str]:
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    fake = bin_dir / "bws"
    fake.write_text(FAKE_BWS, encoding="utf-8")
    fake.chmod(0o755)
    example = tmp_path / "env.example"
    example.write_text(EXAMPLE, encoding="utf-8")
    base = {
        k: v
        for k, v in os.environ.items()
        if not k.startswith(("AWS_", "BWS_", "BW_", "PYTHONPATH"))
    }
    return {
        **base,
        "PATH": f"{bin_dir}{os.pathsep}{base['PATH']}",
        "VOLTLAKE_ENV_EXAMPLE": str(example),
        "BWS_ACCESS_TOKEN": "fake-token",
        "BW_SESSION": "fake-session",
    }


def _run(env: dict[str, str], *args: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(  # noqa: S603 -- fixed script, test-controlled args
        [str(BASH), str(SCRIPT), *args],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


def test_injects_the_secret_and_the_defaults(env: dict[str, str]) -> None:
    result = _run(env, "bash", "-c", 'echo "$FAKE_SECRET $AWS_REGION $PYTHONPATH"')

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "from-bitwarden auto src"


def test_a_set_variable_wins_over_the_default(env: dict[str, str]) -> None:
    result = _run({**env, "AWS_REGION": "us-east-1"}, "bash", "-c", "echo $AWS_REGION")

    assert result.stdout.strip() == "us-east-1"


def test_the_tokens_do_not_reach_the_command(env: dict[str, str]) -> None:
    result = _run(env, "bash", "-c", 'echo "[${BWS_ACCESS_TOKEN:-}][${BW_SESSION:-}]"')

    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "[][]"


def test_arguments_keep_spaces_and_quotes(env: dict[str, str]) -> None:
    result = _run(env, "--", "printf", "%s|", "a b", "it's", "$HOME")

    assert result.stdout == "a b|it's|$HOME|"


def test_no_token_stops_before_bws(env: dict[str, str]) -> None:
    del env["BWS_ACCESS_TOKEN"]
    del env["BW_SESSION"]

    result = _run(env, "true")

    assert result.returncode == 1
    assert "no access token" in result.stderr


def test_check_lists_names_only(env: dict[str, str]) -> None:
    result = _run(env, "--check")

    assert result.returncode == 0, result.stderr
    missing, extra = result.stdout.split("Not in .env.example")
    assert "AWS_ENDPOINT_URL" in missing
    assert "AWS_ACCESS_KEY_ID" not in missing
    assert "ONLY_IN_BW" in extra
    # Settings with a value are not secrets, and no value is ever printed.
    assert "AWS_REGION" not in result.stdout
    assert '"x"' not in result.stdout
    assert '"y"' not in result.stdout
