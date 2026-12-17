from __future__ import annotations

import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

SRC = Path(__file__).resolve().parents[1] / "src"
if str(SRC) not in sys.path:
    sys.path.insert(0, str(SRC))

# Shared test doubles (tests/_storage_doubles.py) import as top-level modules.
TESTS = Path(__file__).resolve().parent
if str(TESTS) not in sys.path:
    sys.path.insert(0, str(TESTS))


@pytest.fixture(autouse=True)
def _unset_target_catalog(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep a developer's VOLTLAKE_CATALOG out of the tests.

    A shell pointed at the sandbox would otherwise change every default the CLI
    tests assert. A test that needs the variable sets it itself.
    """
    monkeypatch.delenv("VOLTLAKE_CATALOG", raising=False)


@pytest.fixture(autouse=True)
def _no_http_retry_pause(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep the HTTP retry pause out of the tests.

    A fake session that answers 5xx or drops the connection now makes the
    scraper retry, and the pause between tries would really sleep (about 6s).
    Only the scraper's own clock is replaced -- the global ``time.sleep`` stays
    real, and a test that asserts the pauses patches ``http_scraper.time.sleep``.
    """
    from common import http_scraper

    monkeypatch.setattr(http_scraper, "time", SimpleNamespace(sleep=lambda _: None))
