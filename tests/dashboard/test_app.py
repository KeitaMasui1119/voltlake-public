"""The dashboard's entry point: which addresses open a page, and a safe start."""

from __future__ import annotations

import subprocess
import sys
from typing import Any

import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from common.repo_paths import REPO_ROOT
from dashboard import price_page

APP = REPO_ROOT / "src" / "dashboard" / "app.py"


def _registered_pages(monkeypatch: pytest.MonkeyPatch) -> list[Any]:
    """The pages app.py hands to ``st.navigation``, with the real one still run."""
    registered: list[Any] = []
    navigation = st.navigation

    def record(pages: list[Any], **kwargs: Any) -> Any:
        registered.extend(pages)
        return navigation(pages, **kwargs)

    monkeypatch.setattr(st, "navigation", record)
    monkeypatch.setattr(price_page, "load_areas", list)
    monkeypatch.setattr(price_page, "load_fiscal_years", list)
    app = AppTest.from_file(str(APP), default_timeout=30).run()
    assert not app.exception
    assert "JEPX" in app.title[0].value
    return registered


def test_every_page_opens_by_its_own_address(monkeypatch: pytest.MonkeyPatch) -> None:
    pages = _registered_pages(monkeypatch)

    # The default page only ever answers at the root, whatever url_path it is
    # given, so the price page needs a second entry to answer at /prices.
    assert {page.url_path for page in pages} == {"", "prices", "power"}


def test_the_menu_lists_each_page_once(monkeypatch: pytest.MonkeyPatch) -> None:
    pages = _registered_pages(monkeypatch)

    titles = [page.title for page in pages if page.visibility == "visible"]
    assert titles == ["JEPX スポット価格", "需給と停止"]


def test_pandas_is_loaded_before_a_page_draws() -> None:
    """Two sessions opening at once must not catch pandas half imported.

    Streamlit imports pandas on first use, and Plotly takes whatever is in
    ``sys.modules`` without waiting for that import to finish.
    """
    code = (
        "import sys; import dashboard.common_page; "
        "sys.exit(0 if 'pandas' in sys.modules else 1)"
    )
    result = subprocess.run(  # noqa: S603 -- a literal, run by this interpreter
        [sys.executable, "-c", code],
        cwd=REPO_ROOT / "src",
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert result.returncode == 0, result.stderr


def test_the_price_page_loads_without_the_forecast_models() -> None:
    """The battery tab reuses the analysis code, but not its scikit-learn.

    Every tab is drawn on each visit, so the page would wait for that import.
    """
    code = (
        "import sys; import dashboard.price_page; "
        "sys.exit(1 if 'sklearn' in sys.modules else 0)"
    )
    result = subprocess.run(  # noqa: S603 -- a literal, run by this interpreter
        [sys.executable, "-c", code],
        cwd=REPO_ROOT / "src",
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )

    assert result.returncode == 0, result.stderr
