"""What the dashboard's pages share: the DuckDB connection and the table view."""

from __future__ import annotations

import duckdb

# Not used here, but it must be loaded before any page draws. Streamlit imports
# pandas on first use, and Plotly takes it from sys.modules without waiting for
# that import to finish, so two sessions opening at once broke the price page.
import pandas  # noqa: F401
import polars as pl
import streamlit as st

from common.duckdb_utils import create_duckdb_connection


@st.cache_resource
def _get_database() -> duckdb.DuckDBPyConnection:
    """One DuckDB connection for the app; S3 settings come from the env."""
    return create_duckdb_connection()


def get_connection() -> duckdb.DuckDBPyConnection:
    """A cursor for one query: Streamlit runs each session on its own thread."""
    return _get_database().cursor()


def table_view(frame: pl.DataFrame, label: str) -> None:
    """Ship the table alongside every chart.

    The palette validator flags one series colour as sub-3:1 on the light
    surface, and its documented relief is visible labels plus a table view.
    """
    with st.expander(f"{label}（表で見る）"):
        st.dataframe(frame, width="stretch")
