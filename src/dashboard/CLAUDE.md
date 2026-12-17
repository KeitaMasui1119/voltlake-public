# src/dashboard

Streamlit app over gold. `queries.py` (DuckDB reads) and `charts.py` (Plotly figures) are Streamlit-free so they can be tested without a server; `app.py` is glue. Palette and its validation rationale live in `theme.py` — three categorical slots is a hard cap, and colour follows the entity rather than its rank.
