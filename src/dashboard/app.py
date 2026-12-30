"""The gold dashboard: two pages, prices and the power system behind them.

Run it with ``streamlit run src/dashboard/app.py``. It asks the
catalog where each gold table is, then reads it off object storage, so it needs
the same AWS_* and BASIN_* environment as the pipelines; read-only tokens do.

Design: docs/design/dashboard-power-system.md.
"""

from __future__ import annotations

import streamlit as st

from dashboard import power_page, price_page

PRICE_TITLE = "JEPX スポット価格"

st.set_page_config(page_title="VoltLake", layout="wide")

st.navigation(
    [
        st.Page(price_page.render, title=PRICE_TITLE, default=True),
        st.Page(power_page.render, title="需給と停止", url_path="power"),
        # The default page answers only at the root, whatever url_path it is
        # given, so /prices needs an entry of its own.
        st.Page(
            price_page.render,
            title=PRICE_TITLE,
            url_path="prices",
            visibility="hidden",
        ),
    ]
).run()
