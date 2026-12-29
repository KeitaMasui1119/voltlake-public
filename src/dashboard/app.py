"""The gold dashboard: two pages, prices and the power system behind them.

Run it with ``streamlit run src/dashboard/app.py``. It reads the gold tables
straight off object storage, so the same AWS_* environment the pipelines use is
all it needs -- no Iceberg catalog, because ``iceberg_scan`` resolves a table
from its location.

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
