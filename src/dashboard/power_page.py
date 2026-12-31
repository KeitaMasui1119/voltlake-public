"""The power system page: what stood behind the price of an area.

One area and one fiscal year, chosen once at the top, scope the first three
tabs; the forecast error tab compares every area over the whole period.
"""

from __future__ import annotations

from datetime import UTC, date, datetime

import polars as pl
import streamlit as st

from common.timezones import JST
from dashboard import power_charts, power_queries
from dashboard.common_page import get_connection, table_view
from dashboard.power_queries import gold_relation

DEFAULT_AREA = "tokyo"
NO_DATA = "この年度・エリアの組み合わせにはデータがありません。"


@st.cache_data(ttl=3600)
def load_choices() -> tuple[list[str], list[int], int | None]:
    market = gold_relation("area_market_daily")
    areas = power_queries.fetch_market_areas(get_connection(), market_relation=market)
    years, latest = power_queries.fetch_fiscal_years(
        get_connection(),
        market_relation=market,
        outage_relation=gold_relation("hjks_outage_daily"),
    )
    return areas, years, latest


@st.cache_data(ttl=3600)
def load_market_days(fiscal_year: int, area_name: str) -> pl.DataFrame:
    return power_queries.fetch_market_days(
        get_connection(),
        market_relation=gold_relation("area_market_daily"),
        fiscal_year=fiscal_year,
        area_name=area_name,
    )


@st.cache_data(ttl=3600)
def load_outage_days(fiscal_year: int, area_name: str) -> pl.DataFrame:
    return power_queries.fetch_outage_days(
        get_connection(),
        outage_relation=gold_relation("hjks_outage_daily"),
        fiscal_year=fiscal_year,
        area_name=area_name,
    )


@st.cache_data(ttl=3600)
def load_source_shares(fiscal_year: int, area_name: str) -> pl.DataFrame:
    return power_queries.fetch_source_shares(
        get_connection(),
        supply_relation=gold_relation("area_supply_demand_daily"),
        fiscal_year=fiscal_year,
        area_name=area_name,
    )


@st.cache_data(ttl=3600)
def load_forecast_errors() -> pl.DataFrame:
    return power_queries.fetch_forecast_errors(
        get_connection(), usage_relation=gold_relation("power_usage_daily")
    )


def _today() -> date:
    return datetime.now(UTC).astimezone(JST).date()


def render_market_days(fiscal_year: int, area_name: str) -> None:
    frame = load_market_days(fiscal_year, area_name)
    if frame.is_empty():
        st.info(f"{NO_DATA}価格と需給は 2024-04-01 から載っています。")
        return
    st.plotly_chart(power_charts.build_market_panels(frame), width="stretch")
    st.caption(
        "需要と再エネは、1 日分（48 コマ）そろった日だけを載せる。"
        "そろわない日は線が切れる。"
        "停止出力は、その日に止まっているか出力を下げている分の合計。"
    )
    table_view(frame, "価格と需給")


def render_outage_days(fiscal_year: int, area_name: str) -> None:
    frame = load_outage_days(fiscal_year, area_name)
    if frame.is_empty():
        st.info(NO_DATA)
        return
    st.plotly_chart(
        power_charts.build_outage_kinds(frame, today=_today()), width="stretch"
    )
    st.caption(
        "発電情報公開システム (HJKS) に公表された停止。今日より右は、公表済みの予定。"
        "いま続いている計画外停止は復旧予定日まで載るが、これから起きる分は載らないので、"
        "先の日ほど少なく見える。"
    )
    table_view(frame, "停止出力")


def render_source_shares(fiscal_year: int, area_name: str) -> None:
    frame = load_source_shares(fiscal_year, area_name)
    if frame.is_empty():
        st.info(f"{NO_DATA}九州は、電源別の実績を取り込んでいません。")
        return
    st.plotly_chart(power_charts.build_source_shares(frame), width="stretch")
    st.caption(
        "その月の発電量 ÷ その月の需要。"
        "ほかのエリアへ送る分があると、合計は 100% を超える。"
        "連系線・揚水・蓄電池は含まない。"
    )
    table_view(frame, "電源構成")


def render_forecast_errors() -> None:
    frame = load_forecast_errors()
    if frame.is_empty():
        st.info("データがありません。")
        return
    st.plotly_chart(power_charts.build_forecast_errors(frame), width="stretch")
    st.caption(
        "前日に公表された最大電力の予想と、当日の実績の差（絶対値）の月平均。"
        f"色は 0〜{power_charts.ERROR_CLIP_PCT:.0f}% でクリップし、"
        f"最も大きい月は {frame['mean_abs_error_pct'].max():.1f}%。"
        "取り込んでいる期間はエリアごとに違い、空白の月と載っていないエリアは、"
        "前日のうちに公表された予想がない。"
    )
    table_view(frame, "需要予想の誤差")


def render() -> None:
    st.title("需給と停止")
    try:
        areas, fiscal_years, latest_priced = load_choices()
    except Exception as error:
        st.error(
            "gold テーブルを読めませんでした。オブジェクトストレージに接続できること、"
            f"AWS_* 環境変数が設定されていることを確認してください。\n\n{error}"
        )
        return
    if not areas or not fiscal_years:
        st.warning(
            "gold テーブルが空です。`run-gold-orchestrator` を実行してください。"
        )
        return

    left, right = st.columns(2)
    area = str(
        left.selectbox(
            "エリア",
            areas,
            index=areas.index(DEFAULT_AREA) if DEFAULT_AREA in areas else 0,
            key="power_area",
        )
    )
    fiscal_year = int(
        right.selectbox(
            "年度",
            fiscal_years,
            index=fiscal_years.index(latest_priced)
            if latest_priced in fiscal_years
            else 0,
            key="power_year",
        )
    )

    market_tab, outage_tab, source_tab, error_tab = st.tabs(
        ["価格と需給", "停止出力", "電源構成", "需要予想の誤差（全エリア）"]
    )
    with market_tab:
        render_market_days(fiscal_year, area)
    with outage_tab:
        render_outage_days(fiscal_year, area)
    with source_tab:
        render_source_shares(fiscal_year, area)
    with error_tab:
        render_forecast_errors()
