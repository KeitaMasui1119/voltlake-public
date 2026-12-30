"""The JEPX price page: six views over the JEPX gold tables.

Five views, one per finding the gold tables were built to carry, and what a
battery could make of the prices:

1. a price heatmap over delivery date x time code, from the interval fact
2. the market splitting rate per fiscal year and area, from the daily table
3. the intraday price curve, from the period profile
4. the monthly price trend with its 5th-95th percentile band, from the monthly table
5. price spike / floor events per month and the event list, from the events table
6. the income of a battery run on two simple plans, next to the most it could
   have earned, computed from the interval fact (``battery_income.py``)

This module is only glue: fetching lives in ``queries.py`` and figures in
``charts.py``, both free of Streamlit so they can be tested and screenshotted
without a server.
"""

from __future__ import annotations

import polars as pl
import streamlit as st

from analysis.jepx.battery import CEILING, DAILY_KWH, Battery
from dashboard import battery_income, charts, queries
from dashboard.common_page import get_connection, table_view
from dashboard.theme import MAX_SERIES

DAY_TYPES = {"平日": "weekday", "休日 (土日祝)": "holiday"}
BATTERY = Battery()


@st.cache_data(ttl=3600)
def load_areas() -> list[str]:
    return queries.fetch_areas(
        get_connection(), daily_relation=queries.iceberg(queries.gold_daily_location())
    )


@st.cache_data(ttl=3600)
def load_fiscal_years() -> list[int]:
    return queries.fetch_fiscal_years(
        get_connection(), daily_relation=queries.iceberg(queries.gold_daily_location())
    )


@st.cache_data(ttl=3600)
def load_price_heatmap(fiscal_year: int, area_name: str) -> pl.DataFrame:
    return queries.fetch_price_heatmap(
        get_connection(),
        area_spread_relation=queries.iceberg(queries.gold_area_spread_location()),
        fiscal_year=fiscal_year,
        area_name=area_name,
    )


@st.cache_data(ttl=3600)
def load_split_rate_matrix() -> pl.DataFrame:
    return queries.fetch_split_rate_matrix(
        get_connection(), daily_relation=queries.iceberg(queries.gold_daily_location())
    )


@st.cache_data(ttl=3600)
def load_intraday_profile(
    area_name: str, day_type: str, fiscal_years: tuple[int, ...]
) -> pl.DataFrame:
    return queries.fetch_intraday_profile(
        get_connection(),
        profile_relation=queries.iceberg(queries.gold_profile_location()),
        area_name=area_name,
        day_type=day_type,
        fiscal_years=list(fiscal_years),
    )


@st.cache_data(ttl=3600)
def load_monthly_prices(area_names: tuple[str, ...]) -> pl.DataFrame:
    return queries.fetch_monthly_prices(
        get_connection(),
        monthly_relation=queries.iceberg(queries.gold_monthly_location()),
        area_names=list(area_names),
    )


@st.cache_data(ttl=3600)
def load_price_events(fiscal_year: int, area_name: str) -> pl.DataFrame:
    return queries.fetch_price_events(
        get_connection(),
        events_relation=queries.iceberg(queries.gold_events_location()),
        fiscal_year=fiscal_year,
        area_name=area_name,
    )


@st.cache_data(ttl=3600)
def load_battery_income(fiscal_year: int, area_name: str) -> pl.DataFrame:
    prices = queries.fetch_area_prices(
        get_connection(),
        area_spread_relation=queries.iceberg(queries.gold_area_spread_location()),
        fiscal_year=fiscal_year,
        area_name=area_name,
        lead_days=battery_income.LEAD_DAYS,
    )
    return battery_income.battery_income(prices, fiscal_year, BATTERY)


def render_price_heatmap(fiscal_year: int, area_name: str) -> None:
    frame = load_price_heatmap(fiscal_year, area_name)
    if frame.is_empty():
        st.info("この年度・エリアの組み合わせにはデータがありません。")
        return

    upper, peak = charts.price_heatmap_bounds(frame)
    st.plotly_chart(charts.build_price_heatmap(frame), width="stretch")
    st.caption(
        f"色は 0〜{upper:.1f} 円/kWh（99パーセンタイル）でクリップ。"
        f"この年度の最高値は {peak:.1f} 円/kWh。"
    )
    table_view(frame, "価格ヒートマップ")


def render_split_rate() -> None:
    frame = load_split_rate_matrix()
    if frame.is_empty():
        st.info("データがありません。")
        return

    st.plotly_chart(charts.build_split_rate_heatmap(frame), width="stretch")
    st.caption(
        "エリア価格がシステムプライスと1ティック(0.01円)以上離れたコマの割合。"
        "分断が常態化していく様子が縦方向に読める。"
    )
    table_view(frame, "市場分断率")


def render_intraday_profile(
    area_name: str, day_type_label: str, fiscal_years: list[int]
) -> None:
    frame = load_intraday_profile(
        area_name, DAY_TYPES[day_type_label], tuple(sorted(fiscal_years))
    )
    if frame.is_empty():
        st.info("この条件にはデータがありません。")
        return

    slots = charts.assign_series_slots(
        sorted(fiscal_years), st.session_state.get("profile_series_slots")
    )
    st.session_state["profile_series_slots"] = slots
    st.plotly_chart(
        charts.build_intraday_profile(frame, series_slots=slots), width="stretch"
    )
    st.caption(
        "月別セルを観測日数で重み付けして年度に畳んだ値。"
        "昼間が沈み夕方が立つ形（ダックカーブ）が年々はっきりしていく。"
    )
    table_view(frame, "日内カーブ")


def render_monthly_trend(area_names: list[str]) -> None:
    frame = load_monthly_prices(tuple(sorted(area_names)))
    if frame.is_empty():
        st.info("この条件にはデータがありません。")
        return

    slots = charts.assign_series_slots(
        sorted(area_names), st.session_state.get("monthly_series_slots")
    )
    st.session_state["monthly_series_slots"] = slots
    st.plotly_chart(
        charts.build_monthly_trend(frame, series_slots=slots), width="stretch"
    )
    st.caption(
        "線は月平均、帯は月内のコマの5〜95パーセンタイル。"
        "平均が同じでも、帯の幅で価格のばらつきの違いが読める。"
        "最終月は途中の月のことがある（表の day_count で確認できる）。"
    )
    table_view(frame, "月次の価格")


def render_price_events(fiscal_year: int, area_name: str) -> None:
    frame = load_price_events(fiscal_year, area_name)
    if frame.is_empty():
        st.info("この年度・エリアにはスパイクも下限張り付きもありません。")
        return

    st.plotly_chart(charts.build_event_counts(frame), width="stretch")
    st.caption(
        "SPIKE はエリア価格がスパイク閾値以上、FLOOR は価格下限以下の連続したコマ。"
        "1件は連続した時間コードのまとまりで、日をまたがない。"
    )
    table_view(frame, "価格イベント")


def render_battery_income(fiscal_year: int, area_name: str) -> None:
    frame = load_battery_income(fiscal_year, area_name)
    if frame.is_empty():
        st.info("この年度・エリアの組み合わせにはデータがありません。")
        return

    means = battery_income.mean_income(frame)
    for column, (plan, label) in zip(
        st.columns(len(means)), charts.BATTERY_PLAN_LABELS.items(), strict=True
    ):
        share = battery_income.ceiling_share(means[plan], means[CEILING])
        column.metric(
            label,
            f"{means[plan]:,.0f} 円/日",
            None if plan == CEILING or share is None else f"上限の {share:.0%}",
            delta_color="off",
            delta_arrow="off",
        )

    months = battery_income.monthly_income(frame)
    st.plotly_chart(
        charts.build_battery_income(months, fiscal_year=fiscal_year), width="stretch"
    )
    st.caption(
        f"1日に1回、系統から最大 {DAILY_KWH:,} kWh を買って充電し、"
        "同じ日に売る蓄電池の収入"
        f"（充電・放電とも {BATTERY.hours} 時間、往復の効率 {BATTERY.efficiency:.0%}、"
        f"売買の手数料は 1 kWh あたり {BATTERY.fee:.2f} 円ずつ）。"
        "動かす時間を見込みの価格で決め、実際のエリア価格で精算している。"
        "電池の値段や維持費は引いていない。"
        f"上の数字は {frame['day'].min()}〜{frame['day'].max()} の"
        f" {frame.height:,} 日の平均。その日か直近7日に価格の欠けがある日は、"
        "どの方法からも除いている。"
    )
    table_view(months, "蓄電池の収入")


def render() -> None:
    st.title("JEPX スポット価格ダッシュボード")
    st.caption(
        "gold レイヤー（`jepx_spot_price_daily` / `_period_profile` / "
        "`_area_spread` / `_monthly` / `_events`）のみを参照しています。"
    )

    try:
        areas = load_areas()
        fiscal_years = load_fiscal_years()
    except Exception as error:
        st.error(
            "gold テーブルを読めませんでした。オブジェクトストレージに接続できること、"
            f"AWS_* 環境変数が設定されていることを確認してください。\n\n{error}"
        )
        return

    if not areas or not fiscal_years:
        st.warning(
            "gold テーブルが空です。`ingest-jepx-silver-to-gold` を実行してください。"
        )
        return

    heatmap_tab, split_tab, profile_tab, monthly_tab, events_tab, battery_tab = st.tabs(
        [
            "価格ヒートマップ",
            "市場分断",
            "日内カーブ",
            "月次推移",
            "価格イベント",
            "蓄電池の収入",
        ]
    )

    with heatmap_tab:
        left, right = st.columns(2)
        selected_year = left.selectbox("年度", fiscal_years, key="heatmap_year")
        selected_area = right.selectbox(
            "エリア", areas, index=areas.index("tokyo") if "tokyo" in areas else 0
        )
        render_price_heatmap(int(selected_year), str(selected_area))

    with split_tab:
        render_split_rate()

    with profile_tab:
        left, middle, right = st.columns([1, 1, 2])
        profile_area = left.selectbox(
            "エリア",
            areas,
            index=areas.index("kyushu") if "kyushu" in areas else 0,
            key="profile_area",
        )
        profile_day_type = middle.selectbox("曜日区分", list(DAY_TYPES))
        spread = max(1, len(fiscal_years) // 2)
        defaults = [fiscal_years[0], fiscal_years[spread], fiscal_years[-1]]
        selected_years = right.multiselect(
            f"比較する年度（最大{MAX_SERIES}件）",
            fiscal_years,
            default=sorted(set(defaults))[:MAX_SERIES],
        )
        if len(selected_years) > MAX_SERIES:
            st.warning(
                f"{MAX_SERIES}件までにしてください。"
                "色の識別性を保証できるのがこの本数までのためです。"
            )
            selected_years = selected_years[:MAX_SERIES]
        render_intraday_profile(
            str(profile_area), str(profile_day_type), [int(y) for y in selected_years]
        )

    with monthly_tab:
        selected_areas = st.multiselect(
            f"エリア（最大{MAX_SERIES}件）",
            areas,
            default=[a for a in ("tokyo", "kyushu") if a in areas] or areas[:1],
            key="monthly_areas",
        )
        if len(selected_areas) > MAX_SERIES:
            st.warning(
                f"{MAX_SERIES}件までにしてください。"
                "色の識別性を保証できるのがこの本数までのためです。"
            )
            selected_areas = selected_areas[:MAX_SERIES]
        render_monthly_trend([str(a) for a in selected_areas])

    with events_tab:
        left, right = st.columns(2)
        event_year = left.selectbox("年度", fiscal_years, key="events_year")
        event_area = right.selectbox(
            "エリア",
            areas,
            index=areas.index("tokyo") if "tokyo" in areas else 0,
            key="events_area",
        )
        render_price_events(int(event_year), str(event_area))

    with battery_tab:
        left, right = st.columns(2)
        battery_year = left.selectbox("年度", fiscal_years, key="battery_year")
        battery_area = right.selectbox(
            "エリア",
            areas,
            index=areas.index("tokyo") if "tokyo" in areas else 0,
            key="battery_area",
        )
        render_battery_income(int(battery_year), str(battery_area))
