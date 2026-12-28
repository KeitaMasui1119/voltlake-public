"""What the area supply-demand (eria_jukyu) layers share: companies and columns.

Several power companies publish one monthly CSV per area, named
``eria_jukyu_YYYYMM_NN.csv`` (NN is the area number), with the same columns:
the area's demand and its supply by source, in 30-minute slots, in MW (average
over the slot). Each company differs only in where the file lives, from which
month it exists, how long after a month ends it appears, and small details of
the file (encoding, full-width parentheses, zero padding, two columns added in
2026). Those differences are data, kept here, so that raw, bronze and silver
are one implementation each.

Design: docs/design/area-supply-demand.md.
"""

from __future__ import annotations

import re
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import date

DATASET_PREFIX = "area_supply_demand"
OBJECT_PREFIX = "raw/area_supply_demand"

# The columns of the file, as the source spells them (half-width parentheses),
# mapped to the bronze / silver column that holds them. An order that matches
# the file's own, so the schema CSVs read like the header.
VALUE_COLUMNS: dict[str, str] = {
    "エリア需要": "demand_mw",
    "原子力": "nuclear_mw",
    "火力(LNG)": "thermal_lng_mw",
    "火力(石炭)": "thermal_coal_mw",
    "火力(石油)": "thermal_oil_mw",
    "火力(その他)": "thermal_other_mw",
    "火力出力制御量": "thermal_curtailment_mw",  # added in 2026
    "水力": "hydro_mw",
    "地熱": "geothermal_mw",
    "バイオマス": "biomass_mw",
    "バイオマス出力制御量": "biomass_curtailment_mw",  # added in 2026
    "太陽光発電実績": "solar_mw",
    "太陽光出力制御量": "solar_curtailment_mw",
    "風力発電実績": "wind_mw",
    "風力出力制御量": "wind_curtailment_mw",
    "揚水": "pumped_storage_mw",
    "蓄電池": "battery_mw",
    "連系線": "interconnection_mw",
    "その他": "other_mw",
    "合計": "total_mw",
}
VALUE_COLUMN_NAMES: tuple[str, ...] = tuple(VALUE_COLUMNS.values())
KEY_COLUMNS: tuple[str, str] = ("target_date", "target_time")
SOURCE_KEY_COLUMNS = {"DATE": "target_date", "TIME": "target_time"}

_YEAR_MONTH = re.compile(r"^\d{6}$")


@dataclass(frozen=True)
class AreaConfig:
    """Where one company's monthly files live and from when they exist."""

    area: str  # JEPX / JMA spelling: lowercase English
    area_no: str  # the NN of eria_jukyu_YYYYMM_NN.csv
    url_template: str  # {ym} is YYYYMM
    start_month: str  # first month the company publishes, YYYYMM
    # For a company that keeps only the current month at url_template and moves
    # older months into one ZIP per fiscal year: the ZIP's URL, {fy} being the
    # fiscal year (April start) the month falls in. The ZIP holds the same
    # eria_jukyu_YYYYMM_NN.csv files.
    zip_url_template: str | None = None
    # How many months before the current one a run without a range fetches.
    # 1 (last month and this one) covers a company that publishes during the
    # month and corrects during the next. A company that publishes a month only
    # weeks after it ends needs more, or a run would fetch only months that are
    # not out yet.
    lookback_months: int = 1
    # How old (JST days) the newest value may be before a run fails. 3 covers a
    # company that updates every day.
    max_age_days: int = 3

    @property
    def dataset_name(self) -> str:
        return f"{DATASET_PREFIX}_{self.area}"

    def file_name(self, ym: str) -> str:
        return f"eria_jukyu_{ym}_{self.area_no}.csv"

    def url(self, ym: str) -> str:
        return self.url_template.format(ym=ym)

    def zip_url(self, ym: str) -> str | None:
        if self.zip_url_template is None:
            return None
        return self.zip_url_template.format(fy=fiscal_year_of_month(ym))


AREAS: dict[str, AreaConfig] = {
    config.area: config
    for config in (
        AreaConfig(
            area="hokkaido",
            area_no="01",
            url_template=(
                "https://www.hepco.co.jp/network/con_service/public_document/"
                "supply_demand_results/csv/eria_jukyu_{ym}_01.csv"
            ),
            start_month="202404",
            # Updated about once a week, on a Monday after the morning run: the
            # file was the same in every run from 2026-12-22 to 12-28 09:13 JST
            # and held 12-21..12-27 by midday on the 28th. A Monday run thus
            # sees values eight days old; 15 lets one update be skipped.
            max_age_days=15,
        ),
        AreaConfig(
            area="tohoku",
            area_no="02",
            url_template=(
                "https://setsuden.nw.tohoku-epco.co.jp/common/demand/"
                "eria_jukyu_{ym}_02.csv"
            ),
            start_month="202402",
            # On 2026-12-18 the newest file was 2026-10: a month appears weeks
            # after it ends. Four months keep the two newest published ones in
            # every run.
            lookback_months=3,
            # The same lateness: on 2026-12-18 the newest month ended 48 days
            # before.
            max_age_days=90,
        ),
        AreaConfig(
            area="tokyo",
            area_no="03",
            url_template=(
                "https://www.tepco.co.jp/forecast/html/images/eria_jukyu_{ym}_03.csv"
            ),
            start_month="202401",
        ),
        AreaConfig(
            area="chubu",
            area_no="04",
            url_template=(
                "https://powergrid.chuden.co.jp/denki_yoho_content_data/"
                "eria_jukyu_{ym}_04.csv"
            ),
            start_month="202403",
            zip_url_template=(
                "https://powergrid.chuden.co.jp/denki_yoho_content_data/"
                "eria_jukyu_{fy}.zip"
            ),
        ),
        AreaConfig(
            area="hokuriku",
            area_no="05",
            url_template=(
                "https://www.rikuden.co.jp/nw/denki-yoho/csv/eria_jukyu_{ym}_05.csv"
            ),
            start_month="202403",
        ),
        AreaConfig(
            area="kansai",
            area_no="06",
            url_template=(
                "https://www.kansai-td.co.jp/interchange/denkiyoho/"
                "area-performance/eria_jukyu_{ym}_06.csv"
            ),
            start_month="202403",
        ),
        AreaConfig(
            area="chugoku",
            area_no="07",
            url_template=(
                "https://www.energia.co.jp/nw/jukyuu/sys/eria_jukyu_{ym}_07.csv"
            ),
            start_month="202402",
        ),
        AreaConfig(
            area="shikoku",
            area_no="08",
            url_template=(
                "https://www.yonden.co.jp/nw/supply_demand/csv/eria_jukyu_{ym}_08.csv"
            ),
            start_month="202403",
        ),
    )
}


def normalize_header(name: str) -> str:
    """A column name with full-width parentheses made half-width, and trimmed.

    Kansai writes the parentheses of ``火力(LNG)`` full-width; the others do not.
    """
    return name.translate(str.maketrans("（）", "()")).strip()


def decode_csv(body: bytes) -> str:
    """Decode a file that is UTF-8 (with or without a BOM) or CP932.

    Tokyo's file was UTF-8 with a BOM in 2024-02 and CP932 in 2026-11, so the
    encoding cannot be a per-company setting. UTF-8 is tried first because it
    fails loudly on CP932 bytes, while CP932 would accept almost anything.
    """
    try:
        return body.decode("utf-8-sig")
    except UnicodeDecodeError:
        return body.decode("cp932")


def fiscal_year_of_month(ym: str) -> int:
    """The fiscal year (April start) a YYYYMM month falls in."""
    year, month = int(ym[:4]), int(ym[4:])
    return year if month >= 4 else year - 1


def validate_month(ym: str) -> str:
    if not _YEAR_MONTH.match(ym) or not 1 <= int(ym[4:]) <= 12:
        raise ValueError(f"month must be YYYYMM, got {ym!r}")
    return ym


def month_of(day: date) -> str:
    return f"{day.year:04d}{day.month:02d}"


def previous_month(ym: str) -> str:
    year, month = int(ym[:4]), int(ym[4:])
    return f"{year - 1:04d}12" if month == 1 else f"{year:04d}{month - 1:02d}"


def iter_months(from_ym: str, to_ym: str) -> Iterator[str]:
    """Every YYYYMM from ``from_ym`` to ``to_ym``, inclusive, oldest first."""
    validate_month(from_ym)
    validate_month(to_ym)
    year, month = int(from_ym[:4]), int(from_ym[4:])
    while f"{year:04d}{month:02d}" <= to_ym:
        yield f"{year:04d}{month:02d}"
        year, month = (year + 1, 1) if month == 12 else (year, month + 1)
