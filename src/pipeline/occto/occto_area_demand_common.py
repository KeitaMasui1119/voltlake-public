"""What the OCCTO area demand actuals bronze and silver steps share.

The CSV (系統情報サービス, 需要実績・日別) has one column per area, north to
south, then the ten-area total. Bronze keeps them all as strings under the
area codes used across the project (JEPX, JMA, area_supply_demand); silver
unpivots the ten areas and leaves the total out.

Design: docs/design/occto-area-demand-actuals.md.
"""

from __future__ import annotations

import re
import unicodedata
from collections.abc import Mapping

# Source header (after NFKC) -> bronze column / silver area code.
AREA_HEADERS: Mapping[str, str] = {
    "北海道": "hokkaido",
    "東北": "tohoku",
    "東京": "tokyo",
    "中部": "chubu",
    "北陸": "hokuriku",
    "関西": "kansai",
    "中国": "chugoku",
    "四国": "shikoku",
    "九州": "kyushu",
    "沖縄": "okinawa",
}
TOTAL_HEADER = "10エリア計"  # published with full-width digits, １０エリア計
TOTAL_COLUMN = "ten_area_total"
DATE_HEADER = "年月日"
SLOT_HEADER = "時間帯"

KEY_COLUMNS: tuple[str, ...] = ("target_date", "time_slot")
AREA_CODES: tuple[str, ...] = tuple(AREA_HEADERS.values())
VALUE_COLUMN_NAMES: tuple[str, ...] = (*AREA_CODES, TOTAL_COLUMN)
SOURCE_COLUMNS: Mapping[str, str] = {
    DATE_HEADER: "target_date",
    SLOT_HEADER: "time_slot",
    **AREA_HEADERS,
    TOTAL_HEADER: TOTAL_COLUMN,
}

# The two summary rows that follow each day's 24 hourly rows (after NFKC).
DAILY_ENERGY_SLOT = "日電力量(MWh)"
DAILY_PEAK_SLOT = "日最大電力(MW)"
SUMMARY_SLOTS: frozenset[str] = frozenset({DAILY_ENERGY_SLOT, DAILY_PEAK_SLOT})
# An hourly row, after NFKC: "00:00~01:00" .. "23:00~24:00". The first group is
# the start hour, 0-23.
HOURLY_SLOT_PATTERN = r"^(\d{2}):00~(\d{2}):00$"
_HOURLY_SLOT = re.compile(HOURLY_SLOT_PATTERN)
HOURS_PER_DAY = 24


_WAVE_DASH = str.maketrans({"〜": "~"})  # the key is U+301C WAVE DASH


def normalize_text(value: str) -> str:
    """NFKC and trim: full-width digits become ASCII, U+FF5E becomes ``~``.

    CP932's 0x8160 decodes to U+FF5E (which NFKC folds to ``~``) with Python's
    cp932 codec but to U+301C WAVE DASH (which NFKC leaves alone) with
    shift_jis, so the wave dash is mapped explicitly: one spelling either way.
    """
    return unicodedata.normalize("NFKC", value).translate(_WAVE_DASH).strip()


def is_known_slot(slot: str) -> bool:
    """An hourly slot with a start hour of 0-23, or one of the two summaries."""
    if slot in SUMMARY_SLOTS:
        return True
    match = _HOURLY_SLOT.match(slot)
    if match is None:
        return False
    start, end = int(match.group(1)), int(match.group(2))
    return 0 <= start < HOURS_PER_DAY and end == start + 1


def decode_csv(body: bytes) -> str:
    """The file is CP932 (no BOM), as served on 2026-12-15."""
    return body.decode("cp932")
