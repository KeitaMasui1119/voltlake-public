"""Flatten JMA disaster-prevention XML (VPFD51 / VPFW50) into bronze rows.

Produces the same row shape as ``flatten_forecast()`` (the JSON flattener in
``source_to_bronze_jma_forecast.py``) so ``bronze.jma_forecast`` and the silver
pivots stay as they are: block 0 is the short-term report (VPFD51), block 1 the
weekly report (VPFW50), and each value becomes one row keyed by
``(block, series, area, element, time step)`` with every column a string.

The values are copied as published, only re-laid-out; nothing is edited (the
"留意事項" for public XML allows format conversion, not changing forecast
values). The 3-hourly blocks and the normals have no silver column yet, so they
are not loaded; they stay in raw.
"""

from __future__ import annotations

import logging
import xml.etree.ElementTree as ET
from collections.abc import Iterator

logger = logging.getLogger(__name__)

# What each report is, by its Head/InfoKind.
_BLOCK_BY_INFO_KIND = {"府県天気予報": "0", "府県週間天気予報": "1"}

NO_VALUE = ""

# (block, Property/Type) -> [(element_name, value tag)]. Each value carries a
# refID, which is the timeId of the TimeDefine it belongs to.
_Spec = tuple[str, str]
_PROPERTY_SPECS: dict[tuple[str, str], list[_Spec]] = {
    # short term
    ("0", "天気"): [
        ("weatherCodes", "WeatherCode"),
        ("weathers", "WeatherForecastPart"),
    ],
    ("0", "風"): [("winds", "WindForecastPart")],
    ("0", "波"): [("waves", "WaveHeightForecastPart")],
    ("0", "降水確率"): [("pops", "ProbabilityOfPrecipitation")],
    ("0", "朝の最低気温"): [("temps", "Temperature")],
    ("0", "日中の最高気温"): [("temps", "Temperature")],
    # weekly
    ("1", "天気"): [("weatherCodes", "WeatherCode")],
    ("1", "降水確率"): [("pops", "ProbabilityOfPrecipitation")],
    ("1", "信頼度"): [("reliabilities", "ReliabilityClass")],
    ("1", "最低気温"): [("tempsMin", "Temperature")],
    ("1", "最高気温"): [("tempsMax", "Temperature")],
    ("1", "最低気温予測範囲"): [("tempsMin", "Temperature")],
    ("1", "最高気温予測範囲"): [("tempsMax", "Temperature")],
}
# The forecast range comes as two properties of the same Type, told apart by
# the value's own type attribute.
_RANGE_SUFFIX = {"（上端）": "Upper", "（下端）": "Lower"}
_RANGE_TYPES = frozenset({("1", "最低気温予測範囲"), ("1", "最高気温予測範囲")})
# These hold a sentence, not a bare value.
_SENTENCE_TAGS = frozenset(
    {"WeatherForecastPart", "WindForecastPart", "WaveHeightForecastPart"}
)

Row = dict[str, str | None]


def _local(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _descendants(element: ET.Element, name: str) -> Iterator[ET.Element]:
    return (e for e in element.iter() if _local(e.tag) == name)


def _text(element: ET.Element | None, name: str) -> str | None:
    if element is None:
        return None
    found = next(_descendants(element, name), None)
    return None if found is None or found.text is None else found.text.strip()


def _parse(xml_text: str) -> ET.Element:
    try:
        # Safe enough here: the body is JMA's own file over HTTPS, and
        # ElementTree resolves no external entities.
        root = ET.fromstring(xml_text)  # noqa: S314
    except ET.ParseError as error:
        raise ValueError(f"Not well-formed XML: {error}") from error
    if _local(root.tag) != "Report":
        raise ValueError(f"Expected a JMA <Report> document, got <{_local(root.tag)}>")
    return root


def _value_text(element: ET.Element) -> str:
    """The published value; JMA leaves a missing one empty ('値なし')."""
    if _local(element.tag) in _SENTENCE_TAGS:
        sentence = next(_descendants(element, "Sentence"), None)
        text = None if sentence is None else sentence.text
    else:
        text = element.text
    return NO_VALUE if text is None else text.strip()


def _element_name(block: str, ptype: str, base: str, value: ET.Element) -> str:
    if (block, ptype) not in _RANGE_TYPES:
        return base
    kind = value.get("type", "")
    for marker, suffix in _RANGE_SUFFIX.items():
        if marker in kind:
            return f"{base}{suffix}"
    raise ValueError(f"Unknown forecast-range end {kind!r} in {ptype}")


def _time_defines(series: ET.Element) -> list[tuple[str, str | None]]:
    """(timeId, DateTime) in document order."""
    return [
        (define.get("timeId", ""), _text(define, "DateTime"))
        for define in _descendants(series, "TimeDefine")
    ]


def _series_rows(
    series: ET.Element, block: str, header: dict[str, str | None], series_index: str
) -> list[Row]:
    defines = _time_defines(series)
    position = {time_id: index for index, (time_id, _) in enumerate(defines)}
    rows: list[Row] = []
    for item in _descendants(series, "Item"):
        area = next(_descendants(item, "Area"), None)
        if area is None:
            area = next(_descendants(item, "Station"), None)
        code = _text(area, "Code") or ""
        name = _text(area, "Name")
        for prop in _descendants(item, "Property"):
            ptype = _text(prop, "Type") or ""
            for base, value_tag in _PROPERTY_SPECS.get((block, ptype), ()):
                for value in _descendants(prop, value_tag):
                    ref = value.get("refID", "")
                    index = position.get(ref)
                    rows.append(
                        {
                            "office_code": header["office_code"],
                            "report_datetime": header["report_datetime"],
                            "block_index": block,
                            "series_index": series_index,
                            "area_code": code,
                            "element_name": _element_name(block, ptype, base, value),
                            "time_index": str(index) if index is not None else ref,
                            "time_define": (
                                defines[index][1] if index is not None else None
                            ),
                            "area_name": name,
                            "value": _value_text(value),
                            "publishing_office": header["publishing_office"],
                        }
                    )
    return rows


def flatten_xml_report(xml_text: str, office_code: str) -> list[Row]:
    """Flatten one VPFD51 or VPFW50 report into bronze rows (BRONZE_COLUMNS).

    Raises ValueError for anything else (an HTML page, another report kind):
    a body that is not what silver expects must stop the batch, not be guessed at.
    """
    root = _parse(xml_text)
    head = next(_descendants(root, "Head"), None)
    info_kind = _text(head, "InfoKind")
    block = _BLOCK_BY_INFO_KIND.get(info_kind or "")
    if block is None:
        raise ValueError(
            f"Unsupported InfoKind {info_kind!r}; expected one of "
            f"{sorted(_BLOCK_BY_INFO_KIND)}"
        )
    control = next(_descendants(root, "Control"), None)
    header = {
        "office_code": office_code,
        "report_datetime": _text(head, "ReportDateTime") or "",
        "publishing_office": _text(control, "PublishingOffice"),
    }

    rows: list[Row] = []
    series_count = 0
    for series in _descendants(root, "TimeSeriesInfo"):
        series_rows = _series_rows(series, block, header, str(series_count))
        if series_rows:
            # Only a series that yielded rows takes a number, so the numbering
            # matches the JSON's (0: areas, 1: pops, 2: temps) with the blocks
            # silver ignores left out.
            series_count += 1
            rows.extend(series_rows)
    return rows
