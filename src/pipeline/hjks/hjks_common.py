"""What the HJKS CSVs look like, shared by raw, bronze and silver.

HJKS (発電情報公開システム, https://hjks.jepx.or.jp/hjks/) publishes two CSVs: the
outage list and the unit list. The outage list is every outage ever reported:
planned and unplanned stops and output reductions, 2001 to now, about 60,000
rows. A date filter does not narrow it, so each download is the whole history. A
revision of an outage is a row with a later 最終更新日時, and it usually replaces
the old row: between 2026-12-12 and 12-23 the file gained 481 rows and lost 217.
Bronze appends the rows it has not seen and never drops one, so silver keeps
every version a download caught; one rewritten between two downloads is lost.
The unit list (about 520 rows) is read the same way.

Design and the survey behind it: docs/design/hjks-outages.md (issue #205).
"""

from __future__ import annotations

import csv
import hashlib
import io
from dataclasses import dataclass

import polars as pl

# The columns in file order. Each data row carries one extra, empty trailing
# field; the header row does not.
SOURCE_COLUMNS: tuple[str, ...] = (
    "エリア",
    "発電事業者",
    "発電所コード",
    "発電所名",
    "発電形式",
    "ユニット名",
    "認可出力",
    "停止区分",
    "種別",
    "低下量",
    "停止日時",
    "復旧見通し",
    "復旧予定日",
    "停止原因",
    "最終更新日時",
)

COLUMN_NAMES: tuple[str, ...] = (
    "area",
    "operator_name",
    "plant_code",
    "plant_name",
    "plant_type",
    "unit_name",
    "authorized_output",
    "outage_category",
    "outage_kind",
    "reduced_output",
    "outage_start",
    "recovery_outlook",
    "recovery_date",
    "cause",
    "source_updated_at",
)

# Field separator for the content hash: a control character no cell contains.
_HASH_SEPARATOR = "\x1f"

ENCODING = "cp932"

# The publisher's area names, in the lowercase English the JEPX tables use.
AREA_NAMES: dict[str, str] = {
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


def decode_csv(payload: bytes) -> str:
    """Decode the file (CP932, which the site calls MS932)."""
    return payload.decode(ENCODING)


def row_hash(values: list[str]) -> str:
    """SHA-256 of the fifteen values as read, so equal content hashes equal.

    The file has no row id, and a revision is a row that differs in some value,
    so the content is the identity. Nothing is trimmed first: a change in
    whitespace alone is still a different published row.
    """
    return hashlib.sha256(_HASH_SEPARATOR.join(values).encode("utf-8")).hexdigest()


@dataclass(frozen=True)
class CsvLayout:
    """One HJKS CSV: its published header, our column names, and what to call it."""

    label: str
    source_columns: tuple[str, ...]
    column_names: tuple[str, ...]


OUTAGES_LAYOUT = CsvLayout("outage", SOURCE_COLUMNS, COLUMN_NAMES)

# The unit list (/hjks/unit): the plants' units with their authorized output.
UNIT_SOURCE_COLUMNS: tuple[str, ...] = (
    "エリア",
    "発電事業者",
    "発電所コード",
    "発電所名",
    "発電形式",
    "ユニット名",
    "認可出力",
    "認可出力（変更後）",
    "適用開始日",
    "稼働開始日",
    "稼働終了日",
    "最終更新日時",
)

UNIT_COLUMN_NAMES: tuple[str, ...] = (
    "area",
    "operator_name",
    "plant_code",
    "plant_name",
    "plant_type",
    "unit_name",
    "authorized_output",
    "next_authorized_output",
    "next_output_start_date",
    "operation_start_date",
    "operation_end_date",
    "source_updated_at",
)

UNITS_LAYOUT = CsvLayout("unit", UNIT_SOURCE_COLUMNS, UNIT_COLUMN_NAMES)


def parse_csv(text: str, layout: CsvLayout) -> pl.DataFrame:
    """Read a file into the layout's columns (strings) plus ``row_hash``.

    The header must be exactly the expected names: a renamed, added or dropped
    column fails here rather than landing misaligned in bronze. Rows with the
    same content collapse to one (90 of 60,762 outage rows in the 2026-12-12
    download).
    """
    label = layout.label
    expected = list(layout.source_columns)
    reader = csv.reader(io.StringIO(text, newline=""))
    header = next(reader, None)
    if header is None:
        raise ValueError(f"The HJKS {label} CSV is empty")
    if [cell.strip() for cell in header][: len(expected)] != expected or any(
        cell.strip() for cell in header[len(expected) :]
    ):
        raise ValueError(
            f"Unexpected HJKS {label} CSV header: {header!r}; expected {expected!r}"
        )

    seen: set[str] = set()
    rows: list[list[str]] = []
    for line_number, fields in enumerate(reader, start=2):
        values = fields[: len(expected)]
        if len(values) != len(expected) or any(
            cell.strip() for cell in fields[len(expected) :]
        ):
            raise ValueError(
                f"HJKS {label} CSV record {line_number} has {len(fields)} fields"
            )
        digest = row_hash(values)
        if digest in seen:
            continue
        seen.add(digest)
        rows.append([*values, digest])

    columns = [*layout.column_names, "row_hash"]
    return pl.DataFrame(rows, schema=dict.fromkeys(columns, pl.String), orient="row")


def parse_outages_csv(text: str) -> pl.DataFrame:
    """Read the outage list into the bronze columns plus ``row_hash``."""
    return parse_csv(text, OUTAGES_LAYOUT)


def parse_units_csv(text: str) -> pl.DataFrame:
    """Read the unit list into the bronze columns plus ``row_hash``."""
    return parse_csv(text, UNITS_LAYOUT)
