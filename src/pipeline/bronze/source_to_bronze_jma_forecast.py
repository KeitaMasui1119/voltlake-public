"""JMA (気象庁) forecast raw JSON -> bronze.jma_forecast.

The repository's first JSON source. Each snapshot is flattened into one row
per value -- (block, series, area, element, time step) -- with every column a
string, so the table's shape does not depend on how many time steps an
issuance has (it changes with the issuance time: trap 4 in
docs/plan_jma_weather_forecast.md) or on which elements JMA sends. Silver
(Phase 3) pivots and types it.

One run loads every snapshot the ingestion log still lists as pending, in one
Iceberg append, and then marks them all processed in one log rewrite. A run
that appended but failed to mark is harmless: the next run finds the
snapshots' source_data already in the table, skips them, and marks them.
"""

from __future__ import annotations

import functools
import json
import logging
import re
from collections.abc import Iterator
from typing import NamedTuple

import polars as pl
from pyiceberg.expressions import In
from pyiceberg.table import Table

from common.iceberg.catalog import get_catalog
from common.iceberg.commit_retry import retry_read_then_write
from common.polars_utils import add_metadata
from common.raw_ingestion_log import (
    list_unprocessed_raw_objects,
    mark_raw_objects_processed,
)
from common.raw_object_io import read_object_text
from common.storage_client import ObjectStorageClient
from common.target_env import target_catalog
from pipeline.bronze.jma_xml_flatten import flatten_xml_report
from pipeline.raw.jma_raw_reconcile import reconcile_jma_raw_log
from pipeline.raw.source_to_raw_jma_forecast import DATASET_NAME, OBJECT_PREFIX
from pipeline.raw.source_to_raw_jma_xml import DATASET_NAME as XML_DATASET_NAME

logger = logging.getLogger(__name__)

DEFAULT_TABLE = "bronze.jma_forecast"

# Matches configuration/iceberg/schema/bronze/jma_forecast/jma_forecast.csv.
BRONZE_COLUMNS: tuple[str, ...] = (
    "office_code",
    "report_datetime",
    "block_index",
    "series_index",
    "area_code",
    "element_name",
    "time_index",
    "time_define",
    "area_name",
    "value",
    "publishing_office",
)

# The block keys that are not a set of normals (tempAverage / precipAverage).
_BLOCK_FIELDS = frozenset({"publishingOffice", "reportDatetime", "timeSeries"})
NORMAL_SERIES_INDEX = "normal"
NO_TIME_INDEX = ""

_OFFICE_IN_KEY = re.compile(r"(?:^|/)office=(\d{6})/")


class _Block(NamedTuple):
    """What every row from one top-level block shares."""

    office_code: str
    report_datetime: str
    block_index: str
    publishing_office: str | None


def office_code_from_key(object_key: str) -> str:
    """The office a snapshot belongs to, read from its ``office=`` key segment.

    The JSON body names the publishing office but not its code.
    """
    match = _OFFICE_IN_KEY.search(object_key)
    if match is None:
        raise ValueError(f"No office=<6 digits> segment in object key: {object_key}")
    return match.group(1)


def _as_value(item: object) -> str | None:
    """Keep strings (including "") and null as they are; anything else as JSON.

    An unexpected shape then becomes a row silver can look at, rather than an
    exception that holds back every other snapshot in the batch.
    """
    if item is None or isinstance(item, str):
        return item
    return json.dumps(item, ensure_ascii=False)


def _row(
    block: _Block,
    series_index: str,
    area_info: dict,
    element_name: str,
    time_index: str,
    time_define: str | None,
    value: str | None,
) -> dict[str, str | None]:
    return {
        "office_code": block.office_code,
        "report_datetime": block.report_datetime,
        "block_index": block.block_index,
        "series_index": series_index,
        "area_code": str(area_info.get("code", "")),
        "element_name": element_name,
        "time_index": time_index,
        "time_define": time_define,
        "area_name": area_info.get("name"),
        "value": value,
        "publishing_office": block.publishing_office,
    }


def _series_rows(
    block: _Block, series_index: str, series: dict
) -> Iterator[dict[str, str | None]]:
    """One row per value of every element of every area in one timeSeries.

    The number of time steps is read from each element list, never assumed;
    a value beyond the end of timeDefines gets a null time_define.
    """
    time_defines = series.get("timeDefines", [])
    for area in series.get("areas", []):
        area_info = area.get("area") or {}
        for element_name, values in area.items():
            if element_name == "area":
                continue
            if not isinstance(values, list):
                yield _row(
                    block,
                    series_index,
                    area_info,
                    element_name,
                    NO_TIME_INDEX,
                    None,
                    _as_value(values),
                )
                continue
            for position, item in enumerate(values):
                time_define = (
                    time_defines[position] if position < len(time_defines) else None
                )
                yield _row(
                    block,
                    series_index,
                    area_info,
                    element_name,
                    str(position),
                    time_define,
                    _as_value(item),
                )


def _normal_rows(
    block: _Block, element_key: str, normals: dict
) -> Iterator[dict[str, str | None]]:
    """tempAverage / precipAverage: one row per area and field, no time axis."""
    for area in normals.get("areas", []):
        area_info = area.get("area") or {}
        for field, value in area.items():
            if field == "area":
                continue
            yield _row(
                block,
                NORMAL_SERIES_INDEX,
                area_info,
                f"{element_key}.{field}",
                NO_TIME_INDEX,
                None,
                _as_value(value),
            )


def flatten_forecast(payload: object, office_code: str) -> list[dict[str, str | None]]:
    """Flatten one office's forecast JSON into bronze rows (BRONZE_COLUMNS).

    reportDatetime and publishingOffice are taken per block: the short-term
    and weekly blocks of one snapshot can come from different issuances.
    """
    if not isinstance(payload, list) or not all(
        isinstance(block, dict) for block in payload
    ):
        raise ValueError(
            f"Expected the forecast JSON to be a list of blocks, got {type(payload)}"
        )

    rows: list[dict[str, str | None]] = []
    for block_index, raw_block in enumerate(payload):
        block = _Block(
            office_code=office_code,
            report_datetime=str(raw_block.get("reportDatetime", "")),
            block_index=str(block_index),
            publishing_office=raw_block.get("publishingOffice"),
        )
        for series_index, series in enumerate(raw_block.get("timeSeries", [])):
            rows.extend(_series_rows(block, str(series_index), series))
        for key, normals in raw_block.items():
            if key in _BLOCK_FIELDS:
                continue
            if isinstance(normals, dict) and "areas" in normals:
                rows.extend(_normal_rows(block, key, normals))
            else:
                logger.warning(
                    "Ignored unrecognised block key %r in office %s", key, office_code
                )
    return rows


def _loaded_source_data(table: Table, object_keys: list[str]) -> set[str]:
    """The subset of object_keys already in the table's source_data."""
    # pyright reads In's pydantic fields rather than its __init__(term, literals)
    source_in_keys = In("source_data", set(object_keys))  # pyright: ignore[reportCallIssue]
    existing = table.scan(
        row_filter=source_in_keys,
        selected_fields=("source_data",),
    ).to_arrow()
    return set(existing.column("source_data").to_pylist())


def _build_frame(
    client: ObjectStorageClient, bucket_name: str, object_keys: list[str]
) -> pl.DataFrame:
    rows: list[dict[str, str | None]] = []
    for object_key in object_keys:
        text = read_object_text(
            client=client,
            bucket_name=bucket_name,
            object_key=object_key,
            encoding="utf-8",
        )
        try:
            office_code = office_code_from_key(object_key)
            # The XML feed's reports and the JSON API's snapshots land in the
            # same table; the key says which one this is.
            snapshot_rows = (
                flatten_xml_report(text, office_code)
                if object_key.endswith(".xml")
                else flatten_forecast(json.loads(text), office_code)
            )
        except ValueError as error:  # JSONDecodeError is a ValueError
            raise ValueError(
                f"Cannot flatten s3://{bucket_name}/{object_key}: {error}"
            ) from error
        rows.extend({**row, "source_data": object_key} for row in snapshot_rows)

    schema = dict.fromkeys((*BRONZE_COLUMNS, "source_data"), pl.Utf8())
    return pl.DataFrame(rows, schema=schema).with_columns(pl.lit("new").alias("status"))


def run_source_to_bronze_jma_forecast(
    client: ObjectStorageClient,
    bucket_name: str,
    catalog_name: str | None = None,
    object_key: str | None = None,
    skip_if_exists: bool = True,
    execution_id: str | None = None,
    table_identifier: str = DEFAULT_TABLE,
) -> int:
    """Load raw forecast snapshots into bronze and return the rows appended.

    With ``object_key``, loads that one snapshot; otherwise every snapshot the
    ingestion log lists as pending for this dataset (the JSON API's snapshots
    and the XML feed's reports), whatever its is_latest, after adding the
    snapshots the Worker saved to the log.
    Snapshots whose source_data is already in the table are skipped unless
    ``skip_if_exists`` is False, and are marked processed either way.
    """
    if not object_key:
        # Snapshots the Cloudflare Worker saved are not in the log yet: it
        # never writes the log, so this is where they get their rows.
        reconcile_jma_raw_log(client, bucket_name)
    object_keys = (
        [object_key]
        if object_key
        else [
            *list_unprocessed_raw_objects(client, bucket_name, DATASET_NAME),
            *list_unprocessed_raw_objects(client, bucket_name, XML_DATASET_NAME),
        ]
    )
    if not object_keys:
        logger.info("No pending %s snapshot under %s", DATASET_NAME, OBJECT_PREFIX)
        return 0

    catalog = get_catalog(catalog_name or target_catalog())
    # Built once per set of snapshots: a retry that finds the same snapshots
    # still missing reuses the frame instead of reading them again.
    build = functools.cache(
        lambda keys: add_metadata(
            _build_frame(client, bucket_name, list(keys)), execution_id=execution_id
        )
    )

    def ingest(table: Table) -> int:
        # The check and the append share one fresh table, so a retry after a
        # lost race skips the snapshots another writer loaded (Basin P2b).
        already_loaded = (
            _loaded_source_data(table, object_keys) if skip_if_exists else set()
        )
        if already_loaded:
            logger.info(
                "Skipped %d snapshot(s) already in %s",
                len(already_loaded),
                table_identifier,
            )
        new_keys = tuple(key for key in object_keys if key not in already_loaded)
        if not new_keys:
            return 0
        frame: pl.DataFrame = build(new_keys)
        target_schema = table.schema().as_arrow()
        table.append(frame.select(target_schema.names).to_arrow().cast(target_schema))
        logger.info(
            "Appended %d rows from %d snapshot(s) to %s",
            frame.height,
            len(new_keys),
            table_identifier,
        )
        return frame.height

    row_count = retry_read_then_write(catalog, table_identifier, ingest)

    marked = mark_raw_objects_processed(client, bucket_name, object_keys)
    logger.info("Marked %d ingestion log row(s) processed", marked)
    return row_count
