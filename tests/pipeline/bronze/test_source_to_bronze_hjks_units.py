"""Unit tests for the HJKS unit-list raw-to-bronze wiring.

The decision of which rows are new is shared with the outage list and tested in
``test_source_to_bronze_hjks_outages``; this covers the unit table's own names.
"""

from __future__ import annotations

from unittest.mock import MagicMock, patch

from pipeline.bronze.source_to_bronze_hjks_units import (
    DEFAULT_SCHEMA_PATH,
    TABLE_IDENTIFIER,
    run_source_to_bronze_hjks_units,
)


def test_the_table_and_schema_follow_the_dataset_name() -> None:
    assert TABLE_IDENTIFIER == "bronze.hjks_units"
    assert DEFAULT_SCHEMA_PATH.endswith("bronze/hjks_units/hjks_units.csv")


def test_a_run_with_no_pending_snapshot_touches_nothing() -> None:
    with (
        patch(
            "pipeline.bronze.source_to_bronze_hjks_outages.list_unprocessed_raw_objects",
            return_value=[],
        ) as listing,
        patch(
            "pipeline.bronze.source_to_bronze_hjks_outages.get_catalog"
        ) as get_catalog,
    ):
        appended = run_source_to_bronze_hjks_units(MagicMock(), "bucket", "catalog")

    assert appended == 0
    assert listing.call_args.args[2] == "hjks_units"
    get_catalog.assert_not_called()


def test_a_pending_snapshot_is_appended_to_the_units_table_and_marked_processed() -> (
    None
):
    import gzip

    from pipeline.hjks_common import ENCODING, UNIT_SOURCE_COLUMNS

    values = [f"v{i}" for i in range(len(UNIT_SOURCE_COLUMNS))]
    body = (",".join(UNIT_SOURCE_COLUMNS) + "\n" + ",".join(values) + ",\n").encode(
        ENCODING
    )
    key = "raw/hjks/units/ingested_at=20261212T090348/hjks_units_20261212.csv.gz"
    client = MagicMock()
    client.get_object.return_value = gzip.compress(body)
    module = "pipeline.bronze.source_to_bronze_hjks_outages"
    with (
        patch(f"{module}.list_unprocessed_raw_objects", return_value=[key]),
        patch(f"{module}.get_catalog") as get_catalog,
        patch(f"{module}.provision_table") as provision,
        patch(f"{module}._known_hashes", return_value=set()),
        patch(f"{module}.add_metadata", side_effect=lambda frame, **_: frame),
        patch(f"{module}.mark_raw_objects_processed", return_value=1) as mark,
    ):
        table = get_catalog.return_value.load_table.return_value
        table.schema.return_value.as_arrow.return_value = MagicMock(
            names=["plant_code"]
        )
        # The Arrow cast needs a real schema; the append itself is what is checked.
        with patch(f"{module}.pl.DataFrame.to_arrow", return_value=MagicMock()):
            appended = run_source_to_bronze_hjks_units(client, "bucket", "catalog")

    assert appended == 1
    assert provision.call_args.args[1] == "bronze.hjks_units"
    get_catalog.return_value.load_table.assert_called_with("bronze.hjks_units")
    assert mark.call_args.args[2] == [key]
    table.append.assert_called_once()
