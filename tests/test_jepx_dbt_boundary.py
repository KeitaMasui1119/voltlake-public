"""Guards that JEPX stays on the Python transform path.

JEPX silver and gold are built by Python + DuckDB + PyIceberg. The dbt project
(src/dbt/voltlake) builds the other datasets' gold tables and must not grow a
second JEPX build beside it, and the docs must not advertise the dbt commands
JEPX silver once had.
"""

from __future__ import annotations

from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

MARTS_DIR = ROOT / "src/dbt/voltlake/models/marts"
# The per-dataset command examples moved out of the README into this page.
COMMANDS_DOC = ROOT / "docs/commands.md"


def test_no_dbt_mart_rebuilds_a_jepx_gold_table() -> None:
    """The marts folder is asserted to hold models first, on purpose: rglob on
    a missing directory returns nothing, so the check would pass unseen."""
    marts = [path.stem for path in MARTS_DIR.rglob("*.sql")]

    assert marts, f"{MARTS_DIR} holds no models; update the path"
    assert [name for name in marts if name.startswith("jepx_")] == []


def test_commands_doc_mentions_jepx_silver_command() -> None:
    commands_doc = COMMANDS_DOC.read_text(encoding="utf-8")

    assert "ingest-jepx-bronze-to-silver" in commands_doc
    assert "run-jepx-staging-dbt" not in commands_doc
    assert "run-jepx-silver-dbt" not in commands_doc
    assert "JEPX" in commands_doc
