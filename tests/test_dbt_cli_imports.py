"""dbt must at least start, even with no models yet.

Nothing in the pipeline runs dbt, so nothing noticed when it stopped starting
under Python 3.14: uv.lock held mashumaro at 3.14, which cannot build dbt's
JSON schema classes on 3.14 (`UnserializableField: Field "schema" ...`). dbt
allowed up to 3.17, which works. Importing the CLI module is where that broke,
so importing it here is enough to catch the next such lock.
"""

from __future__ import annotations

import importlib


def test_the_dbt_cli_imports() -> None:
    module = importlib.import_module("dbt.cli.main")

    assert hasattr(module, "cli")
