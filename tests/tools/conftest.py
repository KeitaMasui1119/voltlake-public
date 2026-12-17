"""Make the repo's `tools/` directory importable for the scaffold tests.

tests/conftest.py already puts `src` on sys.path; `tools` holds developer
scripts, not application code, so it is added only for the tests that need it.
"""

from __future__ import annotations

import sys
from pathlib import Path

TOOLS = Path(__file__).resolve().parents[2] / "tools"
if str(TOOLS) not in sys.path:
    sys.path.insert(0, str(TOOLS))
