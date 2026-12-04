"""Pytest bootstrap for the src-layout repository.

The project is a pure-stdlib package under ``src/`` and the documented unittest
command uses ``PYTHONPATH=src``. This conftest makes the same layout importable
when pytest is invoked directly (including from the ``solo-dev.sh`` virtualenv
where the editable install may be unavailable in offline images), without
affecting ``python -m unittest`` discovery.
"""

from __future__ import annotations

import sys
from pathlib import Path

SRC_DIR = Path(__file__).resolve().parent / "src"
if SRC_DIR.is_dir() and str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))
