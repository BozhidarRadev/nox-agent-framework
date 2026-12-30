"""Ensure examples can import the local package and sibling modules."""

import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
EXAMPLES = Path(__file__).resolve().parent
for path in (str(ROOT), str(SRC), str(EXAMPLES)):
    if path not in sys.path:
        sys.path.insert(0, path)
