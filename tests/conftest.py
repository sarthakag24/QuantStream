import sys
from pathlib import Path

SRC = Path(__file__).resolve().parent.parent / "src"
for folder in ("analytics", "risk"):
    sys.path.insert(0, str(SRC / folder))