from pathlib import Path
import sys
import json
from datetime import date

root = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(root))
sample = root / "data/sample/rates.json"
if not __debug__:
    raise RuntimeError("Run without -O to enable validation")

from dags.de03_rates import validate

raw = sample.read_text(encoding="utf8")
rows = json.loads(raw)
day = date(2025, 1, 7)
assert validate(raw, day) == 12
assert all(set(r) == {"date", "base", "quote", "rate"} for r in rows)
try:
    validate(json.dumps(rows + rows[:1]), day)
except ValueError:
    print("12 rates accepted, duplicate rejected")
else:
    raise AssertionError("Duplicate accepted")
