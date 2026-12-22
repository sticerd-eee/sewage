"""Build the portable local report from aggregate files only."""
from pathlib import Path
import csv
import json
import re
import math

root = Path(__file__).resolve().parent
def cell(value):
    if value == "":
        return None
    if value in ("TRUE", "FALSE"):
        return value == "TRUE"
    if re.fullmatch(r"-?\d+(?:\.\d+)?(?:[eE][+-]?\d+)?", value):
        v = float(value)
        assert math.isfinite(v)
        return int(v) if abs(v) < 2**53 and v.is_integer() else v
    return value

def read_csv(path):
    with path.open(encoding="utf-8", newline="") as f:
        reader = csv.DictReader(f)
        assert not {"id","house_id","rental_id","postcode","latitude","longitude","address"} & set(reader.fieldnames)
        rows = [{k:cell(v) for k,v in row.items()} for row in reader]
    assert rows and all(None not in x for x in rows), path
    return rows

tables = {p.stem: read_csv(p) for p in sorted((root/"results").glob("*.csv"))}
assert len(tables)==83 and len(tables["checks"])==44 and all(t["pass"] for t in tables["checks"])
for m,b,n,remote in [("Sales",.0002186441944,165704,2034450),("Rentals",-.00303969784265,45361,597674)]:
    z = [r for r in tables["regression"] if r["market"]==m]
    assert [r["spec"] for r in z] == list(range(1,8))
    assert abs(z[-1]["b"]-b)<1e-8 and z[-1]["n"]==n
    assert {r["remote_n"] for r in tables["index"+m]}=={remote}
notes = {p.name:p.read_text() for p in sorted(root.glob("*.md"))}
assert {"REPRODUCE.md","events.md","reliability.md","spatial.md","review.md"} <= set(notes)
payload = json.dumps(dict(tables=tables,notes=notes),ensure_ascii=False,allow_nan=False,separators=(",",":")).replace("<","\\u003c")
page = (root/"report.html.in").read_text()
for token,section in [("CSS",(root/"style.css").read_text()),("JS",(root/"report.js").read_text()),("JSON",payload)]:
    assert page.count("@@"+token+"@@")==1
    page=page.replace("@@"+token+"@@",section)
dest=root.with_suffix(".html")
dest.write_text(page)
print(dest,len(tables),"aggregate tables",len(notes),"notes",dest.stat().st_size,"bytes")
