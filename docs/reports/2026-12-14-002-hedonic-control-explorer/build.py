"""Rebuild the offline page from aggregate results, with no R or network calls."""
import base64
import json
from pathlib import Path
import struct

root = Path(__file__).resolve().parent
meta = json.loads((root / "results/metadata.json").read_text())
raw = (root / "results/grid.bin").read_bytes()
assert meta["radii"] == [250, 500, 1000]
assert meta["n"] == 239616 and len(raw) == 69 * meta["n"]
assert len(meta["cells"]) == 312
assert sum(row["models"] for row in meta["validation"]) == 368
assert meta["spatial_checks"] == 630
for i, cell in enumerate(meta["cells"]):
    assert cell["radius"] == meta["radii"][i // 104]
    assert cell["market"] == meta["markets"][(i // 52) % 2]
    assert cell["cell"] == 1 + i % 52
for i in range(0, meta["n"], 52):
    assert struct.unpack_from("<d", raw, i*64 + 40)[0] == 1
page = (root / "report.html.in").read_text()
for tag, text in {
    "CSS": (root / "style.css").read_text(),
    "SCRIPT": (root / "report.js").read_text(),
    "META": json.dumps(meta, separators=(",", ":"), ensure_ascii=False),
    "GRID": base64.b64encode(raw).decode("ascii"),
}.items():
    assert page.count("/*"+tag+"*/") == 1
    page = page.replace("/*"+tag+"*/", text)
out = root.with_suffix(".html")
out.write_text(page)
print(out.name, out.stat().st_size, "bytes")
