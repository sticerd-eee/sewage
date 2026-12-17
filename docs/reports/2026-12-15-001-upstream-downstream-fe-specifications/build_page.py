"""Build the standalone report from aggregate estimates only."""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
LOCATIONS = ["None", "LAD", "MSOA", "LSOA"]
TIMES = [
    "None", "Linear trend", "Linear trend + calendar quarter",
    "Year", "Year-quarter", "Year-month", "Year + calendar quarter",
    "Year + calendar month", "LAD x year", "LAD x year-quarter",
    "LAD x year-month", "LAD x year + calendar quarter",
    "LAD x year + LAD x calendar quarter", "LAD x year + LAD x calendar month",
    "MSOA x year-quarter",
]
SLIDES = [
    [False, "None", "None"], [True, "None", "None"],
    [True, "MSOA", "None"], [True, "LSOA", "None"],
    [True, "LSOA", "LAD x year"], [True, "LSOA", "LAD x year + calendar quarter"],
]

keys = [f"{kind}_{m}" for kind in ("nearest", "weighted") for m in (250, 500, 1000)] + ["bins_250"]
grids = {key: json.loads((HERE / "results" / f"{key}.json").read_text()) for key in keys}
page = (HERE / "page.html").read_text()
for name, value in (("GRIDS", grids), ("TIMES", TIMES),
                    ("LOCATIONS", LOCATIONS), ("SLIDES", SLIDES)):
    page = page.replace(f"/*{name}*/", json.dumps(value, separators=(",", ":")))
output = HERE.parent / f"{HERE.name}.html"
output.write_text(page)
print(output)
