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
# The six specifications for the presentation slides, per market.
SLIDES = [
    [False, "None", "None"], [True, "None", "None"],
    [True, "MSOA", "None"], [True, "MSOA", "Year"],
    [True, "MSOA", "LAD x year"], [True, "MSOA", "LAD x year-quarter"],
]

keys = [
    f"{kind}_{m}{w}" for kind in ("nearest", "weighted")
    for m in (250, 500, 1000) for w in ("", "_12m")
] + ["bins_250", "bins_250_12m"]
grids = {
    key: [
        r for r in json.loads((HERE / "results" / f"{key}.json").read_text(encoding="utf-8"))
        if r["controls"] or r["time"] == "None"
    ]
    for key in keys
}
page = (HERE / "page.html").read_text(encoding="utf-8")
for name, value in (("GRIDS", grids), ("TIMES", TIMES),
                    ("LOCATIONS", LOCATIONS), ("SLIDES", SLIDES)):
    page = page.replace(
        f"/*{name}*/", json.dumps(value, separators=(",", ":"), allow_nan=False)
    )
output = HERE.parent / f"{HERE.name}.html"
output.write_text(page, encoding="utf-8")
print(output)
