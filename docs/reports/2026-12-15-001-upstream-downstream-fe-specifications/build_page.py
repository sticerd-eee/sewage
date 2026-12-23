"""Build the upstream vs. downstream fixed-effects report from the saved grids.

Inputs:  results/{nearest,weighted}_{250,500,1000}{,_12m}.json,
         results/bins_250{,_12m}.json, and page.html.
Output:  ../2026-12-15-001-upstream-downstream-fe-specifications.html.
Usage:   python3 docs/reports/2026-12-15-001-upstream-downstream-fe-specifications/build_page.py
"""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
RADII = (250, 500, 1000)
LOCATIONS = ["None", "LAD", "MSOA", "LSOA"]
TIMES = [
    "None", "Linear trend", "Linear trend + calendar quarter",
    "Year", "Year-quarter", "Year-month", "Year + calendar quarter",
    "Year + calendar month", "LAD x year", "LAD x year-quarter",
    "LAD x year-month", "LAD x year + calendar quarter",
    "LAD x year + LAD x calendar quarter", "LAD x year + LAD x calendar month",
    "MSOA x year-quarter",
]
# The five specifications for the presentation slides, per market. The last is the headline.
SLIDES = [
    [False, "None", "None"], [True, "None", "None"],
    [True, "MSOA", "Linear trend"],
    [True, "MSOA", "Linear trend + calendar quarter"],
    [True, "MSOA", "Year"],
]


def main():
    keys = [
        f"{kind}_{m}{w}" for kind in ("nearest", "weighted")
        for m in RADII for w in ("", "_12m")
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


if __name__ == "__main__":
    main()
