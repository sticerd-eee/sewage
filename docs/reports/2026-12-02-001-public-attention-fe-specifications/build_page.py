"""Build the extensive-margin public attention report from the saved grids.

Inputs:  results/{cross,repeat,sas}_{sales,rentals}*.json and page.html.
Output:  ../2026-12-02-001-public-attention-fe-specifications.html.
Usage:   python3 docs/reports/2026-12-02-001-public-attention-fe-specifications/build_page.py
"""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
RADII = (250, 500, 1000)
LOCATIONS = {
    "cross": ["None", "District", "MSOA", "LSOA"],
    "repeat": ["Property"],
}
LOCATIONS["sas"] = LOCATIONS["cross"]
TIMES = [
    "None", "Linear trend", "Linear trend + calendar quarter",
    "Year", "Year-quarter", "Year-month", "Year + calendar quarter",
    "Year + calendar month", "District x year", "District x year-quarter",
    "District x year-month", "District x year + calendar quarter",
    "District x year + District x calendar quarter",
    "District x year + District x calendar month", "District x year + year-quarter",
    "MSOA x year-quarter", "MSOA x year + calendar quarter", "MSOA x year + year-quarter",
    "LSOA x year + calendar quarter", "LSOA x year + year-quarter",
]
SLIDES = {
    # The specifications for the presentation slides, per market. The last is the headline.
    "cross": [
        [False, "None", "None"], [True, "None", "None"],
        [True, "MSOA", "Linear trend"],
        [True, "MSOA", "Linear trend + calendar quarter"],
        [True, "MSOA", "Year"],
    ],
    "repeat": [
        [False, "Property", "Linear trend"],
        [False, "Property", "Linear trend + calendar quarter"],
        [False, "Property", "Year"],
    ],
}
SLIDES["sas"] = SLIDES["cross"]
FIELDS = (
    "panel", "radius", "trend", "controls", "location", "time", "n", "coef",
    "ss_resid", "properties", "properties_eff", "properties_80", "share_mixed",
    "se_conley", "p_conley", "se_robust", "p_robust",
    "se_msoa", "p_msoa", "se_lsoa", "p_lsoa",
)


def read_grid(design, panel, radius):
    """Load one design/market/radius grid (500 m omits the suffix) and project to rendered rows."""
    suffix = "" if radius == 500 else f"_{radius}m"
    path = HERE / "results" / f"{design}_{panel.lower()}{suffix}.json"
    rows = json.loads(path.read_text(encoding="utf-8"))
    return [
        {k: r[k] for k in FIELDS if k in r}
        for r in rows
        if design == "repeat" or r["controls"] or r["time"] == "None"
    ]


def main():
    grids = {
        f"{design}_{radius}": [
            r for panel in ("Sales", "Rentals")
            for r in read_grid(design, panel, radius)
        ]
        for design in LOCATIONS for radius in RADII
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
