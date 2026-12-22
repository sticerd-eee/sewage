"""Build the intensive-margin public attention report from the saved grids.

Inputs:  results/{cross,repeat}_{sales,rentals}_{250,500,1000}m.json and page.html.
Output:  ../2026-12-19-001-public-attention-intensive-fe-specifications.html.
Usage:   python3 docs/reports/2026-12-19-001-public-attention-intensive-fe-specifications/build_page.py
"""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
RADII = (250, 500, 1000)
LOCATIONS = {
    "cross": ["None", "District", "MSOA", "LSOA"],
    "repeat": ["Property"],
}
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
BENCHMARKS = {
    # Column order in did_articles_prior_<radius>m.tex, without the spill trend.
    "cross": [
        [False, "None", "None"], [True, "None", "None"],
        [True, "MSOA", "Year + calendar quarter"],
        [True, "LSOA", "Year + calendar quarter"],
        [True, "LSOA", "District x year + calendar quarter"],
    ],
    "repeat": [],
}
FIELDS = (
    "panel", "radius", "controls", "location", "time", "n", "identified", "coef",
    "ss_resid", "properties", "properties_eff", "properties_80", "share_mixed",
    "se_conley", "p_conley", "se_robust", "p_robust",
    "se_msoa", "p_msoa", "se_lsoa", "p_lsoa",
)


def read_grid(design, market, radius):
    """Load one intensive-margin grid JSON and project to rendered fields."""
    path = HERE / "results" / f"{design}_{market}_{radius}m.json"
    rows = json.loads(path.read_text(encoding="utf-8"))
    return [{k: r[k] for k in FIELDS if k in r} for r in rows]


def main():
    grids = {
        f"{design}_{radius}": [
            r for market in ("sales", "rentals")
            for r in read_grid(design, market, radius)
        ]
        for design in LOCATIONS for radius in RADII
    }
    page = (HERE / "page.html").read_text(encoding="utf-8")
    for name, value in (("GRIDS", grids), ("TIMES", TIMES),
                        ("LOCATIONS", LOCATIONS), ("BENCHMARKS", BENCHMARKS)):
        page = page.replace(
            f"/*{name}*/", json.dumps(value, separators=(",", ":"), allow_nan=False)
        )
    output = HERE.parent / f"{HERE.name}.html"
    output.write_text(page, encoding="utf-8")
    print(output)


if __name__ == "__main__":
    main()
