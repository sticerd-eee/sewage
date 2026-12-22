"""Build the hedonic fixed-effects report from the saved radius grids.

Inputs:  results/fe_grid*.json and page.html.
Output:  ../2026-11-16-001-hedonic-fe-specifications.html.
Usage:   python3 docs/reports/2026-11-16-001-hedonic-fe-specifications/build_page.py
"""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
RADII = (250, 500, 1000)
FIELDS = (
    "panel", "controls", "location", "time", "n", "coef",
    "se_conley", "p_conley", "se_robust", "p_robust",
    "se_msoa", "p_msoa", "se_lsoa", "p_lsoa",
    "ss_resid", "properties", "properties_eff", "properties_80", "share_mixed",
)


def read_grid(path):
    """Load one grid JSON, projecting to rendered fields and dropping unrendered rows."""
    rows = json.loads(path.read_text(encoding="utf-8"))
    return [
        {k: r[k] for k in FIELDS}
        for r in rows
        if r["controls"] or r["time"] == "None"
    ]


def main():
    grids = {"prior": {}, "12m": {}}
    for radius in RADII:
        filename = "fe_grid.json" if radius == 250 else f"fe_grid_{radius}m.json"
        grids["prior"][radius] = read_grid(HERE / "results" / filename)
        grids["12m"][radius] = read_grid(HERE / "results" / f"fe_grid_12m_{radius}m.json")

    page = (HERE / "page.html").read_text(encoding="utf-8")
    page = page.replace("/*GRIDS*/", json.dumps(grids, separators=(",", ":"), allow_nan=False))
    output = HERE.parent / f"{HERE.name}.html"
    output.write_text(page, encoding="utf-8")
    print(output)


if __name__ == "__main__":
    main()
