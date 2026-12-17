"""Build the standalone report from aggregate estimates only."""
import json
from itertools import product
from math import isclose, isfinite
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


def read_grid(key):
    rows = json.loads((HERE / "results" / f"{key}.json").read_text())
    bins = range(1, 5) if key == "bins_250" else [0]
    expected = {
        (panel, ctl, band, loc, time)
        for panel, ctl, band, loc, time in product(
            ["Sales", "Rentals"], [True, False], bins, LOCATIONS, TIMES
        )
        if not (loc == "LAD" and time.startswith("LAD x"))
        and not (loc in ("None", "LAD") and time == "MSOA x year-quarter")
    }
    cells = {}
    for r in rows:
        k = tuple(r[name] for name in ("panel", "controls", "bin", "location", "time"))
        cell = cells.setdefault(k, {})
        if r["term"] in cell:
            raise ValueError(f"{key} has a duplicate term at {k}")
        cell[r["term"]] = r
        for method in ("conley", "robust", "msoa", "lsoa"):
            if not (r[f"se_{method}"] > 0 and 0 <= r[f"p_{method}"] <= 1):
                raise ValueError(f"{key} has invalid {method} inference at {k}")
        if not (isfinite(r["coef"]) and r["ss_resid"] > 0 and
                1 <= r["properties_80"] <= r["properties"] <= r["n"] and
                1 <= r["properties_eff"] <= r["properties"] + 1e-6 and
                0 <= r["share_mixed"] <= 1 + 1e-8):
            raise ValueError(f"{key} has invalid diagnostics at {k}")
    if cells.keys() != expected:
        raise ValueError(f"{key} has missing or unexpected specifications")
    for k, cell in cells.items():
        if cell.keys() != {"up", "down", "diff"} or len({r["n"] for r in cell.values()}) != 1:
            raise ValueError(f"{key} has incomplete pairs at {k}")
        if not isclose(cell["up"]["coef"] - cell["down"]["coef"],
                       cell["diff"]["coef"], abs_tol=1e-12):
            raise ValueError(f"{key} has an inconsistent difference at {k}")
    return rows


if __name__ == "__main__":
    grids = {f"{kind}_{m}": read_grid(f"{kind}_{m}")
             for kind in ("nearest", "weighted") for m in (250, 500, 1000)}
    grids["bins_250"] = read_grid("bins_250")
    page = (HERE / "page.html").read_text()
    for name, value in (("GRIDS", grids), ("TIMES", TIMES),
                        ("LOCATIONS", LOCATIONS), ("SLIDES", SLIDES)):
        page = page.replace(f"/*{name}*/", json.dumps(value, separators=(",", ":"), allow_nan=False))
    output = HERE.parent / f"{HERE.name}.html"
    output.write_text(page)
    print(output)
