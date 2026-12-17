"""Build the public attention report from complete aggregate grids."""
import argparse
import json
import re
from itertools import product
from math import isfinite
from pathlib import Path

HERE = Path(__file__).resolve().parent
LOCATIONS = {
    "cross": ["None", "District", "MSOA", "LSOA"],
    "repeat": ["Year", "District x year", "MSOA x year", "LSOA x year"],
}
TIMES = {
    "cross": [
        "None", "Linear trend", "Linear trend + calendar quarter",
        "Year", "Year-quarter", "Year-month", "Year + calendar quarter",
        "Year + calendar month", "District x year", "District x year-quarter",
        "District x year-month", "District x year + calendar quarter",
        "District x year + District x calendar quarter",
        "District x year + District x calendar month", "District x year + year-quarter",
        "MSOA x year-quarter", "MSOA x year + calendar quarter", "MSOA x year + year-quarter",
        "LSOA x year + calendar quarter", "LSOA x year + year-quarter",
    ],
    "repeat": ["None", "Linear trend", "Calendar quarter", "Calendar month",
               "Year-quarter", "Year-month"],
}
SLIDES = {
    "cross": [
        [False, "None", "None"], [True, "None", "None"],
        [True, "MSOA", "Year + calendar quarter"], [True, "LSOA", "Year + calendar quarter"],
        [True, "LSOA", "District x year + calendar quarter"],
    ],
    "repeat": [[False, "MSOA x year", "Calendar quarter"], [False, "LSOA x year", "Calendar quarter"]],
}
TABLES = {
    "cross": "did_articles_prior_extensive_trend_2014_full.tex",
    "repeat": "did_attention_repeat_extensive_trend_only.tex",
}


def read_grid(design, panel, radius):
    suffix = "" if radius == 500 else f"_{radius}m"
    path = HERE / "results" / f"{design}_{panel.lower()}{suffix}.json"
    rows = json.loads(path.read_text())
    locations = LOCATIONS[design]
    controls = [False, True] if design == "cross" else [False]
    expected = {
        (trend, ctl, loc, time)
        for trend, ctl, loc, time in product([True, False], controls, locations, TIMES[design])
        if " x " not in time or locations.index(loc) >= locations.index(time.split(" x ")[0])
    }
    cells = {}
    for r in rows:
        key = tuple(r[k] for k in ("trend", "controls", "location", "time"))
        if key in cells or (r["design"], r["panel"], r["radius"]) != (design, panel, radius):
            raise ValueError(f"{path.name} has duplicate or mislabelled cell {key}")
        cells[key] = r
        for method in ("conley", "msoa", "lsoa", "robust"):
            se, p = r[f"se_{method}"], r[f"p_{method}"]
            if not (isfinite(se) and se > 0 and 0 <= p <= 1):
                raise ValueError(f"{path.name} has invalid {method} inference at {key}")
        if not (isfinite(r["coef"]) and 0 < r["ss_resid"] and
                1 <= r["properties_80"] <= r["properties"] <= r["n"] and
                1 <= r["properties_eff"] <= r["properties"] + 1e-6 and
                0 <= r["share_mixed"] <= 1 + 1e-8):
            raise ValueError(f"{path.name} has invalid diagnostics at {key}")
        terms = {
            "near_trend": r["trend"], "trend": r["time"].startswith("Linear trend"),
            "near_bin": design == "cross",
            "log_articles": not any(t in r["time"].lower() for t in ("year-quarter", "year-month")),
        }
        for term, included in terms.items():
            value = r[f"coef_{term}"]
            if (value is not None) != included or (included and not isfinite(value)):
                raise ValueError(f"{path.name} has inconsistent {term} at {key}")
    if cells.keys() != expected:
        raise ValueError(f"{path.name} has missing or unexpected cells: {cells.keys() ^ expected}")
    for (trend, ctl, loc, time), row in cells.items():
        base = cells[trend, ctl, locations[0], "None"]
        if row["ss_resid"] > base["ss_resid"] * (1 + 1e-6):
            raise ValueError(f"{path.name} has inconsistent baseline at {loc}, {time}")
        for reduced in (cells[False, ctl, loc, time], cells[trend, False, loc, time]):
            if ((row["n"], row["fe"]) != (reduced["n"], reduced["fe"]) or
                    row["ss_resid"] > reduced["ss_resid"] * (1 + 1e-6)):
                raise ValueError(f"{path.name} has inconsistent nested fits at {loc}, {time}")
    return rows


def check_slides(folder, grids):
    for design, filename in TABLES.items():
        lines = (folder / filename).read_text().splitlines()
        values = [re.findall(r"\\num\{([^}]+)\}", line) for line in lines if r"\num{" in line]
        rows = grids[f"{design}_500"]
        columns = [next(r for r in rows if r["panel"] == panel and r["trend"]
                        and [r["controls"], r["location"], r["time"]] == spec)
                   for panel in ("Sales", "Rentals") for spec in SLIDES[design]]
        for field, index in (("coef", 0), ("se_conley", 1), ("coef_near_trend", 2),
                             ("coef_log_articles", 4), ("n", 6)):
            actual = [round(r[field], 3) for r in columns]
            expected = list(map(float, values[index]))
            if actual != expected:
                raise ValueError(f"{filename} {field} mismatch: {actual} vs {expected}")
        print(f"Matched {len(columns)} columns in {filename}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--slide-tables", type=Path, help="Check the original slide tables before building")
    args = parser.parse_args()
    grids = {f"{design}_{radius}": [r for panel in ("Sales", "Rentals")
                                    for r in read_grid(design, panel, radius)]
             for design in LOCATIONS for radius in (250, 500, 1000)}
    if args.slide_tables:
        check_slides(args.slide_tables, grids)
    page = (HERE / "page.html").read_text()
    for name, value in (("GRIDS", grids), ("TIMES", TIMES),
                        ("LOCATIONS", LOCATIONS), ("SLIDES", SLIDES)):
        page = page.replace(f"/*{name}*/", json.dumps(value, separators=(",", ":"), allow_nan=False))
    output = HERE.parent / f"{HERE.name}.html"
    output.write_text(page)
    print(output)
