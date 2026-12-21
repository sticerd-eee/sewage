"""Build the intensive-margin public attention report from the saved aggregate grids."""
import argparse
import json
import math
import re
from pathlib import Path

HERE = Path(__file__).resolve().parent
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


def read_grid(design, market, radius):
    path = HERE / "results" / f"{design}_{market}_{radius}m_plain.json"
    rows = json.loads(path.read_text())
    locations = LOCATIONS[design]
    expected = {
        (controls, loc, time)
        for controls in ([True, False] if design == "cross" else [False])
        for loc in locations for time in TIMES
        if design == "repeat" or " x " not in time
        or locations.index(loc) >= locations.index(time.split(" x ")[0])
    }
    for row in rows:
        key = (row["controls"], row["location"], row["time"])
        if (row["design"], row["panel"], row["radius"], row.pop("trend")) != (
            design, market.title(), radius, False
        ) or key not in expected:
            raise ValueError(f"{path.name}: unexpected or duplicate {key}")
        expected.remove(key)
        if row.pop("coef_spill_trend", None) is not None:
            raise ValueError(f"{path.name}: unexpected spill trend in {key}")
        if not row["identified"]:
            print(f"{path.name}: interaction not identified in {key}")
            continue
        if not (0 < row["properties_80"] <= row["properties"] <= row["n"]
                and 0 < row["properties_eff"] <= row["properties"] + 1e-6
                and 0 <= row["share_mixed"] <= 1 and row["ss_resid"] > 0
                and math.isfinite(row["coef"]) and math.isfinite(row["coef_spill"])
                and (row["coef_log_articles"] is None) == ("yq" in row["fe"] or "ym" in row["fe"])
                and row["fwl_error"] < 1e-4 * row["se_conley"]):
            raise ValueError(f"{path.name}: invalid estimates or diagnostics for {key}")
        for method in ("conley", "msoa", "lsoa", "robust"):
            se = row[f"se_{method}"]
            if not (math.isfinite(se) and se > 0 and 0 <= row[f"p_{method}"] <= 1):
                raise ValueError(f"{path.name}: invalid {method} inference for {key}")
    if expected:
        raise ValueError(f"{path.name}: missing {expected}")
    return rows


def check_tables(rows, directory, radius):
    path = directory / f"did_articles_prior_{radius}m.tex"
    lines = path.read_text().splitlines()
    interaction = next(i for i, line in enumerate(lines) if line.startswith("{Spills per week"))
    counts = next(i for i, line in enumerate(lines) if line.startswith("Observations &"))
    columns = {(r["panel"], r["controls"], r["location"], r["time"]): r
               for r in rows}
    ordered = [columns[(panel, *key)] for panel in ("Sales", "Rentals")
               for key in BENCHMARKS["cross"]]
    for index, field in [(interaction, "coef"), (interaction + 1, "se_conley"), (counts, "n")]:
        values = re.findall(r"\\num\{([-0-9.]+)\}", lines[index])
        if len(values) != len(ordered):
            raise ValueError(f"{path.name}: expected ten {field} values")
        for col, (row, value) in enumerate(zip(ordered, values), 1):
            tolerance = 0 if field == "n" else 0.0005
            if abs(row[field] - float(value)) > tolerance:
                raise ValueError(f"{path.name} ({col}) {field}: {row[field]} vs {value}")
    print(f"{path.name}: 10 interaction estimates, standard errors and sample sizes match")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--tables", type=Path, help="Check against saved did_articles_prior tables")
    args = parser.parse_args()
    grids = {}
    for design in LOCATIONS:
        for radius in (250, 500, 1000):
            rows = [r for market in ("sales", "rentals")
                    for r in read_grid(design, market, radius)]
            if args.tables and design == "cross":
                check_tables(rows, args.tables, radius)
            grids[f"{design}_{radius}"] = rows

    page = (HERE / "page.html").read_text()
    for name, value in (("GRIDS", grids), ("TIMES", TIMES),
                        ("LOCATIONS", LOCATIONS), ("BENCHMARKS", BENCHMARKS)):
        page = page.replace(f"/*{name}*/", json.dumps(value, separators=(",", ":"), allow_nan=False))
    output = HERE.parent / f"{HERE.name}.html"
    output.write_text(page)
    print(f"{sum(map(len, grids.values()))} specifications in {output}")


if __name__ == "__main__":
    main()
