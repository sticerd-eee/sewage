"""Build the public attention report from the saved aggregate grids."""
import json
from pathlib import Path

HERE = Path(__file__).resolve().parent
LOCATIONS = {
    "cross": ["None", "District", "MSOA", "LSOA"],
    "repeat": ["Year", "District x year", "MSOA x year", "LSOA x year"],
}
LOCATIONS["sas"] = LOCATIONS["cross"]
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
TIMES["sas"] = TIMES["cross"]
SLIDES = {
    # The six specifications for the presentation slides, per market.
    "cross": [
        [False, "None", "None"], [True, "None", "None"],
        [True, "MSOA", "None"], [True, "MSOA", "Year"],
        [True, "MSOA", "District x year"], [True, "MSOA", "District x year-quarter"],
    ],
    "repeat": [[False, "MSOA x year", "Calendar quarter"], [False, "LSOA x year", "Calendar quarter"]],
    # The six columns per market of the SAS table in the short presentation.
    "sas": [
        [False, "None", "None"], [True, "None", "None"],
        [True, "MSOA", "None"], [True, "LSOA", "None"],
        [True, "LSOA", "District x year"], [True, "LSOA", "District x year + calendar quarter"],
    ],
}


def read_grid(design, panel, radius):
    suffix = "" if radius == 500 else f"_{radius}m"
    return json.loads((HERE / "results" / f"{design}_{panel.lower()}{suffix}.json").read_text())


grids = {f"{design}_{radius}": [r for panel in ("Sales", "Rentals")
                                for r in read_grid(design, panel, radius)]
         for design in LOCATIONS for radius in (250, 500, 1000)}
page = (HERE / "page.html").read_text()
for name, value in (("GRIDS", grids), ("TIMES", TIMES),
                    ("LOCATIONS", LOCATIONS), ("SLIDES", SLIDES)):
    page = page.replace(f"/*{name}*/", json.dumps(value, separators=(",", ":")))
output = HERE.parent / f"{HERE.name}.html"
output.write_text(page)
print(output)
