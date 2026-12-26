"""Check tracked Quarto sources and report inputs without executing the book."""

import ast
import json
import re
import subprocess
from collections import Counter
from pathlib import Path

import yaml


def read(path):
    if path not in files:
        raise ValueError(f"Missing tracked file: {path}")
    return path.read_text(encoding="utf-8")


def chapters(items):
    for item in items:
        if isinstance(item, str):
            yield item
        else:
            yield from chapters(item["chapters"])


def check_book():
    book = Path("book")
    config = yaml.safe_load(read(book / "_quarto.yml"))
    pages = list(chapters(config["book"]["chapters"]))
    if "index.qmd" not in pages or "hedonic_regs.qmd" in pages:
        raise ValueError("Check the book index and archived chapter configuration")

    read(book / config["bibliography"])
    read(book / config["format"]["html"]["css"])
    sources = {page: read(book / page) for page in pages}
    text = "\n".join(sources.values())
    labels = Counter(re.findall(r"\{#((?:sec|fig)-[\w-]+)", text))
    duplicates = sorted(key for key, n in labels.items() if n > 1)
    missing = sorted(set(re.findall(r"@(sec-[\w-]+)", text)) - labels.keys())
    if duplicates or missing:
        raise ValueError(f"Duplicate labels: {duplicates}. Missing sections: {missing}")

    resources = config["project"]["resources"]
    archive = "hedonic_regs.html"
    section = "sec-07-hedonics-regs"
    if (archive not in resources or f'({archive}#{section})' not in sources["index.qmd"]
            or f'id="{section}"' not in read(book / archive)):
        raise ValueError("Check the archived hedonic chapter and its index link")
    print(f"Checked {len(pages)} chapters and the static archive.")


def grid_names(slug):
    radii = (250, 500, 1000)
    if slug == "hedonics":
        return ["fe_grid", "fe_grid_500m", "fe_grid_1000m"] + [
            f"fe_grid_12m_{r}m" for r in radii
        ]
    if slug == "upstream-downstream":
        stems = ["bins_250"] + [f"{kind}_{r}" for kind in ("nearest", "weighted") for r in radii]
        return [stem + window for stem in stems for window in ("", "_12m")]
    if slug == "public-attention":
        designs, suffixes = ("cross", "repeat", "sas"), ("_250m", "", "_1000m")
    elif slug == "public-attention-intensive":
        designs, suffixes = ("cross", "repeat"), [f"_{r}m" for r in radii]
    else:
        raise ValueError(f"Unknown report: {slug}")
    return [f"{design}_{market}{suffix}" for design in designs
            for market in ("sales", "rentals") for suffix in suffixes]


def check_reports():
    tree = ast.parse(read(Path("book/build_reports.py")))
    reports = next(ast.literal_eval(node.value) for node in tree.body
                   if isinstance(node, ast.Assign) and isinstance(node.targets[0], ast.Name)
                   and node.targets[0].id == "REPORTS")
    for slug, (_, folder) in reports.items():
        root = Path("docs/reports") / folder
        ast.parse(read(root / "build_page.py"), filename=str(root / "build_page.py"))
        template = read(root / "page.html")
        for marker in ("<main>", "</style>", "/*GRIDS*/"):
            if template.count(marker) != 1:
                raise ValueError(f"Expected one {marker} in {folder}/page.html")
        for name in grid_names(slug):
            grid = root / "results" / f"{name}.json"
            if not json.loads(read(grid)):
                raise ValueError(f"Empty report grid: {grid}")
    print(f"Checked templates and saved inputs for {len(reports)} reports.")


if __name__ == "__main__":
    # The book also tracks links to local directories outside the checkout.
    entries = subprocess.check_output(
        ["git", "ls-files", "--stage", "-z", "--", "book", "docs/reports"], text=True
    )
    files = {Path(row.split("\t", 1)[1]) for row in entries.split("\0") if row.startswith("100")}
    check_book()
    check_reports()
