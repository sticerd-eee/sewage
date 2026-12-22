"""Build the standalone interactive reports for the Quarto site or gh-pages.

Inputs:  docs/reports/<source>/build_page.py and its generated sibling HTML.
Outputs: book/<QUARTO_PROJECT_OUTPUT_DIR|_site>/reports/<slug>.html.
Env:     QUARTO_PROJECT_OUTPUT_DIR (defaults to "_site").
Usage:   python3 book/build_reports.py
"""
import os
import subprocess
import sys
from pathlib import Path

BOOK = Path(__file__).resolve().parent
SOURCES = BOOK.parent / "docs" / "reports"
DESTINATION = BOOK / (os.environ.get("QUARTO_PROJECT_OUTPUT_DIR") or "_site") / "reports"
REPORTS = {
    "hedonics": ("Hedonics", "2026-11-16-001-hedonic-fe-specifications"),
    "upstream-downstream": ("Upstream and downstream", "2026-12-15-001-upstream-downstream-fe-specifications"),
    "public-attention": (
        "Public attention (extensive margin)", "2026-12-02-001-public-attention-fe-specifications",
    ),
    "public-attention-intensive": (
        "Public attention (intensive margin)", "2026-12-19-001-public-attention-intensive-fe-specifications",
    ),
}

STYLE = """
.report-links { display:flex; flex-wrap:wrap; gap:6px 20px; margin:0 0 22px;
  padding-bottom:10px; border-bottom:1px solid var(--rule); font-size:13px; }
.report-links a { color:var(--accent); text-decoration:none; }
.report-links a:hover, .report-links a:focus-visible { text-decoration:underline; }
.report-links [aria-current] { color:var(--ink); font-weight:600; }
"""


def site_page(slug, source):
    """Run a report's build_page.py and inject the cross-report navigation bar."""
    subprocess.run([sys.executable, SOURCES / source / "build_page.py"], check=True)
    html = (SOURCES / f"{source}.html").read_text(encoding="utf-8")
    if html.count("<main>") != 1 or html.count("</style>") != 1:
        raise ValueError(f"Unexpected report template for {source}")
    links = []
    for key, (title, _) in REPORTS.items():
        current = ' aria-current="page"' if key == slug else ""
        links.append(f'<a href="{key}.html"{current}>{title}</a>')
    nav = '<nav class="report-links" aria-label="Empirical reports">' + "".join(links) + "</nav>"
    return html.replace("</style>", STYLE + "</style>", 1).replace("<main>", "<main>\n" + nav, 1)


def main():
    pages = {slug: site_page(slug, source) for slug, (_, source) in REPORTS.items()}
    DESTINATION.mkdir(parents=True, exist_ok=True)
    for slug, page in pages.items():
        (DESTINATION / f"{slug}.html").write_text(page, encoding="utf-8")


if __name__ == "__main__":
    main()
