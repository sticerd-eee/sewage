"""Print the audit's opening summary from the same local HTML as the full report."""
from pathlib import Path
from playwright.sync_api import sync_playwright

root = Path(__file__).resolve().parent
dest = root / "output" / "pdf" / "sewage-spills-and-property-prices.pdf"
dest.parent.mkdir(exist_ok=True, parents=True)
style = """
@page {size: A4; margin: 14mm 17mm 13mm}
@media print {
  :root, body {background: white; font: 10.5pt/1.33 -apple-system, BlinkMacSystemFont, sans-serif;
              print-color-adjust: exact; -webkit-print-color-adjust: exact}
  header {border-top: 3pt solid #00675e; padding: 8pt 0 0}
  header .over {font-size: 8pt; color: #00675e}
  h1 {font-size: 27pt; margin: 9pt 0 6pt; line-height: 1.05; letter-spacing: -.025em}
  .intro {font-size: 11.6pt; line-height: 1.37; margin: 0 0 9pt}
  footer, section:not(#summary), #summary .num, .summary-links {display: none}
  #summary {padding: 0; border: 0; max-width: none}
  #summary h2, #summary h3 {font: bold 12.6pt/1.2 -apple-system,BlinkMacSystemFont,sans-serif;
                            color: #00675e; letter-spacing: -.018em; margin: 10pt 0 4pt}
  #summary p {margin: 4pt 0 6pt; text-wrap: pretty}
  #summary .note {font-size: 9pt; line-height: 1.3}
  .price-gap {margin: 7pt 0; font-size: 10.6pt}
  .price-gap th,.price-gap td {padding: 4pt 8pt}
  .price-gap th:first-child {width: 46%}
  #summary p.call {margin: 10pt 0 0; padding: 8pt 11pt; border-left-width: 3pt}
  .call b {color: #00554e}
}
"""
with sync_playwright() as pw:
    browser = pw.chromium.launch(headless=True)
    page = browser.new_page(offline=True)
    page.goto(root.with_suffix(".html").as_uri())
    assert page.get_attribute("body", "data-ready") == "yes"
    assert page.locator("#summary .price-gap tbody tr").count() == 3
    page.add_style_tag(content=style)
    page.pdf(path=dest, format="A4", print_background=True)
    browser.close()
print(dest)
