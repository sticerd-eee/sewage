#!/usr/bin/env python3
"""LexisNexis Candidate Articles Download

Purpose: Download UK news articles matching the candidate sewage search from
         LexisNexis in resumable, <=500-article ZIP deliveries.

Author: Jacopo Olivieri
Date: 2026-12-11

Usage:
  uv run python scripts/python/01_data_ingestion/download_lexis_nexis_candidate_articles.py [--status] [--dry-run] [--deliveries N]

Inputs:
  - data/raw/lexis_nexis/candidate_articles/blocks.csv (name, source, start, end:
    assigned date blocks per operator)
  - data/raw/lexis_nexis/candidate_articles/deliveries_*.csv (logged ranges across team)

Outputs:
  - data/raw/lexis_nexis/candidate_articles/{newspapers,web}/<start>_<end>.zip
    (one Word document per article)
  - data/raw/lexis_nexis/candidate_articles/deliveries_<name>.csv (one row per attempt)
  - data/raw/lexis_nexis/candidate_articles/failed_articles_<name>.csv (export failures)

Local State:
  - ~/.lexis_nexis_browser/{profile,name.txt,last_delivery}

Notes:
  Requests a delivery every 30 minutes until Nexis refuses one and resumes from all
  deliveries_*.csv logs. A ZIP whose counts do not add up is kept and listed for
  review, and its dates are not requested again.
  See docs/lexis_nexis_candidate_articles_download.md for operational details.
"""

import argparse
import csv
import io
import os
import re
import subprocess
import sys
import time
import xml.etree.ElementTree as ET
import zipfile
from datetime import date, datetime, timedelta
from pathlib import Path

from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import TimeoutError as PlaywrightTimeout
from playwright.sync_api import sync_playwright
from pyprojroot import here

# Configuration
############################################################

# Search query and filter vocabulary
HOME = "https://advance.lexis.com/nexis?federationidp=WTX3KD59615"
TERMS = (
    'sewage OR "storm overflow" OR "storm overflows" OR "combined sewer overflow" OR '
    '"combined sewer overflows" OR "burst sewer" OR "burst sewers"'
)
QUERY = (
    f"hlead({TERMS}) AND (spill! OR overflow! OR discharg! OR dump! OR leak! OR pollut! OR "
    "contaminat! OR raw OR untreated OR outfall! OR effluent OR incident!)"
)
SOURCE_TYPES = {"newspapers": "Newspapers", "web": "Web-based Publications"}
FILTERS = {
    "publicationtype": "Source Type",
    "language": "Source Language",
    "location-bis": "Source Location",
}
UK = "United Kingdom of Great Britain & Northern Ireland"
# Fixed English month abbreviations so timeline chips stay independent of OS locale.
MONTHS = "Jan Feb Mar Apr May Jun Jul Aug Sep Oct Nov Dec".split()

# Paths, log schema, and local state
ROOT = here("data/raw/lexis_nexis/candidate_articles")
# Kept outside Dropbox so Chromium profiles, identity, and pacing stay machine-local.
BROWSER = Path.home() / ".lexis_nexis_browser"
STAMP = BROWSER / "last_delivery"
FIELDS = ["source", "start", "end", "hits", "files", "zip", "downloaded_at"]

# Delivery quota, pacing, and span sizing
DELIVERY_SIZE = 500  # Max articles per Nexis delivery
GAP = 30 * 60  # Seconds between deliveries (30 min)
STALL = 30 * 60  # Seconds to wait for a requested ZIP
RETRY_WAITS = [2, 4, 8, 16, 30, 30, 30]  # Minutes after each consecutive search failure
TARGET = 495  # Articles a range is sized to hold
ENOUGH = 490  # Stop searching once a range holds this many
FIT_TRIES = 5  # Date ranges tried per delivery once one fits
FIRST_SPAN = 60  # Initial lookback window in days
REFUSED = "exceeded the number of delivery requests"  # Nexis rate-limit banner text
# Logged deliveries and refusals fit a daily reset between 10:38 and 11:31 UK time.
DONE = "Today's deliveries are done. You can run again after 12:00 UK time."
TRUNCATED = "This document was truncated"
# Keep placeholders stable because the failure log matches entries by title.
TRUNCATED_TITLE = "Unknown title (Nexis cut its document list short)"
UNTITLED = "Unknown title (Nexis left the failed title blank)"
UNKNOWN = "Unknown title (not readable in the Nexis document list)"

# LexisNexis DOM selectors and browser JS helpers
# The exact News counter loads after the page. A missing badge is never zero.
COUNTS = "span[data-actualresultscount]"
# Tag existing count badges so NEWS_COUNT waits for freshly rendered results.
MARK = f"() => document.querySelectorAll('{COUNTS}').forEach(e => e.dataset.seen = 1)"
NEWS_COUNT = f"""() => {{
    const counts = [...document.querySelectorAll('{COUNTS}')];
    if (counts.some(e => e.dataset.seen)) return;
    if (document.body.innerText.includes('No documents found in News.')) return {{count: 0}};
    const news = counts.find(e => e.textContent.trim() === 'News');
    if (news && /^\\d+$/.test(news.dataset.actualresultscount))
        return {{count: Number(news.dataset.actualresultscount)}};
}}"""
# Normalize Nexis's occasional "Sept," chip abbreviation to match MONTHS.
CHIPS = """() => [...document.querySelectorAll('button.toremove')]
    .map(e => e.title.replaceAll('Sept,', 'Sep,'))"""
TIMELINE = f"() => ({CHIPS})().find(t => t.startsWith('Timeline')) || ''"
DUPLICATES_OFF = "[data-action=changeduplicates][data-value=off]"

# Runtime state: in-flight lexis.com requests tracked by watch() for settle().
PENDING = set()


# Delivery log and resume state
############################################################


def read_rows(path):
    """Read a CSV into a list of dicts, or [] if missing."""
    if not path.exists():
        return []
    with path.open(encoding="utf-8-sig", newline="") as file:
        return list(csv.DictReader(file))


def complete(row):
    return row["hits"] == row["files"] or bool(documented_failures(row))


def documented_failures(row):
    """Trust a short export when its ZIP is intact and the counts add up."""
    hits, files = int(row["hits"]), int(row["files"])
    if files >= hits or not row["zip"]:
        return []
    path = ROOT / row["zip"]
    try:
        if article_files(path) != files:
            return []
        with zipfile.ZipFile(path) as archive:
            indexes = [n for n in archive.namelist() if n.lower().endswith("_doclist.docx")]
            if len(indexes) != 1 or archive.testzip() is not None:
                return []
            with zipfile.ZipFile(io.BytesIO(archive.read(indexes[0]))) as index:
                xml = ET.fromstring(index.read("word/document.xml"))
    # A ZIP that cannot be read, for whatever reason, is not trusted.
    except Exception:
        return []

    paragraphs = ["".join(t.text or "" for t in p.findall(".//{*}t")).strip()
                  for p in xml.findall(".//{*}p")]
    lines = [p for p in paragraphs if p]
    headers = [p for p in lines if re.fullmatch(r"(?:Failed )?Documents \(\d+\)", p)]
    short = hits - files
    if headers == [f"Documents ({files})"] and lines[-1].startswith(TRUNCATED):
        return [TRUNCATED_TITLE] * short
    if headers != [f"Documents ({files})", f"Failed Documents ({short})"]:
        return []
    failed = lines[lines.index(headers[1]) + 1:]
    numbered = all(re.match(rf"^{i}\.(\s|$)", p) for i, p in enumerate(failed, 1))
    if len(failed) != short or not numbered:
        return [UNKNOWN] * short
    return [p.split(".", 1)[1].strip() or UNTITLED for p in failed]


def record_failures(log, row, titles):
    path = log.with_name(log.name.replace("deliveries_", "failed_articles_", 1))
    fields = ["source", "start", "end", "title", "zip"]
    # Preserve distinct results with identical headlines within a single export.
    existing = read_rows(path)
    with path.open("a", encoding="utf-8", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=fields)
        if not file.tell():
            writer.writeheader()
        for title in titles:
            entry = {key: row[key] for key in fields if key != "title"}
            entry["title"] = title
            if entry in existing:
                existing.remove(entry)
            else:
                writer.writerow(entry)


def latest_ranges(rows):
    """Retries overwrite the same ZIP. Keep every attempt only for quota accounting."""
    latest = {}
    for row in sorted(rows, key=lambda r: r["downloaded_at"]):
        latest[row["source"], row["start"], row["end"]] = row
    return list(latest.values())


def all_rows():
    """Load and concatenate all delivery logs across operators."""
    return latest_ranges(row for path in sorted(ROOT.glob("deliveries_*.csv")) for row in read_rows(path))


def shift(day, days):
    """Shift an ISO date string by `days` calendar days."""
    return (date.fromisoformat(day) + timedelta(days=days)).isoformat()


def gaps(block, rows):
    """Stretches of the block never delivered, newest first."""
    done = [(r["end"], r["start"]) for r in rows if r["source"] == block["source"]]
    day = block["end"]
    found = []
    for end, start in sorted(done, reverse=True):
        if end < block["start"] or day < block["start"]:
            break
        if start > day:
            continue
        if end < day:
            found.append((shift(end, 1), day))
        day = shift(start, -1)
    if day >= block["start"]:
        found.append((block["start"], day))
    return found


def review(blocks, rows):
    """Delivered ranges whose counts do not add up."""
    return sorted({f"{r['source']} {r['start']} to {r['end']} ({r['files']} of {r['hits']})"
                   for b in blocks for r in rows
                   if r["source"] == b["source"] and r["start"] <= b["end"]
                   and r["end"] >= b["start"] and not complete(r)})


def today():
    return date.today().isoformat()


def delivered_today(rows):
    """Return ZIP-backed deliveries logged today."""
    # Zero-hit audit rows have an empty zip (no quota used).
    return [r for r in rows if r["zip"] and r["downloaded_at"][:10] == today()]


# Date ranges, timeline chips, and archive checks
############################################################


def next_span(span, count):
    """Days to try next so the range holds close to the target number of articles."""
    # Floor count at 30 to cap single-step window expansion on sparse or zero-hit ranges.
    return max(1, span * TARGET // max(count, 30))


def initial_span(rows, source):
    # Estimate initial span from the last non-empty delivery's article density.
    for row in reversed(rows):
        if row["source"] == source and complete(row) and int(row["files"]):
            days = (date.fromisoformat(row["end"]) - date.fromisoformat(row["start"])).days + 1
            return next_span(days, int(row["hits"]))
    return FIRST_SPAN


def timeline_label(start, end):
    """Format a date range as the Nexis Timeline filter chip string."""
    days = (f"{d.day:02d} {MONTHS[d.month - 1]}, {d.year}" for d in (start, end))
    return "Timeline: " + " to ".join(days)


def timeline_dates(label):
    """Parse a Nexis Timeline chip label back into [start, end] dates."""
    start, end = label.removeprefix("Timeline: ").split(" to ")
    parts = (part.replace(",", "").split() for part in (start, end))
    return [date(int(year), MONTHS.index(month) + 1, int(day)) for day, month, year in parts]


def article_files(path):
    """Count article .docx files in a delivery ZIP, excluding Nexis's *_doclist.docx index."""
    with zipfile.ZipFile(path) as archive:
        names = [name.lower() for name in archive.namelist()]
    return sum(name.endswith(".docx") and not name.endswith("_doclist.docx") for name in names)


# Runner identity, status, and host helpers
############################################################


def runner_name(blocks):
    """Load or prompt for the operator name matching blocks.csv."""
    names = {b["name"].lower(): b["name"] for b in blocks}
    saved = BROWSER / "name.txt"
    name = saved.read_text().strip() if saved.exists() else ""
    while name not in names:
        name = input(f"Which of these are you? {', '.join(sorted(names))}: ").strip().lower()
    BROWSER.mkdir(exist_ok=True)
    saved.write_text(name)
    return names[name]


def status(blocks):
    """Print saved article totals and remaining date gaps for every block."""
    rows = all_rows()
    for block in blocks:
        saved = [r for r in rows if complete(r) and r["source"] == block["source"]
                 and r["start"] <= block["end"] and r["end"] >= block["start"]]
        # A ZIP that straddles reassigned blocks has no per-day article counts.
        total = ""
        if all(block["start"] <= r["start"] and r["end"] <= block["end"] for r in saved):
            total = f"{sum(int(r['files']) for r in saved):,} articles saved, "
        left = "; ".join(f"{start} to {end}" for start, end in gaps(block, rows))
        parked = review([block], rows)
        state = "downloaded" if parked else "complete"
        if left:
            state = f"still to do {left}"
        print(
            f"{block['name']:<10}{block['source']:<11}{block['start']} to {block['end']}: "
            f"{total}{state}" + "".join(f"; needs review {r}" for r in parked)
        )


def print_review(blocks, rows):
    if parked := review(blocks, rows):
        print("Please send Jacopo these dates for review:", *parked, sep="\n")


def keep_awake():
    """Prevent OS idle sleep while the downloader process is running."""
    if sys.platform == "darwin":
        # -i blocks idle sleep; -w ties caffeinate's lifetime to this PID.
        subprocess.Popen(["caffeinate", "-i", "-w", str(os.getpid())])
    elif sys.platform == "win32":
        import ctypes

        # ES_CONTINUOUS | ES_SYSTEM_REQUIRED prevents idle sleep until exit.
        ctypes.windll.kernel32.SetThreadExecutionState(0x80000001)


# Browser setup and page synchronisation
############################################################


def open_browser(play):
    """Launch a persistent Chromium context, installing Playwright Chromium if missing."""
    BROWSER.mkdir(exist_ok=True)
    options = dict(
        user_data_dir=BROWSER / "profile",
        headless=False,
        accept_downloads=True,
        viewport={"width": 1400, "height": 900},
    )
    try:
        return play.chromium.launch_persistent_context(**options)
    except PlaywrightError as exc:
        if "Executable doesn't exist" not in str(exc):
            raise
        subprocess.run([sys.executable, "-m", "playwright", "install", "chromium"], check=True)
        return play.chromium.launch_persistent_context(**options)


def watch(page):
    """Track the requests Nexis has in flight, so that `settle` can wait for them."""

    def started(request):
        # Ignore static assets (images/CSS/scripts); only page and API calls affect results.
        if "lexis.com" in request.url and request.resource_type in ("document", "xhr", "fetch"):
            PENDING.add(request)

    page.on("request", started)
    page.on("requestfinished", PENDING.discard)
    page.on("requestfailed", PENDING.discard)


def settle(page):
    """Wait until Nexis has been quiet for two seconds.

    Nexis redraws the count before it has finished updating the search behind the page, and
    a step taken in between is applied to the search as it was before.
    """
    # 240 * 250ms = 60s cap; 8 consecutive empty ticks = 2s of network quiet.
    quiet = 0
    for _ in range(240):
        page.wait_for_timeout(250)
        quiet = 0 if PENDING else quiet + 1
        if quiet == 8:
            return
    # Fallback: drop wedged/long-lived requests so later steps do not stall.
    PENDING.clear()
    raise PlaywrightTimeout("Nexis was still updating the search after 60 seconds.")


def refreshed(page, action):
    """Run a step that changes the results and return the News count Nexis draws after it."""
    page.evaluate(MARK)
    action()
    count = page.wait_for_function(NEWS_COUNT, polling=250, timeout=120_000).json_value()
    settle(page)
    return count["count"]


# LexisNexis search and delivery
############################################################


def refine(page, pod, value):
    """Expand a filter pod, select a value, and wait for its filter chip."""
    button = page.locator(f"#podfiltersbutton{pod}")
    if button.get_attribute("data-action") == "expand":
        button.click()
    options = page.locator(f'ul.filters[data-id="{pod}"]')
    options.locator("input[type=checkbox]").first.wait_for(state="attached")
    option = options.locator(f'input[data-value="{value}"]')
    if not option.count():
        options.locator("[data-action=moreless]").click()
        option.wait_for(state="attached")
    refreshed(page, options.locator(f'label[for="{option.get_attribute("id")}"]').click)
    page.locator(f'button.toremove[title="{FILTERS[pod]}: {value}"]').wait_for(timeout=120_000)


def search(page, source):
    """Open Nexis, run the candidate query, apply filters, and disable duplicate grouping."""
    # Allow 20s for a cached session before waiting up to 15 min for manual LSE SSO login.
    page.goto(HOME, wait_until="domcontentloaded")
    box = page.locator("lng-expanding-textarea")
    try:
        box.wait_for(timeout=20_000)
    except PlaywrightTimeout:
        if "throttled" in page.url:
            raise
        print("Sign in to LSE in the browser window.", flush=True)
        box.wait_for(timeout=15 * 60 * 1000)
    settle(page)

    # Insert query atomically to avoid typing quirks, and retry the date dropdown during hydration.
    box.click()
    page.keyboard.insert_text(QUERY)
    dates = page.locator("date-selector")
    chosen = dates.locator(".dropdown-label", has_text="All available dates")
    for _ in range(5):
        if chosen.count():
            break
        try:
            dates.locator("button.options-button").click(timeout=5_000)
            dates.locator('button[data-track="All available dates"]').click(timeout=5_000)
            chosen.wait_for(timeout=5_000)
        except PlaywrightTimeout:
            page.keyboard.press("Escape")
    chosen.wait_for(timeout=5_000)

    # Submit search and apply filters (Europe must precede UK in Nexis's nested location tree).
    page.get_by_role("button", name="Search", exact=True).click()
    page.locator("#podfiltersbuttonpublicationtype").wait_for(timeout=120_000)
    settle(page)
    refine(page, "publicationtype", SOURCE_TYPES[source])
    refine(page, "language", "English")
    refine(page, "location-bis", "Europe")
    refine(page, "location-bis", UK)

    # Disable duplicate grouping unless already active (.la-Correct marks the selected item).
    off = page.locator(DUPLICATES_OFF).first
    if not off.locator(".la-Correct").count():
        page.locator("li.more-dropdown > button.trigger").click()
        refreshed(page, off.click)
        off.locator(".la-Correct").wait_for(state="attached", timeout=120_000)


def set_dates(page, start, end):
    """Apply the date range and return the News count for it."""
    label = timeline_label(start, end)
    shown = page.evaluate(TIMELINE)
    if shown == label:
        return page.wait_for_function(NEWS_COUNT, polling=250).json_value()["count"]

    if shown:
        # Nexis only accepts new dates inside the range already applied. A chip such as
        # "Previous 2 years" has no dates to compare and is removed.
        try:
            old = timeline_dates(shown)
        except ValueError:
            old = None
        if not old or not old[0] <= start <= end <= old[1]:
            refreshed(page, page.locator('button.toremove[title^="Timeline"]').click)

    if not page.locator(".date-form .min-val").is_visible():
        page.locator("#podfiltersbuttondatestr-news").click()
    for selector, value in ((".min-val", start), (".max-val", end)):
        field = page.locator(".date-form " + selector)
        field.fill(value.strftime("%d/%m/%Y"))
        # Tab blurs the input so Nexis validates the date and enables Save.
        field.press("Tab")
    count = refreshed(page, page.locator(".date-form .save").click)
    page.wait_for_function(f"label => ({TIMELINE})() === label", arg=label, timeout=120_000)
    return count


def next_guess(fits, over):
    """Span to try next, between the longest (span, count) that fits and the shortest that does not."""
    if not over:
        return max(fits[0] + 1, min(8 * fits[0], next_span(*fits)))
    if not fits[0]:
        return min(over[0] - 1, next_span(*over))
    # Size the step from the density of the days between the two ranges.
    per_day = (over[1] - fits[1]) / (over[0] - fits[0])
    return min(over[0] - 1, max(fits[0] + 1, fits[0] + int((TARGET - fits[1]) / per_day)))


def fit(page, end, floor, span):
    """Find the longest range ending on `end` that fits in one delivery, in a few tries."""
    limit = (end - floor).days + 1
    fits, over = (0, 0), None
    tries = 0
    while True:
        span = min(span, limit)
        count = set_dates(page, end - timedelta(days=span - 1), end)
        # Growing towards a sparse floor ends by itself, so only narrowing counts.
        tries += over is not None
        if count <= DELIVERY_SIZE:
            fits = max(fits, (span, count))
        elif span == 1:
            raise SystemExit(f"{end} alone has {count} articles, more than one delivery holds.")
        else:
            over = min(over or (span, count), (span, count))
        if fits[0] and (fits[1] >= ENOUGH or fits[0] == limit or tries >= FIT_TRIES
                        or over and over[0] == fits[0] + 1):
            break
        span = next_guess(fits, over)
    start = end - timedelta(days=fits[0] - 1)
    if span != fits[0]:
        set_dates(page, start, end)
    return start, fits[1]


def confirm(page, source, start, end, count):
    """Reload the results and check that Nexis itself holds these filters and this count."""
    # Full reload verifies server-side filter state rather than stale client-side DOM.
    found = refreshed(page, lambda: page.reload(wait_until="domcontentloaded"))
    expected = {
        f"Source Type: {SOURCE_TYPES[source]}",
        "Source Language: English",
        "Source Location: Europe",
        f"Source Location: {UK}",
        timeline_label(start, end),
    }
    shown = set(page.evaluate(CHIPS))
    off = page.locator(DUPLICATES_OFF).first.locator(".la-Correct").count()
    if shown != expected:
        raise ValueError(f"Unexpected Nexis filters: {sorted(shown)}")
    if not off:
        raise ValueError("Nexis has not disabled duplicate grouping.")
    if found != count:
        raise ValueError(f"Nexis shows {found} articles, expected {count}.")


def prepare_delivery(page, count, target, dry_run):
    """Set up a ZIP of Word files. False means Nexis refused to open the dialog."""
    dialog = page.locator("aside.gvs-dialog.delivery")
    rows = dialog.locator("#SelectedRange:visible")
    page.locator("button[data-action=downloadopt]:visible").first.click()
    # offsetWidth verifies that #SelectedRange is visibly rendered in the dialog.
    page.wait_for_function(
        "text => [...document.querySelectorAll('#SelectedRange')].some(e => e.offsetWidth) "
        "|| document.body.innerText.includes(text)",
        arg=REFUSED,
        timeout=120_000,
    )
    if not rows.count():
        return False

    dialog.locator("#DocumentsOnly").check()
    rows.fill(f"1-{count}")
    dialog.locator("#Docx").check()
    dialog.locator("#SeparateFiles").check()
    dialog.locator("#FileName").fill(target.stem)
    if dry_run:
        dialog.locator("button[data-action=cancel]:visible").last.click()
    return True


def deliver(page, downloads, target):
    """Submit once. False means Nexis refused the request."""
    downloads.clear()
    page.locator("aside.gvs-dialog.delivery button[data-action=download]").click()
    deadline = time.time() + STALL
    while not downloads:
        if REFUSED in page.inner_text("body"):
            return False
        if time.time() > deadline:
            raise TimeoutError(f"Nexis did not send {target.name} within {STALL // 60} minutes.")
        page.wait_for_timeout(1000)
    target.parent.mkdir(parents=True, exist_ok=True)
    try:
        downloads[0].save_as(target)
    except PlaywrightError as exc:
        raise ConnectionError(f"The download of {target.name} was cut off ({exc}).") from exc
    # Re-stamp after saving so the 30-min cooldown starts from completion.
    STAMP.touch()
    return True


# Block execution
############################################################


def run(page, downloads, blocks, log, limit, dry_run):
    """Work through the assigned blocks in order, newest dates first within each block."""
    stalled = failures = 0
    searched = False
    day = None
    while blocks:
        block = blocks[0]
        # Re-read logs each iteration so Dropbox-synced updates from teammates are seen.
        rows = read_rows(log)
        remaining = gaps(block, all_rows())
        if not remaining:
            blocks = blocks[1:]
            searched = False
            continue
        # The stop reads the log so that it survives a restart.
        last = [r for r in rows if r["zip"]][-2:]
        if not dry_run and len(last) == 2 and not any(complete(r) for r in last):
            print("The last two deliveries did not add up. "
                  "Please wait for Jacopo before running again.", flush=True)
            return
        if day != today():
            day, used = today(), 0
        # A stale Dropbox copy must never give this run extra deliveries.
        used = max(used, len(delivered_today(rows)))
        if not dry_run and limit and used >= limit:
            print(DONE, flush=True)
            return

        # Pace deliveries with Playwright's timer so the browser event loop stays responsive.
        ready = STAMP.stat().st_mtime + GAP if not dry_run and STAMP.exists() else 0
        if ready > time.time():
            print(f"Next delivery at {datetime.fromtimestamp(ready):%H:%M}.", flush=True)
            while ready > time.time():
                page.wait_for_timeout(10_000)
            continue

        floor, end = map(date.fromisoformat, remaining[0])
        span = initial_span(rows, block["source"])

        # Search, fit, verify, and deliver; reset browser state on transient UI/verification errors.
        try:
            if not searched:
                search(page, block["source"])
                searched = True
            start, count = fit(page, end, floor, span)
            confirm(page, block["source"], start, end, count)
            name = f"{block['source']}/{start}_{end}.zip"
            # Stamp before opening the dialog so even refused attempts respect GAP.
            if count and not dry_run:
                STAMP.touch()
            accepted = not count or prepare_delivery(page, count, ROOT / name, dry_run)
        except (PlaywrightError, ValueError) as exc:
            if "throttled" in page.url:
                print("Nexis is throttling searches. Please run again tomorrow.", flush=True)
                return
            if failures == len(RETRY_WAITS):
                raise
            wait = RETRY_WAITS[failures]
            failures += 1
            print(
                f"{datetime.now():%H:%M} Starting the search again in {wait} minutes after: "
                f"{' '.join(str(exc).split())[:300]}",
                flush=True,
            )
            searched = False
            page.wait_for_timeout(wait * 60_000)
            continue

        failures = 0
        if day != today():
            # Keep each request on the day it is counted against.
            searched = False
            continue
        if accepted and count and not dry_run:
            try:
                accepted = deliver(page, downloads, ROOT / name)
            except (TimeoutError, ConnectionError) as exc:
                stalled += 1
                STAMP.touch()
                searched = False
                if stalled > 1:
                    print(f"{datetime.now():%H:%M} {exc} Two requests in a row failed. "
                          "Please run again tomorrow.", flush=True)
                    return
                print(f"{datetime.now():%H:%M} {exc} Trying again after the usual wait.", flush=True)
                continue
        if not accepted:
            print(f"{datetime.now():%H:%M} Nexis refused the delivery request. {DONE}", flush=True)
            return
        if dry_run:
            print(f"Dry run: {start} to {end} holds {count} articles. Nothing was downloaded.")
            return

        # Audit every attempt, including failures, before deciding whether to advance.
        stalled = 0
        try:
            files = article_files(ROOT / name) if count else 0
        except Exception:
            files = 0
        with log.open("a", encoding="utf-8", newline="") as file:
            writer = csv.writer(file)
            if not file.tell():
                writer.writerow(FIELDS)
            writer.writerow([block["source"], start, end, count, files, name if count else "",
                             datetime.now().isoformat(timespec="seconds")])
        if count:
            used += 1
        print(f"{datetime.now():%H:%M} {start} to {end}: {files} articles.", flush=True)
        if files == count:
            continue
        row = dict(source=block["source"], start=str(start), end=str(end),
                   hits=count, files=files, zip=name)
        if titles := documented_failures(row):
            record_failures(log, row, titles)
            print(f"Nexis reported {len(titles)} failed exports. Titles logged. Continuing.", flush=True)
        else:
            print(f"Nexis counted {count} articles. Kept for Jacopo to review.", flush=True)


# Main
############################################################


def main():
    """Parse CLI flags, check daily quota, and execute the operator's assigned blocks."""
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    parser.add_argument("--status", action="store_true", help="show what each person has left")
    parser.add_argument("--dry-run", action="store_true", help="stop at the delivery dialog")
    parser.add_argument(
        "--deliveries", type=int, help="most deliveries per day (default: until Nexis refuses)"
    )
    args = parser.parse_args()
    if args.deliveries is not None and args.deliveries < 1:
        parser.error("--deliveries must be at least 1.")

    blocks = read_rows(ROOT / "blocks.csv")
    if not blocks:
        parser.error(f"Missing or empty {ROOT / 'blocks.csv'}. Check your Dropbox link.")
    if args.status:
        return status(blocks)
    name = runner_name(blocks)
    log = ROOT / f"deliveries_{name}.csv"
    history = read_rows(log)
    if not args.dry_run:
        for row in latest_ranges(history):
            if titles := documented_failures(row):
                record_failures(log, row, titles)
                print(f"{row['start']} to {row['end']} complete with {len(titles)} logged export failures.")
    assigned = [b for b in blocks if b["name"] == name]
    rows = all_rows()
    if not args.dry_run and args.deliveries and len(delivered_today(history)) >= args.deliveries:
        print(DONE)
        return print_review(assigned, rows)
    if not any(gaps(block, rows) for block in assigned):
        state = "downloaded" if review(assigned, rows) else "complete"
        print(f"All dates assigned to {name} are {state}.")
        return print_review(assigned, rows)

    try:
        with sync_playwright() as play:
            context = open_browser(play)
            keep_awake()
            downloads = []
            # Capture downloads triggered from popup tabs as well as the main page.
            context.on("page", lambda opened: opened.on("download", downloads.append))
            page = context.pages[0]
            page.on("download", downloads.append)
            watch(page)
            run(page, downloads, assigned, log, args.deliveries, args.dry_run)
            context.close()
    finally:
        if not args.dry_run:
            # Slice past `history` to summarize only deliveries added during this run.
            added = [r for r in read_rows(log)[len(history) :] if r["zip"]]
            saved = sum(int(r["files"]) for r in latest_ranges(added))
            print(f"Saved {saved:,} articles in {len(added)} deliveries.")
            print_review(assigned, all_rows())


if __name__ == "__main__":
    main()
