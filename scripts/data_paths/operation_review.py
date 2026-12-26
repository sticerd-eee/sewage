"""Bind reviewed source operations to their exact calls and inventory evidence."""

import hashlib
import re
from dataclasses import replace

from path_rules import is_dynamic, rows
from migration_contract import archived_output

TEST = "scripts/R/testing/"
PIPELINE = {"temporary", "probe", "staging", "recovery"}
READERS = {
    "approved": {TEST + "test_" + name + ".Rmd" for name in (
        "count_spill_data", "extract_postcode_data", "merge_house_price_data",
        "house_price_sewage_merge", "regressions", "unmatched")},
    "legacy": {TEST + name + ".Rmd" for name in (
        "event_studies", "event_studies_parallel", "event_studies_sequential",
        "test_aggregate_spill_stats", "test_cross_section", "test_site_panel")},
    "archive": {"book/house_data_exploration.qmd", "book/zoopla_data_exploration.qmd"},
    "direction": {TEST + "spill_count_variation_share_prior.qmd"},
    "chapter": {"book/hedonic_regs.qmd"},
    "retired_panels": {TEST + "test_house_panel.Rmd", "scripts/stata/load_house_panel.do",
                       "scripts/stata/00_stata_setup.do"},
    "old_scripts": {"scripts/R/09_analysis/_archive/upstream_downstream_full.R",
                    "scripts/model/parameter_estimation/trade_cost_elasticity/archive/"
                    "trade_cost_elasticity_NUTS2_old.do"},
}
PENDING = {"approved", "chapter", "retired_panels"}


def archived_chapter(root, scan, refs, table):
    source = "book/hedonic_regs.qmd"
    expected = list(rows(table, "source_sha256 html_sha256 article_sha256"))
    book = root / "book"
    page = book / "hedonic_regs.html"
    config = book / "_quarto.yml"
    index = book / "index.qmd"
    if (len(expected) != 1 or scan.digests.get(source) != expected[0]["source_sha256"]
            or any(p.is_symlink() for p in (book, page, config, index))):
        raise ValueError("Unverified archival source")
    html = page.read_bytes()
    options = config.read_text(encoding="utf-8")
    article = html[html.index(b"<main "):html.index(b"</main>") + 7]
    if (hashlib.sha256(html).hexdigest() != expected[0]["html_sha256"]
            or hashlib.sha256(article).hexdigest() != expected[0]["article_sha256"]
            or "hedonic_regs.qmd" in options
            or "  resources:\n    - hedonic_regs.html\n" not in options
            or "(hedonic_regs.html#sec-07-hedonics-regs)" not in index.read_text(encoding="utf-8")):
        raise ValueError("Static chapter or book configuration changed")
    return [replace(r, role="historical", disposition="static_chapter",
                    review="The book publishes the verified static chapter.") if r.file == source
            else r for r in refs]


def retirement_targets(layout, deletions, path):
    if not layout.old:
        raise ValueError("A reader scheduled for retirement remains on the new layout")
    if path == "processed/individual_edm_location.RDATA":
        path = "processed/individual_edm_location.RData"
    if path in {"final", "processed/dat_panel_house_nearest"}:
        expected = {p for p in deletions if p.startswith(path + "/")}
        actual = {p for p in layout.files if p.startswith(path + "/")}
        if path not in layout.dirs or actual != expected or len(expected) != (3 if path == "final" else 6):
            raise ValueError("Unverified panel folder " + path)
        return actual
    if path not in deletions or path not in layout.files:
        raise ValueError("Missing or unapproved retirement target " + path)
    return {path}


def reviewed_reader(ref, category, layout, deletions, targets):
    if ref.file not in READERS[category]:
        return False
    if category in PENDING:
        if category == "approved" and ref.path in {
            "processed/house_price.rds", "processed/spill_house_lookup.rds",
            "processed/matched_events_annual_data/unique_spill_sites.parquet"
        }:
            return layout.old and ref.path not in layout.files | layout.dirs
        targets.update(retirement_targets(layout, deletions, ref.path))
        return True
    if ref.path in layout.files or ref.path in layout.dirs or ref.path in layout.units:
        return False
    if category == "direction":
        return ref.operation == "open_dataset" and ref.path in {
            "processed/cross_section/sales/prior_to_sale/house_site",
            "processed/cross_section/rentals/prior_to_rental/rental_site"}
    return True


def classify(ref, category, scan, refs, layout, deletions, targets):
    if category in PIPELINE:
        from pipeline_checks import check_pipeline
        if check_pipeline(ref, category, scan, layout):
            return ref
    elif category in READERS:
        if reviewed_reader(ref, category, layout, deletions, targets):
            if category in PENDING:
                return ref
            return replace(ref, role="unsupported" if category == "direction" else "historical")
    elif category == "archived_output":
        if archived_output(ref.file, ref.line, ref.role, ref.path):
            return replace(ref, role="historical")
    elif category == "recorded_key":
        if (ref.file == TEST + "reconcile_merge_rebuild.R" and ref.operation == "switch"
                and ref.role == "input" and ref.line in {143, 144, 145}
                and ref.expression == '"data/' + ref.path + '"'
                and any(r.file == ref.file and r.line == ref.line and r.operation == "switch"
                        and r.role == "input" and r.path == layout.mapping.get(ref.path)
                        and r.expression.startswith("CONFIG$") for r in refs)):
            return replace(ref, role="historical")
    elif category == "annual_copy":
        if (ref.file == "scripts/R/03_data_enrichment/aggregate_rainfall_stats.R"
                and ref.operation == "if" and ref.role == "input" and ref.line == 442
                and ref.path == "processed/rainfall/spill_blocks_rainfall_yr.parquet"
                and 'if (period == "yearly")' in scan.units[ref.file][0][441]
                and any(r.file == ref.file and r.operation == "write_parquet"
                        and r.role == "output" and r.path == ref.path for r in refs)):
            return replace(ref, role="output")
    elif category == "matlab":
        op = {"input": "load", "output": "save"}.get(ref.role)
        if (ref.operation == "m" and ref.path == "temp/parameters" and op and
                re.fullmatch(op + r"\('data/temp/parameters'\);?",
                             ref.expression.split("%")[0].strip().replace("\\", "/"))):
            return replace(ref, path=ref.path + ".mat")
    elif category == "comment":
        if (ref.file == "scripts/model/model_estimation/preliminary_processing.do"
                and ref.operation == "do" and ref.line in {222, 229}
                and scan.block_comments.get(ref.file, set()).issuperset({222, 229})):
            return replace(ref, role="historical")
    elif category == "disabled":
        marker = {"book/hedonic_regs.qmd": 79, TEST + "event_studies_sequential.Rmd": 220}
        at = marker.get(ref.file)
        lines = scan.units.get(ref.file, ([], []))[0]
        if (at and at < ref.line <= len(lines) and lines[at - 1].strip() == "#| eval: false"
                and ref.path in {"processed/general_house_panel_qtr", "processed/dat_panel_site_mo"}
                and not any(line.strip().startswith("```") for line in lines[at:ref.line])):
            return replace(ref, role="historical")
    elif category == "external":
        if (ref.file.startswith("docs/reports/") and ref.expression.startswith('"/')
                and ref.expression.endswith('/upstream_downstream/data/' + ref.path + '"')
                and ref.path == "oprvrs_essh_gb/data/WatercourseLink.shp"
                and any(r.file == ref.file and r.line == 44 and r.role == "input"
                        and r.path == "raw/rivers/OSRivers_shapefile/WatercourseLink.shp"
                        for r in refs)):
            return replace(ref, role="unsupported")
    raise ValueError(f"Unverified {category} operation at {ref.file}:{ref.line}")


def apply_operations(scan, refs, layout, table, deletion_list):
    if not table:
        return refs, set(), set()
    index = {}
    fields = "file line fingerprint operation role path expression"
    for row in rows(table, fields + " source_sha256 category reason"):
        key = tuple(row[k] for k in fields.split())
        if (key in index or not row["reason"].strip() or
                scan.digests.get(row["file"]) != row["source_sha256"]):
            raise ValueError("Stale or duplicate operation " + str(key[:2]))
        index[key] = row
    deletions = set()
    if deletion_list:
        for row in rows(deletion_list, "path unit owner_ruling"):
            if row["unit"] == "file" and row["owner_ruling"] == "delete_at_approved_cutover":
                deletions.add(row["path"])
    result, verified, targets = [], set(), set()
    for ref in refs:
        key = tuple(str(getattr(ref, field)) for field in fields.split())
        row = index.pop(key, None)
        if row:
            if is_dynamic(ref) or ref.role not in {"input", "output"} or ref.disposition:
                raise ValueError("Operation has conflicting scope " + str(key[:2]))
            kind = row["category"]
            ref = classify(ref, kind, scan, refs, layout, deletions, targets)
            ref = replace(ref, review=row["reason"], disposition="reviewed:" + kind)
            if kind in PIPELINE or kind in PENDING:
                verified.add(ref)
        result.append(ref)
    if index:
        raise ValueError("Unmatched reviewed operation " + str(next(iter(index))[:2]))
    if targets:
        facts = {row["path"]: (int(row["bytes"]), row["inventory_date"])
                 for row in rows(deletion_list, "path bytes inventory_date") if row["path"] in targets}
        if any(facts.get(p) != layout.file_facts.get(p) for p in targets):
            raise ValueError("Retirement inventory changed")
    return result, verified, targets
