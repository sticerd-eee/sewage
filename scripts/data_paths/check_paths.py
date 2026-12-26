"""Check data references without reading datasets or evaluating project code."""

from __future__ import annotations

import argparse
import csv
import sys
from collections import defaultdict
from dataclasses import astuple, fields
from pathlib import Path

from path_extractor import Extraction, Ref
from operation_review import apply_operations, archived_chapter
from path_rules import (Layout, apply_reviews, binding_roles, compare_sets, coverage,
                        dependencies, is_dynamic, lifecycle_reviews, publication_origins, rows)


BUILDERS = set("""
hedonic_bins_full hedonic_continuous_full hedonic_continuous_prior
hedonic_continuous_prior_idw hedonic_continuous_prior_salience hedonic_continuous_prior_window
hedonic_radius hedonic_spatial_fes hedonic_time_series did_articles_prior did_articles_windowed_prior
did_attention_prior_salience did_trends_prior did_articles_lagged_sales did_trends_lagged_sales
did_sas_alerts_prior did_sas_alerts_local_prior
""".split())


def selections(root, refs, scan, layout, issues):
    reasons = defaultdict(set)
    for ref in refs:
        if ref.role in {"fixture", "historical", "non_data", "unsupported"}:
            continue
        if ref.computed:
            reasons[ref.file].add("computed")
        if ref.logic or ref.fallback:
            reasons[ref.file].add("logic")
        if not is_dynamic(ref) and layout.changed(ref.path):
            reasons[ref.file].add("rename")

    jobs = []
    job_dir = root / "scripts/R/09_analysis/run_tools"
    if any(p.is_symlink() for p in [job_dir, job_dir.parent, job_dir.parent.parent]):
        raise ValueError("Symlinked job directory")
    tables = sorted(job_dir.glob("jobs_*.tsv"))
    if not tables:
        raise ValueError("No job tables found")
    for table in tables:
        if table.is_symlink():
            raise ValueError("Symlinked jobs table")
        family = table.stem.removeprefix("jobs_")
        options = []
        for line in table.read_text(encoding="utf-8").splitlines():
            if not line.strip() or line.lstrip().startswith("#"):
                continue
            parts = line.split("\t")
            if len(parts) not in {5, 6}:
                raise ValueError("Malformed job in " + table.name)
            job, file = parts[:2]
            if file not in scan.digests:
                raise ValueError(f"Unscanned script in {table.name}: {file}")
            if Path(file).stem in BUILDERS:
                reasons[file].add("builder")
            for source in dependencies(file, scan.sources) - {file}:
                for reason in reasons.get(source, set()).intersection({"computed", "logic"}):
                    reasons[file].add("sourced_" + reason)
            selected = reasons[file] - {"rename"}
            options.append((family, job, file, selected))
        if not options:
            issues.append((str(table.relative_to(root)), 0, "empty_job_family", family))
            continue
        representative = next((r for r in options if r[-1]), options[0])
        representative[-1].add("family")
        reasons[representative[2]].add("family")
        jobs.extend((family, job, file, ",".join(sorted(why)))
                    for family, job, file, why in options if why)

    affected = [(f, ",".join(sorted(values))) for f, values in sorted(reasons.items()) if values]
    return affected, jobs


def write(folder, filename, columns, entries):
    with (folder / (filename + ".tsv")).open("x", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, delimiter="\t", lineterminator="\n")
        writer.writerow(columns.split())
        writer.writerows(entries)


def references(folder, name, entries):
    write(folder, name, " ".join(f.name for f in fields(Ref)), (astuple(r) for r in entries))


def retired_sources(root, digests, table):
    retired = {}
    if table:
        for row in rows(table, "file source_sha256 reason"):
            file = row["file"]
            path = root / file
            permitted = file in {
                "scripts/stata/load_house_panel.do",
                "scripts/R/05_data_integration/combine_2021-2023_and_api_edm_data.R",
            } or (file.startswith(("scripts/R/testing/", "docs/reports/"))
                  and file.endswith((".R", ".Rmd", ".qmd")))
            if (not permitted or ".." in path.parts
                    or file in retired or not row["reason"].strip()
                    or digests.get(file) != row["source_sha256"]
                    or any(p.is_symlink() for p in reversed(path.parents))
                    or path.is_symlink() or path.exists()):
                raise ValueError(f"Unverified source retirement: {file}")
            retired[file] = row["reason"]
    return retired


def run(args):
    evidence = args.evidence
    if any(p.is_symlink() for p in [evidence, *evidence.parents]) or any(
        part in {"data", "output", "Dropbox", "CloudStorage"} for part in evidence.absolute().parts
    ):
        raise ValueError("Use a fresh, local evidence directory outside data and output")
    if args.layout == "new" and not args.before:
        raise ValueError("The new layout requires --before with the old references.tsv")
    if args.root.is_symlink() or args.main_root.is_symlink():
        raise ValueError("Do not use a symlink as a source root")
    layout = Layout(args)
    evidence.mkdir(mode=0o700, parents=True, exist_ok=False)
    main = Extraction().scan(args.main_root)
    original = list(main.errors)
    references(evidence, "main_extracted", main.refs)
    covered = coverage(main, args.reference, original, args.coverage_review)
    write(evidence, "coverage", "file line data_path expected_role observed_roles status "
          "source_role reviewer reason", covered)
    retired = retired_sources(args.root, main.digests, args.retirements)
    if (args.main_expansions or args.main_scope or args.main_decisions or args.main_runtime or
            args.root.absolute() != args.main_root.absolute()):
        main_refs = apply_reviews(main, args.main_expansions, "main", original, args.main_scope,
                                  args.main_decisions, args.main_runtime, layout, retired)
        references(evidence, "main_retired", (r for r in main_refs if r.file in retired))
        references(evidence, "main_runtime", (r for r in main_refs if r.disposition.startswith("runtime:")))
        references(evidence, "main_partial_inputs", (r for r in main_refs if r.disposition == "partial_input"))
        references(evidence, "main_unverified", (r for r in main_refs if r.disposition in {
            "private_lexis", "historical_rebuild"}))
        references(evidence, "main_unresolved", (r for r in main_refs if is_dynamic(r)))
        references(evidence, "main_unsupported", (r for r in main_refs if r.role == "unsupported"))
        references(evidence, "main_scope", (r for r in main_refs
                                            if r.review and r.role in {"fixture", "non_data"}))
    if args.root.absolute() == args.main_root.absolute():
        current = main
    else:
        del main
        current = Extraction().scan(args.root)
        if args.layout == "old":
            binding_roles(current, args.coverage_review)
        elif args.bindings:
            binding_roles(current, args.bindings)
    issues = list(current.errors)
    for file, sources in current.sources.items():
        for source in retired.keys() & set(sources):
            issues.append((file, 0, "retired_dependency", source))
    refs = apply_reviews(current, args.expansions, args.layout, issues, args.scope, args.decisions,
                         args.runtime, layout)
    if args.static_chapter:
        refs = archived_chapter(args.root, current, refs, args.static_chapter)
        references(evidence, "static_chapter", (r for r in refs if r.disposition == "static_chapter"))
    refs, verified, targets = apply_operations(current, refs, layout, args.operations, args.deletions)
    references(evidence, "reviewed_operations", (r for r in refs if r.disposition.startswith("reviewed:")))
    write(evidence, "pending_retirement", "path", ((p,) for p in sorted(targets)))
    references(evidence, "runtime", (r for r in refs if r.disposition.startswith("runtime:")))
    references(evidence, "partial_inputs", (r for r in refs if r.disposition == "partial_input"))
    references(evidence, "unverified", (r for r in refs if r.disposition in {
        "private_lexis", "historical_rebuild"}))
    references(evidence, "generated_reads", (r for r in refs if r.disposition == "generated_read"))
    lifecycle = lifecycle_reviews(current, refs, args.lifecycle, issues)
    write(evidence, "lifecycle", "file line operation path kind anchor proof_file proof_line reason",
          ((ref.file, ref.line, ref.operation, ref.path, *details)
           for ref, details in lifecycle.items()))
    late = publication_origins(current, refs, layout.manifest, args.publications, issues)
    references(evidence, "publication_checks", (r for r in refs if r in late))
    layout.validate(refs, current.sources, issues, lifecycle, late, verified)
    if args.before:
        compare_sets(args.before, refs, layout, issues)

    affected, jobs = selections(args.root, refs, current, layout, issues)
    references(evidence, "references", refs)
    references(evidence, "unsupported", (r for r in refs if r.role == "unsupported"))
    references(evidence, "scope", (r for r in refs if r.review and r.role in {"fixture", "non_data"}))
    references(evidence, "database", (r for r in refs if r.path in {
        "duckdb.duckdb", "scratch/duckdb.duckdb"}))
    references(evidence, "unresolved", (r for r in refs if is_dynamic(r)))
    references(evidence, "fallbacks", (r for r in refs if r.fallback))
    references(evidence, "logic", (r for r in refs if r.logic))
    write(evidence, "affected", "file reasons", affected)
    ready = not original and not issues
    write(evidence, "rerun" if ready else "provisional_rerun", "family job file reasons", jobs)
    write(evidence, "sources", "file source",
          ((f, s) for f, sources in sorted(current.sources.items()) for s in sorted(sources)))
    combined = [(*item, rev) for rev, group in (("main", original), (args.layout, issues))
                for item in group]
    write(evidence, "issues", "file line code detail revision", combined)
    result = "PASS" if ready else "STOP"
    print(f"{result} | {len(covered)} map rows | {len(refs)} references | {len(combined)} issues")
    return int(not ready)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--layout", choices=("old", "new"), required=True)
    parser.add_argument("--live", action="store_true", help="Require the database in the inventory")
    for flag in ("main-root", "mapping", "manifest", "reference", "evidence",
                 "inventory-files", "inventory-dirs"):
        parser.add_argument("--" + flag, type=Path, required=True)
    parser.add_argument("--before", type=Path)
    parser.add_argument("--coverage-review", type=Path)
    parser.add_argument("--bindings", type=Path)
    parser.add_argument("--retirements", type=Path)
    parser.add_argument("--static-chapter", type=Path)
    parser.add_argument("--operations", type=Path)
    parser.add_argument("--deletions", type=Path)
    parser.add_argument("--lifecycle", type=Path)
    parser.add_argument("--publications", type=Path)
    parser.add_argument("--runtime", type=Path)
    parser.add_argument("--main-runtime", type=Path)
    parser.add_argument("--decisions", type=Path, action="append", default=[])
    parser.add_argument("--main-decisions", type=Path, action="append", default=[])
    parser.add_argument("--scope", type=Path, action="append", default=[])
    parser.add_argument("--main-scope", type=Path, action="append", default=[])
    parser.add_argument("--expansions", type=Path, action="append", default=[])
    parser.add_argument("--main-expansions", type=Path, action="append", default=[])
    try:
        return run(parser.parse_args(argv))
    except (OSError, ValueError, csv.Error) as e:
        print("STOP | " + str(e), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
