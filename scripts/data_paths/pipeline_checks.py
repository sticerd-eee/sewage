"""Source evidence for signed pipeline uses that are not startup reads."""

from pathlib import PurePosixPath

from migration_contract import required_target


EDM = "scripts/R/01_data_ingestion/edm_individ_data_standardisation.R"
EDM_ROOT = "raw/edm_data"
TEMP_EXPR = 'fs::path(data_path, "temp_edm_extract")'
TEMP_USES = {
    71: ("function", TEMP_EXPR),
    85: ("dir_exists", "temp_dir"),
    86: ("dir_delete", "temp_dir"),
    96: ("unzip", "temp_dir"),
    122: ("dir_ls", "extract_path"),
    181: ("assign", TEMP_EXPR),
    184: ("dir_exists", "temp_dir"),
    185: ("dir_delete", "temp_dir"),
    195: ("extract_edm_archives", "temp_dir"),
    196: ("build_file_mapping", "temp_dir"),
}

CANDIDATES = {
    ("scripts/R/03_data_enrichment/build_site_group_characteristics.R", 439):
        "processed/site_characteristics/site_group_characteristics.parquet",
    ("scripts/R/04_feature_engineering/site_nearest_long_run_match.R", 250):
        "processed/site_nearest_long_run.parquet",
    ("scripts/R/06_analysis_datasets/build_prior_characteristics.R", 562):
        "processed/cross_section/prior_intensity_cutoffs.parquet",
}
AUDIT = "scripts/R/utils/annual_return_lookup_audit_utils.R"
LOOKUP = "scripts/R/03_data_enrichment/create_annual_return_lookup.R"
AUDIT_PREFIX = "processed/annual_return_lookup_"
# Each failure-only diagnostic has a persistent counterpart in the mapped audit set.
DIAGNOSTICS = {
    "conflict_summary.parquet": 89, "conflict_records.parquet": 93,
    "conflict_edges.parquet": 97, "kept_edges.parquet": 101,
    "dropped_edges.parquet": 105, "conflicts.xlsx": 109,
}

MERGE = "scripts/R/utils/merge_outputs_utils.R"
PUBLISHER = "scripts/R/05_data_integration/merge_individ_annual_location.R"
CANONICAL = "processed/matched_events_annual_data"
MERGE_FILES = {
    "site_group_crosswalk": "site_group_crosswalk.parquet",
    "matched_events": "matched_events_annual_data.parquet",
    "events_unmatched": "events_unmatched.parquet",
    "annual_unmatched": "annual_unmatched.parquet",
    "near_miss_report": "near_miss_report.parquet",
}
MERGE_USES = {
    565: ("staging", "dir.exists", "path", ".staging"),
    611: ("recovery", "dir.exists", "previous_dir", ".prev"),
    624: ("staging", "file.rename", "staging_dir", ".staging"),
    636: ("staging", "dir.exists", "staging_dir", ".staging"),
}


def _proof(scan, file, evidence):
    lines = scan.units.get(file, ([], []))[0]
    for number, expected in evidence.items():
        if number > len(lines) or lines[number - 1].strip() != expected:
            raise ValueError(f"Pipeline source proof changed at {file}:{number}")


def _current(layout, path):
    return path if layout.old else required_target(layout, path)


def _anchor(layout, path, unit="file"):
    target = required_target(layout, path)
    path = path if layout.old else target
    inventory = layout.files if unit == "file" else layout.dirs
    if layout.units.get(path) != unit or path not in layout.manifest or path not in inventory:
        raise ValueError("Missing or unmapped pipeline anchor: " + path)
    return PurePosixPath(target)


def _merge_directory(layout):
    if layout.old:
        return CANONICAL
    parents = {PurePosixPath(_current(layout, CANONICAL + "/" + f)).parent for f in MERGE_FILES.values()}
    if len(parents) != 1:
        raise ValueError("Merge outputs must move as one directory")
    return str(parents.pop())


def _check_merge(scan, layout):
    directory = _merge_directory(layout)
    # A previous generation can be the only surviving copy after failed promotion.
    # This gate requires a clean starting state. It cannot certify restoration.
    siblings = (directory + ".prev", directory + ".staging")
    prefixes = tuple(s + "/" for s in siblings)
    for inventory in (layout.files, layout.dirs):
        for path in inventory:
            if path.casefold() in siblings or path.casefold().startswith(prefixes):
                raise ValueError("Pending merge recovery or staging: " + path)
    if directory not in layout.dirs:
        raise ValueError("Missing canonical merge directory: " + directory)
    parents = {_anchor(layout, CANONICAL + "/" + name).parent for name in MERGE_FILES.values()}
    if len(parents) != 1:
        raise ValueError("Merge outputs must move as one directory")
    parts = '", "'.join(directory.split("/"))
    _proof(scan, PUBLISHER, {
        98: f'output_dir = here::here("data", "{parts}"),',
        373: "publish_merge_outputs(result$outputs, config$output_dir)",
    })
    definitions = {i: f'{key} = "{name}"' + ("," if i < 11 else "")
                   for i, (key, old) in enumerate(MERGE_FILES.items(), 7)
                   for name in [PurePosixPath(_current(layout, CANONICAL + "/" + old)).name]}
    _proof(scan, MERGE, {
        6: "MERGE_OUTPUT_FILES <- c(", **definitions, 12: ")",
        557: "dir.create(output_dir, recursive = TRUE, showWarnings = FALSE)",
        558: "for (name in names(MERGE_OUTPUT_FILES)) {",
        559: "arrow::write_parquet(outputs[[name]], file.path(output_dir, MERGE_OUTPUT_FILES[[name]]))",
        565: "dir.exists(path) &&",
        566: "all(file.exists(file.path(path, unname(MERGE_OUTPUT_FILES))))",
        574: "if (!complete_merge_output_set(staging_dir)) {",
        610: 'previous_dir <- paste0(canonical_dir, ".prev")',
        611: "if (dir.exists(previous_dir)) {",
        616: "ok <- file.rename(canonical_dir, previous_dir)",
        624: "ok <- file.rename(staging_dir, canonical_dir)",
        633: 'staging_dir = paste0(canonical_dir, ".staging"),',
        636: "if (dir.exists(staging_dir)) {",
        639: "write_merge_outputs(outputs, staging_dir)",
        648: "validate_staged_merge_outputs(staging_dir, outputs)",
        649: "promote_staged_merge_outputs(staging_dir, canonical_dir)",
    })


def _probe(ref, scan, layout):
    if ref.operation != "file.exists" or not ref.fallback:
        return False
    anchor = CANDIDATES.get((ref.file, ref.line))
    if anchor:
        base = PurePosixPath(_current(layout, anchor))
        expected = base.with_name("." + base.name + ".candidate")
        if ref.expression != "candidate" or ref.path != str(expected):
            return False
        _anchor(layout, anchor)
        _proof(scan, ref.file, {ref.line: "if (file.exists(candidate)) unlink(candidate)"})
        return True

    if (ref.file, ref.line, ref.expression) != (AUDIT, 484, "files"):
        return False
    for name, line in DIAGNOSTICS.items():
        counterpart = name if name.startswith("conflict") else "resolution_" + name
        anchor = AUDIT_PREFIX + counterpart
        parent = PurePosixPath(_current(layout, anchor)).parent
        if ref.path != str(parent / ("annual_return_lookup_post_resolution_" + name)):
            continue
        _anchor(layout, anchor)
        _proof(scan, LOOKUP, {line: '"' + PurePosixPath(ref.path).name + '"',
                              1063: "clear_post_resolution_conflict_audit(CONFIG)"})
        _proof(scan, AUDIT, {
            483: "files <- conflict_audit_files(post_resolution_conflict_audit_paths(paths))",
            484: "existing <- files[file.exists(files)]",
            486: "removed <- suppressWarnings(file.remove(existing))",
        })
        return True
    return False


def check_pipeline(ref, decision, scan, layout) -> bool:
    """Apply one signed exception. Unmatched operations retain normal input checks."""
    if ref.role != "input":
        return False
    if decision == "probe":
        return _probe(ref, scan, layout)
    if decision == "temporary" and ref.file == EDM:
        directory = _current(layout, EDM_ROOT)
        parts = '", "'.join(directory.split("/"))
        if (ref.path != directory + "/temp_edm_extract"
                or TEMP_USES.get(ref.line) != (ref.operation, ref.expression)):
            return False
        _anchor(layout, EDM_ROOT, "folder")
        _proof(scan, EDM, {
            85: "if (fs::dir_exists(temp_dir)) {", 86: "fs::dir_delete(temp_dir)",
            88: "fs::dir_create(temp_dir)",
            96: "utils::unzip(zip_file, exdir = temp_dir)",
            106: "if (successful_extractions == 0) {",
            122: 'files <- fs::dir_ls(extract_path, recurse = TRUE, type = "file", regexp = file_pattern)',
            181: "temp_dir <- " + TEMP_EXPR,
            183: "on.exit({", 184: "if (fs::dir_exists(temp_dir)) {", 185: "fs::dir_delete(temp_dir)",
            195: "extract_edm_archives(data_path, temp_dir)",
            196: "mappings <- build_file_mapping(temp_dir)",
            214: f'data_path <- here::here("data", "{parts}")',
            215: "main(data_path)",
        })
        return True
    if ref.file == MERGE and ref.line in MERGE_USES:
        category, op, expr, suffix = MERGE_USES[ref.line]
        if (decision, ref.operation, ref.expression, ref.path) != (category, op, expr, _merge_directory(layout) + suffix):
            return False
        _check_merge(scan, layout)
        return True
    return False
