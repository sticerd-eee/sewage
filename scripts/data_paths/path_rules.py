"""Validate independent source evidence against the reference map and layout contract."""

from __future__ import annotations

import csv
import re
from collections import Counter, defaultdict
from dataclasses import replace
from pathlib import PurePosixPath

from path_extractor import DYNAMIC, READ, UNKNOWN, reference
from path_syntax import Node
from migration_contract import destinations

EARLY = re.compile(r"scripts/R/0[1-5](?:_|/)")
FOLDER_READS = {"list.files", "list.dirs", "dir", "dir_ls", "glob", "rglob", "Sys.glob",
                "listdir", "iterdir", "scandir", "open_dataset", "dataset", "read_parquet",
                "scan_parquet", "parquet_scan"}


def rows(path, required, sep="\t"):
    with path.open(encoding="utf-8-sig", newline="") as handle:
        reader = csv.DictReader(handle, delimiter=sep, strict=True)
        missing = set(required.split()) - set(reader.fieldnames or [])
        if missing:
            raise ValueError(f"{path.name} missing fields {sorted(missing)}")
        for row in reader:
            if None in row or None in row.values():
                raise ValueError(f"Malformed row {reader.line_num} in {path.name}")
            yield row


def relative(path):
    path = path.removeprefix("./").removeprefix("data/").rstrip("/")
    if not path or path.startswith("/") or "\\" in path or ".." in path.split("/") or (
        path != "." and any(p in ("", ".") for p in path.split("/"))
    ):
        raise ValueError(f"Invalid relative data path {path!r}")
    return path


def contains(parent, path):
    return parent == "." or parent == path or path.startswith(parent + "/")


def parents(path):
    return [str(p) for p in PurePosixPath(path).parents]


def is_dynamic(ref):
    if ref.disposition in {"private_lexis", "historical_rebuild"}:
        return False
    if ref.review and ref.role in {"fixture", "non_data", "unsupported"}:
        return False
    if ref.review and ref.operation == "text" and ref.role == "documentation":
        return False
    return bool(DYNAMIC.search(ref.path)) and ref.role != "historical"


def binding_roles(scan, table):
    if not table:
        return
    roles = {}
    for row in rows(table, "file line data_path source_role source_sha256 reason reviewer"):
        if scan.digests.get(row["file"]) != row["source_sha256"]:
            continue
        if row["source_role"] not in {"input", "output", "fixture", "documentation"}:
            continue
        path = row["data_path"].split("//n")[0].removeprefix("data/").rstrip("/")
        key = row["file"], int(row["line"]), path
        if key in roles and roles[key]["source_role"] != row["source_role"]:
            raise ValueError(f"Conflicting binding roles for {key}")
        roles[key] = row
    for i, ref in enumerate(scan.refs):
        review = roles.get((ref.file, ref.line, ref.path))
        if not review:
            continue
        role = review["source_role"]
        if role == "documentation":
            if ref.operation != "text":
                continue
        elif ref.operation not in {"assign", "list"} or is_dynamic(ref):
            continue
        if role == "fixture" and not ref.file.startswith(("scripts/R/testing/", "tests/")):
            raise ValueError(f"Invalid fixture review at {ref.file}:{ref.line}")
        if ref.role in {"input", "output"} and role != ref.role:
            scan.refs[i] = replace(ref, role=role, review=review["reviewer"] + " " + review["reason"])


def coverage(scan, table, issues, review_table=None):
    """Match exact source locations. A dynamic prefix is never an existence check."""
    reviews = {}
    if review_table:
        fields = "file line data_path expected_role source_role reviewer reason source_sha256"
        for item in rows(review_table, fields):
            key = item["file"], int(item["line"]), item["data_path"], item["expected_role"]
            if key in reviews or not item["reviewer"].strip() or not item["reason"].strip():
                raise ValueError(f"Invalid coverage review for {key}")
            if item["source_role"] not in {"input", "output", "fixture", "historical",
                                           "unknown", "both", "documentation"}:
                raise ValueError(f"Invalid source role for {key}")
            if scan.digests.get(key[0]) != item["source_sha256"]:
                issues.append((*key[:2], "stale_coverage_review", key[2]))
                continue
            reviews[key] = item
    binding_roles(scan, review_table)
    by_line = defaultdict(list)
    for ref in scan.refs:
        by_line[ref.file, ref.line].append(ref)
    result = []
    for row in rows(table, "file line data_path role branch_or_worktree dynamic_suffix", ","):
        if row["branch_or_worktree"] != "main" or row["role"] not in {"read", "write"}:
            continue
        file, line = row["file"], int(row["line"])
        role = "input" if row["role"] == "read" else "output"
        # The lexical map includes the Graphviz label after a literal line break.
        path = row["data_path"].split("//n")[0].removeprefix("data/").rstrip("/")
        if row["data_path"] == "data":
            path = "."
        style = row.get("style", "")
        if style == "var_dir_join" and file.endswith(".py"):
            path = path.replace("/ / /", "/")
        matches = []
        for ref in by_line[file, line]:
            # The lexical map stops at the first nonliteral wrapper argument.
            prefix = []
            for part in ref.path.split("/"):
                if DYNAMIC.search(part):
                    break
                prefix.append(part)
            wrapper = style == "local_wrapper" and (
                (is_dynamic(ref) and "/".join(prefix) == path) or
                (not is_dynamic(ref) and contains(path, ref.path) and
                 re.match(r"""\w+\(\s*['"]""" + re.escape(path.split("/")[-1]) +
                          r"""['"]\s*,""", ref.expression)))
            if path == ref.path or (
                row["dynamic_suffix"] == "1" and contains(path, ref.path)
            ) or wrapper or (ref.operation == "path_div" and contains(path, ref.path)):
                matches.append(ref)
        observed = sorted({r.role for r in matches if r.operation != "text" or
                           r.role == "documentation"})
        review = reviews.pop((file, line, row["data_path"], row["role"]), {})
        adjudicated = review.get("source_role", "")
        if adjudicated == "both" and any(r.operation == "assign" and r.path == path for r in matches):
            for use in ("input", "output"):
                where = int(review[use + "_line"])
                if not any(r.role == use and r.operation not in {"assign", "list", "comment", "text"}
                           and contains(path, r.path) and r.path != path
                           and (not is_dynamic(r) or (path != "." and r.path.startswith(path + "/")))
                           for r in by_line[file, where]):
                    issues.append((file, where, "unverified_directory_use", use + " " + path))
            status = "reviewed_directory"
        elif not matches:
            status = "missing"
        elif adjudicated == "documentation" and observed == ["documentation"]:
            status = "reviewed_label"
        elif role in observed and any(r.review and r.role == role for r in matches):
            status = "reviewed_binding"
        elif role in observed:
            status = "matched"
        elif adjudicated in observed:
            status = "reviewed_conflict"
        else:
            status = "role_conflict"
        result.append((file, line, row["data_path"], row["role"], ",".join(observed), status,
                       adjudicated, review.get("reviewer", ""), review.get("reason", "")))
        if status in {"missing", "role_conflict"}:
            issues.append((file, line, "coverage_" + status, f"{role} {path} {observed}"))
    if not result:
        issues.append(("", 0, "empty_reference_map", str(table)))
    for file, line, path, _ in reviews:
        issues.append((file, line, "unused_coverage_review", path))
    return result


def fits(pattern, path):
    parts, start = [], 0
    for match in DYNAMIC.finditer(pattern):
        parts.append(re.escape(pattern[start:match.start()]))
        # A release suffix can be empty, but a whole path component cannot.
        component = (not match.start() or pattern[match.start() - 1] == "/") and (
            match.end() == len(pattern) or pattern[match.end()] == "/")
        parts.append(".+" if component else ".*")
        start = match.end()
    parts.append(re.escape(pattern[start:]))
    return bool(re.fullmatch("".join(parts), path))


def classify_scope(scan, refs, tables, issues):
    classified = {}
    occurrences = Counter((*ref.key, ref.expression) for ref in refs if is_dynamic(ref))
    for table in tables:
        fields = "file line fingerprint expression role reason reviewer source_sha256"
        for row in rows(table, fields):
            file, line = row["file"], int(row["line"])
            key = file, line, row["fingerprint"], row["expression"]
            if (not row["reviewer"].strip() or not row["reason"].strip() or
                    row["role"] not in {"fixture", "non_data", "unsupported"} or
                    not key[-1] or key in classified):
                raise ValueError(f"Invalid scope review at {file}:{line}")
            if scan.digests.get(file) != row["source_sha256"]:
                issues.append((file, line, "stale_scope_review", row["expression"]))
                continue
            classified[key] = row

    result = []
    for ref in refs:
        row = classified.get((*ref.key, ref.expression))
        if row and is_dynamic(ref):
            operations = row.get("operations", "").split(",")
            if (occurrences[(*ref.key, ref.expression)] > 1 or row.get("operations")) and (
                ref.operation not in operations
            ):
                issues.append((ref.file, ref.line, "ambiguous_scope", ref.expression))
            elif row["role"] == "unsupported":
                covered = any(r.key == ref.key and r.expression == ref.expression and
                              r.operation != "override" and r.role == ref.role and
                              not is_dynamic(r) for r in refs)
                if (ref.operation != "override" or not covered or ref.fallback or
                        not row.get("configuration", "").strip()):
                    issues.append((ref.file, ref.line, "unverified_configuration", ref.expression))
                else:
                    ref = replace(ref, role="unsupported", review=row["reviewer"] + " " +
                                  row["configuration"] + " " + row["reason"])
            elif (not ref.path.startswith(UNKNOWN) or ref.review or
                    re.search(r"(?:^|/)(?:data|raw|processed|scratch|final)(?:/|$)", ref.path)):
                issues.append((ref.file, ref.line, "scope_conflict", ref.path))
            else:
                ref = replace(ref, role=row["role"], review=row["reviewer"] + " " + row["reason"])
        result.append(ref)
    return result


def historical_destination(ref):
    return (ref.file.endswith(("/clean_lr_house_price_data.R", "/clean_zoopla_data.R"))
            and ref.path.endswith("_candidate.parquet"))


def historical_candidate(ref):
    sources = {"scripts/R/testing/reconcile_cleaning_rebuild.R",
               "scripts/R/testing/verify_sales_profile_extension.R",
               "scripts/R/utils/repeat_transactions_utils.R"}
    return (ref.file in sources and ref.role == "input" and
            ref.path.endswith("_candidate.parquet") and not DYNAMIC.search(ref.path))


def private_operation(ref, refs):
    if "lexis_nexis" not in ref.file or "download_lexis_nexis" in ref.file:
        return False
    if not ref.path.startswith(("processed/lexis_nexis/", "raw/lexis_nexis/", UNKNOWN)):
        return False
    if "/09_analysis/" not in ref.file:
        return True
    if ref.file.endswith("/benchmark_lexis_nexis_coverage.py"):
        return ref.path.startswith(UNKNOWN)
    if not ref.file.endswith(("/lexis_nexis_article_funnel.R", "/lexis_nexis_district_maps.R")):
        return False
    alternate = ref.operation == "override" and ref.path == UNKNOWN
    if not alternate and "/study_a/" not in ref.path:
        return False
    return ref.role == "output" or any(
        r.key == ref.key and r.role == "input" and not is_dynamic(r)
        and r.operation != "override" and "/study_a/" not in r.path for r in refs)


def early_publication(lines, line):
    if not 1 <= line <= len(lines) or not re.match(r"\s*output_path\s*=", lines[line - 1]):
        return False
    calls = [s.strip() for s in lines if re.search(r"\b(?:publish_validated_|dataset_publication_)\w+\s*\(", s)]
    if calls == ["publish_validated_file(candidate, CONFIG$output_path, validate_file)"]:
        return True
    if calls == ["publish_validated_file(candidate, output_path, validate_lookup)"]:
        return [s.strip() for s in lines if re.search(r"\bwrite_lookup\s*\(", s)] == [
            "write_lookup(lookup, CONFIG$output_path)"]
    return False


def reviewed_operations(scan, refs, tables, issues):
    decisions = {}
    for table in tables:
        fields = ("file line fingerprint expression operation role path source_sha256 "
                  "decision paths reason")
        for row in rows(table, fields):
            file, line = row["file"], int(row["line"])
            key = (file, line, row["fingerprint"], row["expression"], row["operation"],
                   row["role"], row["path"])
            if not row["reason"].strip() or key in decisions or not row["source_sha256"]:
                raise ValueError(f"Invalid operation review at {file}:{line}")
            if scan.digests.get(file) != row["source_sha256"]:
                issues.append((file, line, "stale_decision", row["expression"]))
                continue
            decisions[key] = row

    for ref in refs:
        key = (*ref.key, ref.expression, ref.operation, ref.role, ref.path)
        row = decisions.pop(key, None)
        if not row or row["decision"] == "open":
            yield ref
            continue
        decision = row["decision"]
        paths = [relative(p) for p in row["paths"].split("|") if p]
        reason = row["reason"]
        if decision == "junction_layer":
            lines = scan.units.get(ref.file, ([], []))[0]
            location = ref.path.rpartition(".gdb/")[0] + ".gdb"
            if (ref.operation not in {"assign", "ListFields", "SearchCursor"}
                    or not ref.path.endswith(".gdb/england_FD/" + UNKNOWN) or paths != [location]
                    or not any(r.file == ref.file and r.path == location and
                               r.review == "ArcGIS layer " + location + "/england_FD/england_ND"
                               for r in refs)
                    or "source = arcpy.Describe(network).systemJunctionSource" not in lines
                    or "junctions = os.path.join(os.path.dirname(network), source.name)" not in lines):
                issues.append((ref.file, ref.line, "invalid_layer_source", ref.path))
            else:
                yield replace(ref, path=location, review=reason)
                continue
        elif decision == "generated_read":
            lines = scan.units.get(ref.file, ([], []))[0]
            start = ref.line - 4
            if (ref.operation != "read_csv" or ref.expression != "out_tab" or not paths
                    or start < 0 or len(lines) < ref.line
                    or not lines[start].strip().startswith("out_tab = os.path.join(")
                    or lines[start + 1].strip() != "arcpy.conversion.ExportTable(out_od_mat, out_tab)"
                    or lines[start + 2].strip() or lines[start + 3].strip() != "df = pd.read_csv(out_tab)"
                    or any(DYNAMIC.search(p) or not fits(ref.path, p) for p in paths)):
                issues.append((ref.file, ref.line, "invalid_generated_read", ref.path))
            else:
                for path in paths:
                    yield replace(ref, disposition=decision, path=path, review=reason)
                continue
        elif decision == "partial_input":
            if (not is_dynamic(ref) or not paths or len(set(paths)) != len(paths) or
                    any(DYNAMIC.search(p) or not fits(ref.path, p) for p in paths)):
                issues.append((ref.file, ref.line, "invalid_partial_input", ref.path))
            else:
                for path in paths:
                    yield replace(ref, path=path, role="input", computed=True,
                                  disposition=decision, review=reason)
            yield ref
            continue
        elif decision in {"input", "output"}:
            if not paths or any(DYNAMIC.search(p) or not fits(ref.path, p) for p in paths):
                issues.append((ref.file, ref.line, "invalid_operation_path", ref.path))
            elif decision == "output" and ref.role == "input" and (
                    ref.fallback or ref.operation not in {"assign", "list"} and not (
                        ref.operation in {"assert_candidate_output_path", "open_lr_candidate_writers",
                                          "normalizePath"} and historical_destination(ref))):
                issues.append((ref.file, ref.line, "input_reclassified", ref.path))
            else:
                for path in paths:
                    yield replace(ref, role=decision, path=path, review=reason)
                continue
        elif decision in {"non_data", "fixture"}:
            if is_dynamic(ref) and ref.path.startswith(UNKNOWN) and not re.search(
                    r"(?:^|/)(?:data|raw|processed|scratch|final)(?:/|$)", ref.path):
                yield replace(ref, role=decision, review=reason)
                continue
            issues.append((ref.file, ref.line, "scope_conflict", ref.path))
        elif decision in {"private_lexis", "historical_rebuild"}:
            permitted = (private_operation(ref, refs) if decision == "private_lexis"
                         else historical_candidate(ref))
            if not permitted or paths and paths != [ref.path]:
                issues.append((ref.file, ref.line, "invalid_deferral", ref.path))
            else:
                yield replace(ref, disposition=decision, review=reason)
                continue
        else:
            raise ValueError("Unknown operation decision " + decision)
        yield ref
    for file, line, _, expr, *_ in decisions:
        issues.append((file, line, "unmatched_decision", expr))


def apply_reviews(scan, tables, revision, issues, scope_tables=(), decision_tables=(),
                  runtime_table=None, layout=None, retired=None):
    reviews = defaultdict(list)
    for table in tables:
        for row in rows(table, "file line fingerprint role path reviewer reason source_sha256"):
            version = row.get("revision") or "both"
            if version not in {"both", "main", "current", "old", "new", "worktree"}:
                raise ValueError("Unknown expansion revision " + version)
            if version not in {"both", revision, "current" if revision != "main" else "main",
                               "worktree" if revision != "main" else "main"}:
                continue
            line, file = int(row["line"]), row["file"]
            if not row["source_sha256"] or scan.digests.get(file) != row["source_sha256"]:
                issues.append((file, line, "stale_source", "Reviewed source digest differs"))
                continue
            if row["role"] not in {"input", "output", "fixture", "historical"} or (
                not row["reviewer"].strip() or not row["reason"].strip()
            ):
                raise ValueError(f"Missing review at {file}:{line}")
            path = relative(row["path"])
            if DYNAMIC.search(path) or path == ".":
                raise ValueError(f"Non-finite review at {file}:{line}")
            key = file, line, row["fingerprint"]
            expr = row.get("expression", "")
            operations = row.get("operations", "").split(",")
            if len(set(operations)) != len(operations) or (len(operations) > 1 and "" in operations):
                raise ValueError(f"Invalid operation list at {file}:{line}")
            for op in operations:
                reviews[key, expr, op].append((path, row["role"], row["reviewer"], row["reason"]))

    by_key = defaultdict(list)
    for ref in scan.refs:
        by_key[ref.key].append(ref)
    additions, replaced = [], set()
    for (key, expr, op), values in reviews.items():
        file, line, fingerprint = key
        candidates = [r for r in by_key[key] if (not expr or expr == r.expression)
                      and (not op or op == r.operation)]
        dynamic = [r for r in candidates if is_dynamic(r)]
        if (len(dynamic) > 1 or (not expr and len(candidates) > 1) or
                (not op and dynamic and len({r.operation for r in candidates}) > 1)):
            issues.append((file, line, "ambiguous_review", expr))
            continue
        if dynamic:
            original = dynamic[0]
            if original in replaced:
                issues.append((file, line, "duplicate_review", expr))
                continue
            bindings = {"assign", "list", "c", "block", "group", "function"}
            inferred = original.operation in bindings
            if original.operation == "override":
                siblings = {r.operation for r in by_key[key]
                            if r.expression == expr and r.operation != "override"}
                inferred = bool(siblings) and siblings <= bindings
            if op in {"walk", "init_run_dir", "run_adjudication_batches",
                      "run_fresh_adjudication", "replay_adjudication"} and expr:
                inferred = not original.fallback
            if any(not fits(original.path, path) or (original.role != role and not (
                       inferred and role in {"input", "output"} and original.role in {"input", "output"}))
                   for path, role, _, _ in values):
                issues.append((file, line, "review_mismatch", original.path + " " + expr))
                continue
            replaced.add(original)
            for path, role, who, why in values:
                additions.append(replace(original, path=path, role=role, computed=True,
                                         review=who + " " + why))
        elif candidates and all(any(r.path == path and r.role == role for r in candidates)
                                for path, role, _, _ in values):
            continue
        elif op:
            issues.append((file, line, "unmatched_operation", op + " " + expr))
        else:
            # A reviewer can add a missing call-site dependency, never replace a
            # concrete finding. An exact, executable source anchor is required.
            lines, nodes = scan.units.get(file, ([], []))
            if not expr and 1 <= line <= len(lines):
                expr = lines[line - 1].strip()
            if not expr or not 1 <= line <= len(lines) or expr not in lines[line - 1] or (
                not any(n.line <= line <= n.end and n.op != "COMMENT" for n in nodes)
            ):
                issues.append((file, line, "unmatched_review", expr))
                continue
            anchor = reference(file, lines, Node("", line, line), "input", ".", "review", True, True)
            if anchor.fingerprint != fingerprint:
                issues.append((file, line, "stale_review", expr))
                continue
            for path, role, who, why in values:
                additions.append(replace(anchor, path=path, role=role, expression=expr,
                                         review=who + " " + why))
    result = classify_scope(scan, [r for r in scan.refs if r not in replaced] + additions,
                            scope_tables, issues)
    result = list(reviewed_operations(scan, result, decision_tables, issues))
    if runtime_table:
        from runtime_paths import runtime_reviews
        result = runtime_reviews(scan, result, runtime_table, layout, issues, revision == "main")
    if revision == "main" and retired:
        result = [replace(ref, role="historical", disposition="retired_source",
                          review=retired[ref.file]) if ref.file in retired and is_dynamic(ref)
                  else ref for ref in result]
    for ref in result:
        if is_dynamic(ref):
            issues.append((ref.file, ref.line, "unresolved", ref.expression))
    return result


def dependencies(file, links):
    seen = set()
    todo = [file]
    while todo:
        key = todo.pop()
        if key not in seen:
            seen.add(key)
            todo.extend(links.get(key, ()))
    return seen


def lifecycle_reviews(scan, refs, table, issues):
    """Attach a reviewed use to one concrete operation and its producer evidence."""
    if not table:
        return {}
    matched = {}
    index = defaultdict(list)
    for ref in refs:
        index[(*ref.key, ref.expression, ref.operation, ref.path, ref.role)].append(ref)
    fields = ("file line fingerprint expression operations path role source_sha256 kind anchor "
              "proof_file proof_line proof_sha256 proof_reason reviewer")
    for row in rows(table, fields):
        kind = row["kind"]
        if kind in {"open", "required"}:
            continue
        file, line = row["file"], int(row["line"])
        path = relative(row["path"])
        proof, at = row["proof_file"], int(row["proof_line"])
        lines = scan.units.get(proof, ([], []))[0]
        if (not row["proof_reason"].strip() or not row["reviewer"].strip() or
                scan.digests.get(file) != row["source_sha256"] or
                scan.digests.get(proof) != row["proof_sha256"] or not 1 <= at <= len(lines)):
            issues.append((file, line, "stale_lifecycle", path))
            continue
        evidence = lines[at - 1].strip()
        if not evidence or evidence.startswith("#"):
            issues.append((file, line, "missing_lifecycle_evidence", path))
            continue
        anchor = relative(row["anchor"]) if kind != "absence" else ""
        for op in row["operations"].split(","):
            hits = index[file, line, row["fingerprint"], row["expression"], op, path, row["role"]]
            if len(hits) != 1 or hits[0] in matched or row["role"] != "input":
                issues.append((file, line, "unmatched_lifecycle", path))
                continue
            ref = hits[0]
            if kind == "absence":
                valid = (ref.fallback and op == "file.exists" and proof == file and line == at
                         and re.match(r"!\s*(?:any\s*\(\s*)?file\.exists\s*\(", evidence))
            elif kind == "backup":
                valid = (path == anchor + ".prev" and
                         re.search(r"rename\w*\(\s*previous_path\s*,\s*output_path", evidence))
            elif kind == "candidate":
                base = PurePosixPath(anchor)
                siblings = {str(base.with_name("." + base.name + ".candidate")),
                            str(base.parent.with_name(base.parent.name + ".staging") / base.name)
                            if base.parent.name else ""}
                valid = path in siblings and re.search(r"\b(?:write\w*|save\w*)\s*\(", evidence)
                if anchor.endswith(".parquet") and path == anchor[:-8] + "_candidate.parquet":
                    valid = (proof == file and at < line and at > 1 and
                             "write_parquet(table, tmp)" in lines[at - 2] and
                             "file.rename(tmp, path)" in evidence)
            else:
                raise ValueError(f"Unknown lifecycle {kind}")
            if not valid:
                issues.append((file, line, "invalid_lifecycle_proof", path))
                continue
            matched[ref] = (kind, anchor, proof, at, row["proof_reason"])
    return matched


def publication_origins(scan, refs, manifest, table, issues):
    if not table:
        return set()
    bindings = {(r.file, r.line, r.path) for r in refs if r.role == "output"}
    reviewed = defaultdict(dict)
    fields = "helper helper_sha256 caller caller_sha256 line path reason"
    for row in rows(table, fields):
        helper, caller, line = row["helper"], row["caller"], int(row["line"])
        path = relative(row["path"])
        lines = scan.units.get(caller, ([], []))[0]
        if (helper != "scripts/R/utils/dataset_publication_utils.R"
                or EARLY.match(caller) and not early_publication(lines, line)
                or not row["reason"].strip() or not row["helper_sha256"] or not row["caller_sha256"]
                or scan.digests.get(helper) != row["helper_sha256"]
                or scan.digests.get(caller) != row["caller_sha256"]
                or helper not in scan.sources.get(caller, ())
                or (caller, line, path) not in bindings
                or manifest.get(path, {}).get("producing_script") != caller
                or path in reviewed[helper]):
            issues.append((caller, line, "invalid_publication_origin", path))
            continue
        reviewed[helper][path] = caller

    late = set()
    for helper, targets in reviewed.items():
        early = {f for f in scan.sources if EARLY.match(f) and helper in dependencies(f, scan.sources)}
        if not early or early - set(targets.values()) or EARLY.match(helper):
            issues.append((helper, 0, "unreviewed_publication_caller", ", ".join(sorted(early))))
            continue
        for ref in refs:
            stage = (ref.disposition.startswith("runtime:") and ref.expression == "stage_path"
                     and ref.operation in {"dir.exists", "dataset_publication_assert_sibling_stage",
                                           "dataset_publication_validate"})
            if (ref.file != helper or not ref.review or not stage and (
                    ref.expression not in {"output_path", "path"}
                    or ref.operation not in {"dir.exists", "file.exists", "dataset_publication_remove",
                                             "dataset_publication_check_state",
                                             "dataset_publication_assert_sibling_stage"})
                    or not re.match(r"scripts/R/06(?:_|/)", targets.get(ref.path, ""))):
                continue
            if not any(r.file in early and r.role in {"input", "output"}
                       and (contains(ref.path, r.path) or READ.match(r.operation)
                            and contains(r.path, ref.path)) for r in refs):
                late.add(ref)
    return late


class Layout:
    def __init__(self, args):
        self.old = args.layout == "old"
        self.live = args.live
        self.mapping, self.units = {}, {}
        destinations = set()
        for row in rows(args.mapping, "old_path new_path unit"):
            old, new = relative(row["old_path"]), relative(row["new_path"])
            if old in self.mapping or new.casefold() in destinations:
                raise ValueError("Ambiguous mapping for " + old)
            if row["unit"] not in {"file", "folder"}:
                raise ValueError("Unknown mapping unit " + old)
            destinations.add(new.casefold())
            self.mapping[old] = new
            self.units[old if self.old else new] = row["unit"]

        self.manifest = {}
        for row in rows(args.manifest, "dataset producing_script"):
            dataset = relative(row["dataset"])
            old = relative(row.get("old_path") or dataset)
            if old in self.mapping and self.mapping[old] != dataset:
                raise ValueError("Manifest and mapping disagree for " + old)
            path = old if self.old else dataset
            if path in self.manifest or not row["producing_script"].strip():
                raise ValueError("Ambiguous dataset or missing producer field " + path)
            self.manifest[path] = row

        self.files, self.dirs = set(), {"."}
        self.file_facts = {}
        for line in args.inventory_files.read_text(encoding="utf-8").splitlines():
            size, date, path = line.split("\t", 2)
            path = relative(path)
            if int(size) < 0 or path in self.files:
                raise ValueError("Bad file inventory entry " + path)
            self.files.add(path)
            self.file_facts[path] = (int(size), date)
        for line in args.inventory_dirs.read_text(encoding="utf-8").splitlines():
            self.dirs.add(relative(line))
        if not self.files or not self.manifest or not self.mapping:
            raise ValueError("Empty inventory, mapping, or manifest")
        if self.files & self.dirs:
            raise ValueError("File and directory inventory conflict")

        self.roots = set()
        for dataset in self.manifest:
            self.roots.update(parents(dataset))
        self.allowed = {str(PurePosixPath(p).parent) for p, kind in self.units.items()
                        if kind == "file"} - {"."}
        self.folders = {p for p, kind in self.units.items() if kind == "folder"}
        for path, row in self.manifest.items():
            if path not in self.units and row.get("format", "").lower().startswith("folder"):
                self.folders.add(path)

    def translated(self, path):
        if path in self.mapping:
            return self.mapping[path]
        if path.startswith("processed/annual_return_lookup_post_resolution_"):
            audit = self.mapping.get("processed/annual_return_lookup_edges.parquet")
            if audit:
                return str(PurePosixPath(audit).with_name(PurePosixPath(path).name))
        if path in {"processed/matched_events_annual_data.staging", "processed/matched_events_annual_data.prev"}:
            folder, suffix = path.rsplit(".", 1)
            return self.translated(folder) + "." + suffix
        if path == "processed/cross_section":
            anchor = self.mapping.get(path + "/prior_intensity_cutoffs.parquet")
            if anchor:
                return str(PurePosixPath(anchor).parent)
        if path.endswith("_candidate.parquet"):
            anchor = path.removesuffix("_candidate.parquet") + ".parquet"
            if self.mapping.get(anchor, "").endswith(".parquet"):
                return self.mapping[anchor][:-8] + "_candidate.parquet"
        if path.endswith(".prev") and path[:-5] in self.mapping:
            return self.mapping[path[:-5]] + ".prev"
        base = PurePosixPath(path)
        if base.name.startswith(".") and base.name.endswith(".candidate") and len(base.name) > 11:
            anchor = str(base.with_name(base.name[1:-10]))
            if anchor in self.mapping:
                target = PurePosixPath(self.mapping[anchor])
                return str(target.with_name("." + target.name + ".candidate"))
        if base.parent.name.endswith(".staging") and len(base.parent.name) > 8:
            anchor = str(base.parent.with_name(base.parent.name[:-8]) / base.name)
            if anchor in self.mapping:
                target = PurePosixPath(self.mapping[anchor])
                if target.parent.name:
                    return str(target.parent.with_name(target.parent.name + ".staging") / target.name)
        for parent in [path] + parents(path):
            if parent in self.mapping:
                return self.mapping[parent] + path[len(parent):]
        if path == "." or any(contains(path, new) for new in self.mapping.values()):
            return path
        targets = {str(PurePosixPath(new).parent) for old, new in self.mapping.items()
                   if contains(path, old)}
        if len(targets) == 1:
            return targets.pop()
        return path

    def changed(self, path):
        if self.old:
            return path != self.translated(path) or any(
                old != new and contains(path, old) for old, new in self.mapping.items()
            )
        return any(old != new and (contains(new, path) or contains(path, new))
                   for old, new in self.mapping.items())

    def validate(self, refs, links, issues, lifecycle=None, late=(), verified=()):
        early = set()
        generated = {(r.file, r.line, r.path) for r in refs if r.role == "output" and r.review}
        siblings = {r.path for r, (kind, anchor, *_) in (lifecycle or {}).items()
                    if kind in {"backup", "candidate"} and anchor in self.units
                    and anchor in self.manifest and (anchor in self.files or anchor in self.dirs)}
        for file in {r.file for r in refs} | set(links):
            if EARLY.match(file):
                early.update(dependencies(file, links))
        for ref in refs:
            if is_dynamic(ref) or ref.role in {"fixture", "historical", "non_data", "unsupported"}:
                continue
            def fail(code):
                issues.append((ref.file, ref.line, code, ref.path))

            path = ref.path
            try:
                relative(path)
            except ValueError:
                fail("invalid_path")
                continue
            if not self.old and (self.translated(path) != path or (
                path not in self.roots and any(old != new and contains(path, old)
                                               for old, new in self.mapping.items())
            )):
                fail("stale_path")
            elif (not self.old and ref.role == "input" and path in self.roots
                  and ref.operation in FOLDER_READS and any(
                      contains(path, old) and not contains(path, new)
                      for old, new in self.mapping.items())):
                fail("folder_contents_moved")
            if ref.role == "documentation" and ref.operation == "text" and ref.review:
                continue
            if ref in verified:
                continue
            if lifecycle and ref in lifecycle:
                kind, anchor, *_ = lifecycle[ref]
                if kind == "absence":
                    if path in self.files or path in self.dirs:
                        fail("unexpected_presence")
                elif (anchor not in self.units or anchor not in self.manifest or
                      (anchor not in self.files and anchor not in self.dirs)):
                    fail("unmapped_lifecycle_anchor")
                elif kind == "backup" and (path in self.files or path in self.dirs):
                    fail("pending_recovery")
                continue
            parent_set = [path] + parents(path)
            if ref.disposition == "private_lexis":
                if self.changed(path) or (DYNAMIC.search(path) and any(
                        old != new and fits(path, old) for old, new in self.mapping.items()
                        if path.startswith(("processed/", "raw/")))):
                    fail("private_path_changed")
                continue
            if ref.role == "output":
                if not (path in self.units or path in self.allowed or path in siblings or
                        (path in self.roots and ref.operation in {"list", "dir.create", "dir_create"}) or
                        str(PurePosixPath(path).parent) in self.allowed or
                        any(p in self.folders for p in parent_set)):
                    fail("output_outside_mapping")
                continue

            if ref.disposition == "generated_read":
                if (ref.file, ref.line - 3, path) not in generated:
                    fail("missing_generated_output")
                continue
            database = "duckdb.duckdb" if self.old else "scratch/duckdb.duckdb"
            exists = path in self.files or path in self.dirs
            historical = ref.disposition == "historical_rebuild" and not exists
            if historical:
                anchor = path.removesuffix("_candidate.parquet") + ".parquet"
                if anchor not in self.units or anchor not in self.manifest:
                    fail("unmapped_lifecycle_anchor")
            if historical and DYNAMIC.search(path):
                fail("unresolved_history")
            if not exists and not historical and not (path == database and not self.live):
                fail("missing_input")
            matched = [self.manifest[p] for p in parent_set if p in self.manifest and (
                p == path or p in self.folders
            )]
            if not matched and path not in self.roots and not historical:
                fail("missing_manifest")
            container = (path == database and ref.operation in {"list", "dirname", "dbConnect"}
                         and ref.file == "scripts/R/04_feature_engineering/compute_spill_stats.R"
                         and any(r.get("stage") == "none" and r.get("format") == "DuckDB database file"
                                 and ref.file in r["producing_script"].split("; ") for r in matched))
            if ref.file in early and ref not in late and not container and (path != database or self.live or exists):
                if path in self.dirs and READ.match(ref.operation):
                    matched.extend(row for p, row in self.manifest.items() if contains(path, p))
                if any(re.search(r"(?:^|/)06(?:_|/)", row["producing_script"]) or
                       row.get("stage", "").lstrip("0") == "6" for row in matched):
                    fail("stage_06_dependency")


def compare_sets(before, refs, layout, issues):
    expected, found = defaultdict(set), defaultdict(set)
    runtime_before, runtime_after = Counter(), Counter()
    for row in rows(before, "file role path"):
        if row["role"] in {"input", "output"}:
            rule = row.get("disposition", "")
            if rule.startswith("runtime:"):
                runtime_before[row["file"], row["role"], row["operation"], rule,
                               layout.translated(relative(row["path"]))] += 1
            role = row["role"] + (" " + rule if rule.startswith("runtime:") else "")
            row["path"] = relative(row["path"])
            expected[row["file"], role].update(destinations(layout, row))
    for ref in refs:
        if ref.role in {"input", "output"} and not is_dynamic(ref):
            rule = ref.disposition
            if rule.startswith("runtime:"):
                runtime_after[ref.file, ref.role, ref.operation, rule, ref.path] += 1
            role = ref.role + (" " + rule if rule.startswith("runtime:") else "")
            found[ref.file, role].add(ref.path)
    for key in sorted(runtime_before.keys() | runtime_after.keys()):
        if runtime_before[key] != runtime_after[key]:
            issues.append((key[0], 0, "runtime_count_changed", " ".join(key[1:])))
    for key in sorted(expected.keys() | found.keys()):
        file, role = key
        for path in sorted(expected[key] - found[key]):
            issues.append((file, 0, "mapped_path_missing", role + " " + path))
        for path in sorted(found[key] - expected[key]):
            issues.append((file, 0, "unexpected_path", role + " " + path))
