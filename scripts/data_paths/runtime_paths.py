"""Verify reviewed runtime names using source bindings and inventory metadata."""

from collections import Counter, defaultdict
from datetime import date, datetime
from dataclasses import replace
from pathlib import PurePosixPath
import re

from path_rules import dependencies, is_dynamic, relative, rows
from path_extractor import UNKNOWN


PARTITION = r"radius=(?:250|500|1000)"
TOKEN = r"[A-Za-z0-9]+"
CHUNK = r"chunk-(?!0000000000-)[0-9]{10}-[0-9]+\.parquet"
CONTENTS = {
    "prior": PARTITION + "/" + CHUNK,
    "measurement": CHUNK,
    "study": PARTITION + r"/part-(?!0000000000-)[0-9]{10}-[0-9]+\.parquet",
    "characteristics": PARTITION + r"/part-0\.parquet",
}
WRITERS = {
    "prior": "write_dataset(", "measurement": "write_dataset(", "study": "write_dataset(",
    "characteristics": "write_parquet(", "candidate": "write_parquet(",
    "lookup": "FileOutputStream$create(stage_path)", "combined": "write_parquet(",
    "standard": "fs::file_move(.x,", "response": "gzfile(output_filename_gz,", "delivery": ".save_as(",
}


def runtime_name(anchor, kind, member="root"):
    base = PurePosixPath(relative(anchor))
    name = re.escape(base.name)
    if kind in CONTENTS:
        stage = r"\." + name + r"\.stage-" + (r"[0-9]+" if kind == "characteristics" else TOKEN)
        if member == "partition" and kind == "characteristics":
            stage += "/" + PARTITION
        elif member == "fragment":
            stage += "/" + CONTENTS[kind]
        elif member != "root":
            raise ValueError("Invalid runtime member")
    elif kind == "response" and member in {"root", "archive"}:
        if not re.fullmatch("[a-z_]+", base.name):
            raise ValueError("Invalid company")
        folder = "/processed/" if member == "archive" else "/"
        return re.escape(anchor) + folder + r"[0-9]{6}_[0-9]{4}_" + name + r"\.json\.gz"
    elif member != "root":
        raise ValueError("Unexpected child of a generated file")
    elif kind == "standard":
        names = ("anglian_water|northumbrian_water|severn_trent_water|south_west_water|"
                 "southern_water|thames_water|united_utilities|welsh_water|wessex_water|"
                 "yorkshire_water|annual_return")
        return re.escape(anchor) + "/[0-9]{4}_(?:" + names + r")_edm\.(?:csv|xlsx|xlsb)"
    elif kind == "delivery":
        date = r"[0-9]{4}-[0-9]{2}-[0-9]{2}"
        return re.escape(anchor) + "/(?:newspapers|web)/" + date + "_" + date + r"\.zip"
    elif base.suffix != ".parquet":
        raise ValueError("Expected a mapped Parquet target")
    elif kind == "lookup":
        stage = r"\." + name + r"\.stage-" + TOKEN + r"\.parquet"
    elif kind == "candidate":
        stage = r"\." + re.escape(base.stem) + r"_candidate\.parquet-" + TOKEN + r"\.parquet"
    elif kind == "combined":
        stage = re.escape(base.stem) + r"\.tmp-[0-9]+-[0-9]{14}\.parquet"
    else:
        raise ValueError("Unknown runtime rule " + kind)
    return re.escape(str(base.parent)) + "/" + stage


def constructor(kind, code, anchor):
    compact = re.sub(r"\s+", "", code)
    if kind == "standard":
        return 'new_name = paste0(year, "_", company, "_edm.", extension)' in code
    if kind == "combined":
        stem = PurePosixPath(anchor).stem
        parent = PurePosixPath(anchor).parent
        if parent not in (PurePosixPath("processed"), PurePosixPath("processed/spills")):
            return False
        subdir = '"spills",' if parent.name == "spills" else ""
        return (f'"{stem}.tmp-"' in code and "Sys.getpid()" in code and
                '%Y%m%d%H%M%S' in code and '".parquet"' in code and
                compact.startswith(f"temp_file<-file.path(CONFIG$processed_dir,{subdir}paste0("))
    if kind == "response":
        return all(s in code for s in ("%y%m%d_%H%M", "safe_company_name_filename", '".json"', '".gz"'))
    if kind == "delivery":
        return ("confirm(page, block[" in code and
                "name = f\"{block['source']}/{start}_{end}.zip\"" in code)
    if kind == "characteristics":
        return all(s in code for s in ("dirname(spec$output_path)", "basename(spec$output_path)",
                                       '".stage-"', "Sys.getpid()"))
    if not all(s in code for s in ("tempfile(", "tmpdir", "basename(")):
        return False
    if kind == "candidate":
        return ('tempfile(pattern=paste0(".",basename(path),"-"),tmpdir=dirname(path),'
                'fileext=".parquet")' in compact)
    if 'tempfile(pattern=paste0(".",basename(output_path),".stage-"),tmpdir=' not in compact:
        return False
    if kind == "lookup":
        return 'tmpdir=dirname(output_path),fileext=".parquet")' in compact
    return any(alias + "<-dirname(output_path)" in compact and "tmpdir=" + alias + ")" in compact
               for alias in ("parent", "parent_dir"))


def check_writer(kind, writing, at):
    if not 1 <= at <= len(writing) or writing[at - 1].lstrip().startswith("#"):
        return False
    if WRITERS[kind] not in writing[at - 1]:
        return False
    call = re.sub(r"\s+", "", "".join(writing[at - 1:at + 6]))
    if kind in {"prior", "measurement", "study"}:
        prefix = "part" if kind == "study" else "chunk"
        return ('path=stage_path,' in call and 'basename_template=paste0(fragment_token,' in call
                and f'"{prefix}-%010d"' in writing[at - 2])
    if kind == "candidate":
        return any(f"write_parquet(table,{arg})" in call and f"file.rename({arg},path)" in call
                   for arg in ("tmp", "stage_path"))
    proof = {"characteristics": 'write_parquet(table,file.path(partition_path,"part-0.parquet"))',
             "combined": "write_parquet(combined_df,temp_file)",
             "lookup": "FileOutputStream$create(stage_path)",
             "response": 'gzfile(output_filename_gz,"wt",',
             "standard": "file_move(.x,fs::path(data_path,.y))",
             "delivery": ".save_as(target)"}
    return proof[kind] in call


def paired_candidates(lines):
    source = re.sub(r"\s+", "", "".join(lines))
    return all(token in source for token in (
        "targets<-c(long_run=long_run_path,study=study_path)",
        'tempfile(pattern=paste0(".",basename(targets[[role]]),"-"),'
        'tmpdir=dirname(targets[[role]]),fileext=".parquet")',
        "sinks<-lapply(staged,arrow::FileOutputStream$create)",
        "file.rename(staged[[role]],targets[[role]])",
        "open_lr_candidate_writers(CONFIG$long_run_candidate_path,CONFIG$study_candidate_path,"))


def check_inventory(layout, anchor, kind):
    if kind == "standard":
        files = [p for p in layout.files if str(PurePosixPath(p).parent) == anchor
                 and p.endswith((".xlsx", ".csv", ".xlsb"))]
        if not all(re.fullmatch(runtime_name(anchor, kind), p) for p in files):
            return False
        pairs = Counter(PurePosixPath(p).stem.removesuffix("_edm") for p in files)
        return (anchor in layout.dirs and anchor in layout.folders and anchor in layout.manifest
                and len(pairs) == 44 and max(pairs.values()) == 1
                and all(f"{anchor}/{year}_annual_return_edm.xlsx" in files for year in range(2021, 2025))
                and all(2021 <= int(key[:4]) <= 2024 for key in pairs))
    if kind == "delivery":
        for path in layout.files:
            if path.startswith(anchor + "/") and path.endswith(".zip"):
                if not re.fullmatch(runtime_name(anchor, kind), path):
                    return False
                try:
                    start, end = map(date.fromisoformat, PurePosixPath(path).stem.split("_"))
                except ValueError:
                    return False
                if end < start:
                    return False
        return (anchor == "raw/lexis_nexis/candidate_articles" and anchor in layout.dirs
                and "raw/lexis_nexis" in layout.manifest and not layout.changed(anchor))
    if kind == "response":
        base = PurePosixPath(anchor)
        parent = str(base.parent.parent)
        if (base.parent.name != "raw_api_responses" or anchor not in layout.dirs or
                parent not in layout.folders or parent not in layout.manifest):
            return False
        for path in layout.files:
            if not path.startswith(anchor + "/") or not path.endswith(".json.gz"):
                continue
            if str(PurePosixPath(path).parent) not in {anchor, anchor + "/processed"}:
                continue
            member = "archive" if path.startswith(anchor + "/processed/") else "root"
            if member == "root" and not re.search(r"\d{6}_\d{4}_.*\.json\.gz$", path):
                continue
            if not re.fullmatch(runtime_name(anchor, kind, member), path):
                return False
            try:
                datetime.strptime(PurePosixPath(path).name[:11], "%y%m%d_%H%M")
            except ValueError:
                return False
        return True
    if anchor not in layout.units or anchor not in layout.manifest:
        return False
    if kind not in CONTENTS:
        return layout.units[anchor] == "file" and anchor in layout.files
    if anchor not in layout.folders or anchor not in layout.dirs:
        return False
    fragments = [p[len(anchor) + 1:] for p in layout.files
                 if p.startswith(anchor + "/") and p.endswith(".parquet")]
    if not fragments or not all(re.fullmatch(CONTENTS[kind], p) for p in fragments):
        return False
    return kind == "measurement" or {p.split("/")[0] for p in fragments} == {
        "radius=250", "radius=500", "radius=1000"}


def source_shape(ref, anchor, kind, member):
    base = PurePosixPath(anchor)
    if kind == "combined":
        return ref.path == str(base.with_name(base.stem + ".tmp-\uFFFD-\uFFFD.parquet"))
    if kind == "delivery":
        return ref.path == anchor + "/\uFFFD/\uFFFD_\uFFFD.zip" and ref.operation in {
            "save_as", "prepare_delivery", "deliver", "article_files"}
    if kind == "standard":
        return ref.path == anchor + "/\uFFFD" and ref.operation == "file_move"
    if kind == "response":
        if member == "archive":
            return ref.path == "\uFFFD/processed/\uFFFD" and ref.operation == "assign"
        if ref.path == UNKNOWN:
            return ref.expression in {"json_gz_path", "con", "json_file"}
        return ref.path == str(base.parent) + "/\uFFFD/\uFFFD.gz"
    if kind == "characteristics" and ref.path != UNKNOWN:
        suffix = {"root": "", "partition": "/radius=\uFFFD", "fragment": "/radius=\uFFFD/part-0.parquet"}
        return ref.path == "\uFFFD/.\uFFFD.stage-\uFFFD" + suffix[member]
    if ref.path != UNKNOWN:
        return False
    if kind == "candidate":
        return ref.expression in {"stage_path", "tmp"} and ref.operation in {
            "unlink", "write_parquet", "file.rename"}
    if kind == "lookup":
        return ref.expression == "stage_path" and ref.operation in {"file.exists", "unlink"}
    if member == "fragment":
        return ref.expression == "fragment_path" and ref.operation == "file.info"
    if member == "partition":
        return ref.expression == "partition_path" and ref.operation == "dir.create"
    if ref.expression == "path":
        return kind == "characteristics" and ref.operation == "open_dataset"
    return (ref.expression in {"stage_path", "stage_paths", "dataset_path"} and ref.operation in {
        "dir.exists", "dir.create", "unlink", "write_dataset", "open_dataset", "list.files",
        "write", "write_market_stage", "dataset_publication_assert_sibling_stage",
        "dataset_publication_validate"})


def check_delivery_logs(scan, refs, layout, file, anchor, issues):
    lines = scan.units[file][0]
    listings = {r.line for r in refs if r.file == file and r.role == "input"
                and r.operation == "glob" and r.path == anchor and 1 <= r.line <= len(lines)
                and 'ROOT.glob("deliveries_*.csv")' in lines[r.line - 1]}
    if len(listings) != 1:
        issues.append((file, 0, "unverified_delivery_glob", anchor))
        return
    line = next(iter(listings))
    pattern = re.compile(re.escape(anchor) + r"/deliveries_[^/]*\.csv")
    inventory = {path for path in layout.files if pattern.fullmatch(path)}
    reviewed = {r.path for r in refs if r.file == file and r.line == line and r.review
                and r.operation == "read_rows" and r.expression == "path"
                and r.role == "input" and not is_dynamic(r)}
    if inventory != reviewed:
        issues.append((file, line, "delivery_glob_changed", anchor + "/deliveries_*.csv"))


def runtime_reviews(scan, refs, table, layout, issues, main=False):
    if not table:
        return refs
    fields = ("file line fingerprint expression operation role path source_sha256 anchor "
              "producer producer_sha256 binding constructor constructor_sha256 start end "
              "writer writer_sha256 write_line kind member reason binding_count config_sha256")
    index = defaultdict(list)
    bindings = set()
    for ref in refs:
        if is_dynamic(ref):
            index[(*ref.key, ref.expression, ref.operation, ref.role, ref.path)].append(ref)
        elif ref.role in {"input", "output"}:
            bindings.add((ref.file, ref.line, ref.role, ref.path))

    verified, replacements = {}, defaultdict(list)
    delivery_roots = set()
    seen, counts = set(), {}
    for row in rows(table, fields):
        file, line = row["file"], int(row["line"])
        key = (file, line, row["fingerprint"], row["expression"], row["operation"],
               row["role"], row["path"])
        kind, member, anchor = row["kind"], row["member"], relative(row["anchor"])
        identity = key, kind, member, anchor
        if identity in seen or len(index[key]) != 1 or not row["reason"].strip():
            issues.append((file, line, "unmatched_runtime_review", anchor))
            continue
        seen.add(identity)
        ref = index[key][0]
        if counts.setdefault(ref, int(row["binding_count"])) != int(row["binding_count"]):
            issues.append((file, line, "inconsistent_runtime_count", anchor))
            continue
        producer, source, writer = row["producer"], row["constructor"], row["writer"]
        signed = [(file, row["source_sha256"])] + [
            (row[k], row[k + "_sha256"]) for k in ("producer", "constructor", "writer")]
        if any(not digest or scan.digests.get(f) != digest for f, digest in signed):
            issues.append((file, line, "stale_runtime_review", anchor))
            continue
        route = dependencies(producer, scan.sources)
        if kind == "response":
            config = "scripts/config/api_config.R"
            directory = str(PurePosixPath(anchor).parent)
            if (not row["config_sha256"] or scan.digests.get(config) != row["config_sha256"]
                    or config not in route or config not in dependencies(file, scan.sources)
                    or (config, 34, "output", directory) not in bindings
                    or (producer, 43, "output", directory) not in bindings):
                issues.append((file, line, "runtime_config_mismatch", anchor))
                continue
        if (kind == "response" and file.endswith("/process_edm_api_json_to_parquet_2024_onwards.R")
                and (file, 190, "input", anchor) in bindings):
            route.add(file)
        if not {file, source, writer} <= route:
            issues.append((file, line, "runtime_source_unreachable", anchor))
            continue
        target = anchor if kind != "candidate" else anchor.removesuffix(".parquet") + "_candidate.parquet"
        role = "input" if kind in {"delivery", "standard"} else "output"
        binding = producer, int(row["binding"]), role, target
        current = layout.translated(anchor) if main and not layout.old else anchor
        base = str(PurePosixPath(current).parent.parent) if kind == "response" else current
        producers = layout.manifest.get(base, {}).get("producing_script", "").split("; ")
        if (binding not in bindings or kind not in WRITERS or
                kind != "delivery" and producer not in producers):
            issues.append((file, line, "invalid_runtime_target", anchor))
            continue
        start, end, at = int(row["start"]), int(row["end"]), int(row["write_line"])
        naming = scan.units[source][0]
        writing = scan.units[writer][0]
        if (not 1 <= start <= end <= len(naming) or end - start > 20 or
                not constructor(kind, "\n".join(naming[start - 1:end]), anchor) or
                not check_writer(kind, writing, at)):
            issues.append((file, line, "invalid_runtime_proof", anchor))
            continue
        if (current, kind) not in verified:
            verified[current, kind] = check_inventory(layout, current, kind)
        if not verified[current, kind]:
            issues.append((file, line, "invalid_runtime_inventory", current))
            continue
        pattern = runtime_name(anchor, kind, member)
        if not source_shape(ref, anchor, kind, member):
            issues.append((file, line, "runtime_path_mismatch", anchor))
            continue
        disposition = "runtime:" + kind + ":" + member
        if kind == "delivery":
            delivery_roots.add((producer, anchor))
        if kind == "candidate" and producer.endswith("/clean_lr_house_price_data.R"):
            if not paired_candidates(scan.units[producer][0]):
                issues.append((file, line, "unverified_paired_writer", anchor))
                continue
            disposition += ":inactive_helper"
        output = kind == "standard" or member == "archive" or ref.operation == "gzfile"
        replacements[ref].append(replace(ref, path=anchor, computed=True, disposition=disposition,
                                         role="output" if output else ref.role,
                                         review=pattern + " | " + row["reason"]))
    for file, anchor in sorted(delivery_roots):
        check_delivery_logs(scan, refs, layout, file, anchor, issues)
    for ref, count in counts.items():
        if count <= 0 or len(replacements.get(ref, ())) != count:
            issues.append((ref.file, ref.line, "incomplete_runtime_bindings", ref.expression))
            replacements.pop(ref, None)
    return [result for ref in refs for result in replacements.get(ref, [ref])]
