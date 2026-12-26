"""Rehearse the approved migration on the second local clone only.

Use --root /absolute/path/sewage-rename-data-sandbox/data_new_layout.
The default plan checks metadata without writing or reading file contents.
Run prepare once, then forward or reverse. Repeat either direction after
an interruption. Use verify --layout new (or old) for a read-only audit.
The private manifest, journal and empty directories stay beside the clone.
The live cutover, database move and Trash operations are disabled.
"""

from __future__ import annotations

import argparse
import csv
import ctypes
import fcntl
import hashlib
import io
import json
import os
import secrets
import stat
import sys
import unicodedata
from collections import Counter
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path, PurePosixPath
from zoneinfo import ZoneInfo


EVIDENCE = Path(__file__).absolute().parents[2] / "temp/rename-data"
REHEARSAL_ROOT = EVIDENCE.parents[2] / "sewage-rename-data-sandbox/data_new_layout"
TABLES = {
    "mapping_table.tsv": "6c49eec6ad28e96449dad6504de39c9ede956e4aef4b34a805041dea096d4513",
    "move_manifest_files_preview.tsv": "a00211eb4ae7ecb183c834a5a7aee47d7fa9798f01553af2280648ed22cc2fb4",
    "deletion_list.tsv": "d4c6c44a0a26ae1f43abfa4557d325495905b965798915887fc623a366bac555",
    "special_paths.tsv": "a4c8e4550a494a87a8027cd1068fa84ec5516e799f8e9c26897c505443b82182",
    "p3_verified_input_metadata.tsv": "371fab77319eeab90ee7d4408c722e22e8e4b2b83d45134ead73a9012c4ce977",
    "old_inventory_dirs.txt": "4ed31cd51b388fe338fd5240f93955643dc7c95209032b39aa8b03d667d055e9",
}
FROZEN = (
    "temp", "processed/model_estimation", "processed/travel times", "processed/planar distances",
    "processed/r5r", "processed/upstream_downstream", "processed/lexis_nexis", "raw/lexis_nexis",
    "raw/model_estimation", "raw/travel_time_computation", "raw/trade_elasticity_estimation",
    "raw/beta_estimation",
)
KEPT = {
    "codebook_sewage.xlsx", "processed/rainfall/spill_blocks_rainfall_yr.parquet",
    "processed/rainfall/catchment_rainfall_daily.parquet",
    "processed/site_characteristics/site_hydraulic_constraints.parquet",
    "processed/site_characteristics/site_rain_sensitivity.parquet",
    "processed/wastewater_catchments/catchments.gpkg",
    "processed/wastewater_catchments/site_catchment_lookup.parquet",
}
CACHE_DIGEST = "873441f03b8b1ff0826d298a93150b195ba21c25a8dd2240ffcbc9e88e09deea"
CONDITIONAL = {"cache", "cache/postcodes", "processed/_old", "processed/recovery"}
DATABASE = "duckdb.duckdb"
DATABASE_PATHS = (DATABASE, "scratch/" + DATABASE)
TEMP = "duckdb_temp"
SPECIAL = {
    DATABASE: (DATABASE_PATHS[1], "move_at_approved_cutover"),
    TEMP: ("scratch/" + TEMP, "move_directory"),
    **{p: (p, "unchanged") for p in (".DS_Store", "raw/.DS_Store", "raw/rivers/clean_OS")},
}
RECORDS = "rename-data-rehearsal"
DIRECTORY = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
READ = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK


def require(condition, message):
    if not condition:
        raise ValueError(message)


def local(path):
    require(path.is_absolute() and path.anchor == "/" and ".." not in path.parts
            and not any(word in str(path).casefold() for word in ("dropbox", "cloudstorage")),
            "An absolute local path with no cloud or parent components is required")


@contextmanager
def directory(parent, path):
    fd = os.dup(parent)
    try:
        for part in PurePosixPath(path).parts:
            require(part not in ("/", "//", ".."), "Unsafe directory")
            child = os.open(part, DIRECTORY, dir_fd=fd)
            os.close(fd)
            fd = child
        yield fd
    finally:
        os.close(fd)


@contextmanager
def absolute_directory(path):
    local(path)
    base = os.open("/", DIRECTORY)
    try:
        with directory(base, path.relative_to("/")) as fd:
            yield fd
    finally:
        os.close(base)


def regular(info, path, *, database=False):
    require(stat.S_ISREG(info.st_mode) and info.st_nlink == 1, f"Unsafe file {path}")
    dataless = bool(getattr(info, "st_flags", 0) & 0x40000000)
    if database:
        require(path in DATABASE_PATHS and hasattr(info, "st_flags") and info.st_size > 0,
                "Invalid database placeholder: " + path)
        return [info.st_ino, info.st_size, info.st_mtime_ns, dataless]
    require(not dataless, f"Online-only file {path}")
    return [info.st_ino, info.st_size, info.st_mtime_ns]


@contextmanager
def opened(folder, name, flags=READ, *, expected=None):
    if not flags & os.O_CREAT:
        facts = regular(os.stat(name, dir_fd=folder, follow_symlinks=False), name)
        require(expected is None or facts == expected, "File replaced before opening: " + name)
    fd = os.open(name, flags, 0o600, dir_fd=folder)
    try:
        regular(os.fstat(fd), name)
        yield fd
    finally:
        os.close(fd)


def read(folder, name):
    with opened(folder, name) as fd:
        with os.fdopen(fd, "rb", closefd=False) as handle:
            return handle.read()


def digest(data):
    return hashlib.sha256(data).hexdigest()


def encode(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def checkpoint():
    result = {}
    with absolute_directory(EVIDENCE) as base:
        for name, expected in TABLES.items():
            parent = "phase3" if name.startswith(("p3_", "old_")) else "checkpoint2/consolidated"
            with directory(base, parent) as folder:
                data = read(folder, name)
            require(digest(data) == expected, "Unreviewed or incomplete evidence in " + name)
            text = data.decode("utf-8")
            result[name] = (text.splitlines() if name.endswith(".txt")
                            else list(csv.DictReader(io.StringIO(text), delimiter="\t")))
    return result


def key(path):
    return unicodedata.normalize("NFC", path.casefold())


def safe(path):
    require(path and "\\" not in path and not any(ord(c) < 32 for c in path)
            and all(part not in ("", ".", "..") for part in path.split("/")),
            f"Unsafe relative path {path!r}")
    return path


def frozen(path):
    folded = key(path)
    return any(folded == p or folded.startswith(p + "/") for p in FROZEN)


def move_allowed(old, new):
    safe(old)
    safe(new)
    require(not frozen(old) and not frozen(new) and old not in KEPT and new not in KEPT,
            "Protected path in a move: " + old)
    require(key(old) != key(new) and len("data/" + new) <= 198, "Case or length violation: " + new)
    require(PurePosixPath(old).suffix == PurePosixPath(new).suffix, "Format change: " + old)
    if old.startswith("raw/") or new.startswith("raw/"):
        require(old.startswith("raw/") and new.startswith("raw/")
                and old.split("/")[-1] == new.split("/")[-1], "Raw filename change: " + old)
    partitions = lambda p: [part for part in p.split("/")[:-1] if "=" in part]
    require(partitions(old) == partitions(new), "Partition change: " + old)


@dataclass(frozen=True)
class Step:
    kind: str
    old: str
    new: str


DATABASE_MOVE = Step("file", *DATABASE_PATHS)


@dataclass
class Plan:
    files: dict
    dirs: set
    pending: set
    steps: list
    folders: dict

    @property
    def count(self):
        return sum(step.kind == "file" for step in self.steps)


def approved(tables):
    files = {}
    for row in tables["p3_verified_input_metadata.tsv"]:
        path = safe(row["sandbox_relative_path"])
        require(path not in files and path != DATABASE, "Unexpected file: " + path)
        files[path] = [int(row["size_bytes"]), int(row["mtime_ns"])]
    dirs = {safe(p) for p in tables["old_inventory_dirs.txt"]}
    names = {key(p): p for p in files.keys() | dirs}
    require(len(names) == len(files) + len(dirs), "Conflicting inventory entries")
    special = tables["special_paths.tsv"]
    require(len(special) == len(SPECIAL) and SPECIAL == {
        r["old_path"]: (r["new_path"], r["action"]) for r in special
    }, "Special path decisions do not match")
    require(TEMP in dirs and "raw/rivers/clean_OS" in dirs and KEPT <= files.keys()
            and all(not p.startswith(TEMP + "/") for p in names), "Incomplete frozen layout")

    def reviewed(path, row):
        size, ns = files[path]
        day = datetime.fromtimestamp(ns // 10**9, ZoneInfo("Europe/Rome")).date().isoformat()
        require(size == int(row["bytes"]) and day == row["inventory_date"],
                "Checkpoint and frozen metadata disagree: " + path)

    pending, conditional = set(), set()
    for row in tables["deletion_list.tsv"]:
        path = safe(row["path"])
        require(not frozen(path) and path not in KEPT and path != DATABASE,
                "Protected retirement target: " + path)
        if row["unit"] == "directory":
            require(path in dirs and path in CONDITIONAL and path not in conditional
                    and row["owner_ruling"] == "remove_only_if_empty_at_approved_cutover",
                    "Unexpected directory ruling: " + path)
            conditional.add(path)
        else:
            raw = key(path).startswith("raw/")
            ruling = "delete_at_approved_cutover" + ("_raw_exception" if raw else "")
            require(row["unit"] == "file" and path in files and path not in pending
                    and row["owner_ruling"] == ruling,
                    "Unexpected retirement ruling: " + path)
            reviewed(path, row)
            pending.add(path)
    raw_pending = sorted(p for p in pending if key(p).startswith("raw/"))
    require(conditional == CONDITIONAL and digest(encode(raw_pending)) == CACHE_DIGEST,
            "Missing or unexpected retirement decisions")

    mapping, units, totals = {}, {}, {}
    for row in tables["mapping_table.tsv"]:
        old, new = safe(row["old_path"]), safe(row["new_path"])
        require(old not in mapping and row["unit"] in ("file", "folder")
                and (old == new) == (row["action"] == "unchanged"), "Invalid mapping: " + old)
        mapping[old], units[old], totals[old] = new, row["unit"], int(row["sandbox_files"])
    for path in (DATABASE, TEMP):
        require(mapping.get(path) == SPECIAL[path][0], "Incorrect scratch destination")

    moves, counts = {}, Counter()
    for path in files.keys() - pending:
        if frozen(path) or path in SPECIAL:
            continue
        anchors = [str(p) for p in PurePosixPath(path).parents if units.get(str(p)) == "folder"]
        if units.get(path) == "file":
            anchors.append(path)
        require(len(anchors) == 1, "Missing or ambiguous mapping: " + path)
        anchor = anchors[0]
        counts[anchor] += 1
        new = mapping[anchor] + path[len(anchor):]
        if new != path:
            move_allowed(path, new)
            moves[path] = new
    require(all(counts[p] == totals[p] for p in mapping), "Incorrect folder membership")

    preview = tables["move_manifest_files_preview.tsv"]
    require(len(preview) == len(moves) and {
        r["old_path"]: r["new_path"] for r in preview
    } == moves, "File preview disagrees with the mapping")
    for row in preview:
        reviewed(row["old_path"], row)

    parents = set()
    for new in [*moves.values(), SPECIAL[TEMP][0]]:
        require(key(new) not in names, "Occupied destination: " + new)
        names[key(new)] = new
        for parent in PurePosixPath(new).parents:
            if str(parent) != ".":
                parents.add(str(parent))
    created = sorted(parents - dirs, key=lambda p: (p.count("/"), p))
    for path in created:
        require(key(path) not in names, "Conflicting parent: " + path)
        names[key(path)] = path
    steps = [Step("seed", str(i), path) for i, path in enumerate(created)]
    steps.append(Step("empty", TEMP, SPECIAL[TEMP][0]))
    steps.extend(Step("file", old, moves[old]) for old in sorted(moves))
    folders = {old: new for old, new in mapping.items()
               if units[old] == "folder" and old != new and old != TEMP and totals[old]}
    require(all(old in dirs and new in created and not frozen(old) and not frozen(new)
                for old, new in folders.items()), "Unverified dataset directory")
    return Plan(files, dirs, pending, steps, folders)


def inventory(root, *, database=False):
    entries = {}
    device = os.fstat(root).st_dev

    def scan(folder, prefix):
        for name in os.listdir(folder):
            path = safe(prefix + name)
            info = os.stat(name, dir_fd=folder, follow_symlinks=False)
            require(info.st_dev == device, "Mounted subtree: " + path)
            if stat.S_ISDIR(info.st_mode):
                entries[path] = [info.st_ino]
                with directory(folder, name) as child:
                    require(os.fstat(child).st_ino == info.st_ino, "Directory replaced: " + path)
                    scan(child, path + "/")
            else:
                entries[path] = regular(info, path, database=database and path in DATABASE_PATHS)

    scan(root, "")
    return entries


def check_original(plan, tree):
    present = {p: facts[1:] for p, facts in tree.items() if len(facts) > 1}
    require(plan.dirs == tree.keys() - present.keys(), "Directory inventory differs from approval")
    if plan.files != present:
        mismatches = [p for p in plan.files.keys() | present.keys() if plan.files.get(p) != present.get(p)]
        raise ValueError(f"{len(mismatches)} files missing, changed or unexpected, including {min(mismatches)}")


def checksum(root, path, expected):
    require(path not in DATABASE_PATHS, "DuckDB must never be opened for hashing")
    with directory(root, PurePosixPath(path).parent) as parent:
        with opened(parent, path.split("/")[-1], expected=expected) as fd:
            require(regular(os.fstat(fd), path) == expected, "File replaced: " + path)
            result = hashlib.sha256()
            for chunk in iter(lambda: os.read(fd, 1024 * 1024), b""):
                result.update(chunk)
            require(regular(os.fstat(fd), path) == expected, "Changed while hashing: " + path)
            return result.hexdigest()


def write(fd, data):
    remaining = memoryview(data)
    while remaining:
        n = os.write(fd, remaining)
        require(n > 0, "Incomplete write")
        remaining = remaining[n:]
    os.fsync(fd)


def create(folder, name, data):
    with opened(folder, name, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW) as fd:
        write(fd, data)


def journal_entry(previous, event, position):
    body = f"{event} {position}"
    chain = digest((previous + " " + body).encode())
    return chain, f"{body} {chain}\n".encode()


class Journal:
    """An intent is durable before rename. Its position is durable before the next intent."""

    def __init__(self, state, manifest, length):
        self.state = state
        self.chain = digest(manifest)
        self.position = self.pending = None
        raw = read(state, "journal")
        require(raw and raw.endswith(b"\n"), "Missing or incomplete journal")
        for line in raw.splitlines(keepends=True):
            event, number, _ = line.decode().split()
            index = int(number)
            self.chain, expected = journal_entry(self.chain, event, index)
            require(expected == line and 0 <= index <= length, "Damaged or foreign journal")
            if event == "intent":
                require(self.position is not None and self.pending is None
                        and abs(index - self.position) == 1, "Invalid intent")
                self.pending = index
            else:
                valid = (index == 0 if self.position is None else
                         self.pending is not None and index in (self.pending, self.position))
                require(event == "position" and valid, "Invalid journal position")
                self.position, self.pending = index, None

    def append(self, event, position):
        chain, line = journal_entry(self.chain, event, position)
        with opened(self.state, "journal", os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW) as fd:
            write(fd, line)
        self.chain = chain
        if event == "intent":
            self.pending = position
        else:
            self.position, self.pending = position, None


def identity(root):
    info = os.fstat(root)
    return [info.st_dev, info.st_ino]


def folder_times(root, paths):
    result = {}
    for path in paths:
        with directory(root, path) as fd:
            result[path] = os.fstat(fd).st_mtime_ns
    return result


def dataset_dates(root, plan, manifest, tree, forward, restore=False):
    dates = manifest["folder_times"]
    require(dates.keys() == plan.folders.keys(), "Wrong dataset directory inventory")
    for old, new in plan.folders.items():
        path = new if forward else old
        with directory(root, path) as fd:
            info = os.fstat(fd)
            require(tree[path] == [info.st_ino], "Dataset directory replaced: " + path)
            if restore and info.st_mtime_ns != dates[old]:
                os.utime(fd, ns=(info.st_atime_ns, dates[old]))
                os.fsync(fd)
            require(os.fstat(fd).st_mtime_ns == dates[old], "Dataset date mismatch: " + path)


def prepare(parent, root, path, plan, tree):
    recorded = {step.old: checksum(root, step.old, tree[step.old])
                for step in plan.steps if step.kind == "file" and step != DATABASE_MOVE}
    require(inventory(root, database=DATABASE_MOVE in plan.steps) == tree,
            "Tree changed during preparation")
    staging = RECORDS + ".preparing-" + secrets.token_hex(12)
    os.mkdir(staging, 0o700, dir_fd=parent)
    with directory(parent, staging) as state:
        os.mkdir("seeds", 0o700, dir_fd=state)
        with directory(state, "seeds") as seeds:
            for step in plan.steps:
                if step.kind == "seed":
                    os.mkdir(step.old, 0o755, dir_fd=seeds)
            staged = inventory(seeds)
            require(staged.keys() == {s.old for s in plan.steps if s.kind == "seed"},
                    "Unexpected entries in staged directories")
            os.fsync(seeds)
        operations = []
        for step in plan.steps:
            facts = (staged if step.kind == "seed" else tree)[step.old]
            entry = dict(kind=step.kind, old=step.old, new=step.new, inode=facts[0])
            if step.kind == "file":
                entry.update(bytes=facts[1], mtime_ns=facts[2])
                if step == DATABASE_MOVE:
                    entry.update(verification="metadata_only", dataless=facts[3])
                else:
                    entry["sha256"] = recorded[step.old]
            operations.append(entry)
        manifest = encode(dict(version=1, root=str(path), identity=identity(root), tables=TABLES,
                               original=digest(encode(tree)), files=len(plan.files),
                               folder_times=folder_times(root, plan.folders),
                               pending=len(plan.pending), moved=plan.count, operations=operations))
        create(state, "manifest.json", manifest)
        create(state, "journal", journal_entry(digest(manifest), "position", 0)[1])
        os.fsync(state)
    exclusive(parent, staging, parent, RECORDS)
    os.fsync(parent)


def load_manifest(state, root, path, plan):
    raw = read(state, "manifest.json")
    data = json.loads(raw)
    require(data["version"] == 1 and data["tables"] == TABLES and data["root"] == str(path)
            and data["identity"] == identity(root) and data["files"] == len(plan.files)
            and data["pending"] == len(plan.pending) and data["moved"] == plan.count
            and len(data["operations"]) == len(plan.steps), "Wrong manifest, approval or clone")
    for step, row in zip(plan.steps, data["operations"]):
        require((row["kind"], row["old"], row["new"]) == (step.kind, step.old, step.new),
                "Manifest operation differs from approval")
        if step == DATABASE_MOVE:
            require(row.get("verification") == "metadata_only" and "sha256" not in row
                    and isinstance(row.get("dataless"), bool), "Invalid DuckDB verification")
        elif step.kind == "file":
            require("verification" not in row and len(row.get("sha256", "")) == 64,
                    "Expected a file checksum: " + step.old)
    return data, Journal(state, raw, len(plan.steps))


def verify_files(root, tree, plan, manifest, position):
    for i, (step, row) in enumerate(zip(plan.steps, manifest["operations"])):
        if step.kind != "file":
            continue
        path = step.new if i < position else step.old
        if step == DATABASE_MOVE:
            require(tree[path] == [row["inode"], row["bytes"], row["mtime_ns"], row["dataless"]],
                    "DuckDB metadata changed: " + path)
        else:
            require(checksum(root, path, tree[path]) == row["sha256"], "Checksum mismatch: " + path)


def audit(root, seeds, plan, manifest, journal):
    database = DATABASE_MOVE in plan.steps
    tree, staged = inventory(root, database=database), inventory(seeds)
    position = journal.position
    if journal.pending is not None:
        step = plan.steps[min(position, journal.pending)]
        before = step.old in (staged if step.kind == "seed" else tree)
        after = step.new in tree
        require(before != after, "Ambiguous interrupted rename")
        if after == (journal.pending > position):
            position = journal.pending

    original = tree.copy()
    for i, (step, row) in enumerate(zip(plan.steps, manifest["operations"])):
        location = step.new if i < position else step.old
        facts = (staged if step.kind == "seed" and i >= position else tree).get(location)
        require(facts and facts[0] == row["inode"], "Missing or replaced entry: " + location)
        if step.kind == "file":
            require(facts[1:3] == [row["bytes"], row["mtime_ns"]], "Metadata mismatch: " + location)
        else:
            require(len(facts) == 1, "Expected directory: " + location)
        if i < position:
            original.pop(step.new)
            if step.kind != "seed":
                require(step.old not in original, "Occupied original path: " + step.old)
                original[step.old] = facts
    require(staged.keys() == {s.old for s in plan.steps[position:] if s.kind == "seed"},
            "Unexpected staged contents")
    check_original(plan, original)
    require(digest(encode(original)) == manifest["original"], "Unapproved tree change")
    verify_files(root, tree, plan, manifest, position)
    require(inventory(root, database=database) == tree and inventory(seeds) == staged,
            "Tree changed during audit")
    return position, tree, staged


def exclusive(source, old, destination, new):
    libc = ctypes.CDLL(None, use_errno=True)
    if sys.platform == "darwin":
        rename, flag = libc.renameatx_np, 0x4  # RENAME_EXCL
    elif sys.platform == "linux":
        rename, flag = libc.renameat2, 1  # RENAME_NOREPLACE
    else:
        raise ValueError("An atomic no-replace rename is required")
    rename.argtypes = [ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint]
    rename.restype = ctypes.c_int
    if rename(source, os.fsencode(old), destination, os.fsencode(new), flag):
        error = ctypes.get_errno()
        raise OSError(error, os.strerror(error), new)


@contextmanager
def endpoint(base, path, tree):
    name = PurePosixPath(path)
    with directory(base, name.parent) as parent:
        if name.parent != PurePosixPath("."):
            require(tree.get(str(name.parent)) == [os.fstat(parent).st_ino],
                    "Unexpected parent directory: " + str(name.parent))
        yield parent, name.name


def check_entry(parent, name, expected, database_path=None):
    info = os.stat(name, dir_fd=parent, follow_symlinks=False)
    if len(expected) == 1:
        require(stat.S_ISDIR(info.st_mode) and info.st_ino == expected[0],
                "Directory replaced: " + name)
        with directory(parent, name) as fd:
            require(not os.listdir(fd), "Directory must be empty: " + name)
    elif database_path is not None:
        require(name == DATABASE and regular(info, database_path, database=True) == expected,
                "DuckDB metadata changed: " + database_path)
    else:
        require(regular(info, name) == expected, "File changed: " + name)


def apply_step(root, seeds, tree, staged, step, journal, target):
    left = (seeds, step.old, staged) if step.kind == "seed" else (root, step.old, tree)
    right = root, step.new, tree
    if target < journal.position:
        left, right = right, left
    expected = left[2][left[1]]
    require(right[1] not in right[2], "Destination is occupied: " + right[1])
    with endpoint(*left) as (source, old), endpoint(*right) as (destination, new):
        check_entry(source, old, expected, left[1] if step == DATABASE_MOVE else None)
        journal.append("intent", target)
        check_entry(source, old, expected, left[1] if step == DATABASE_MOVE else None)
        exclusive(source, old, destination, new)
        os.fsync(source)
        os.fsync(destination)
        check_entry(destination, new, expected, right[1] if step == DATABASE_MOVE else None)
        journal.append("position", target)
    right[2][right[1]] = left[2].pop(left[1])


def report(label, plan):
    moved = plan.count
    pending = len(plan.pending)
    kept = len(plan.files) - moved - pending
    print(f"{label} | {len(plan.files)} files | {moved} mapped | {pending} pending | {kept} kept"
          f" | {len(plan.steps) - moved - 1} new directories | no deletions")


def migrate(args, parent, root, plan):
    with directory(parent, RECORDS) as state, directory(state, "seeds") as seeds:
        require(os.fstat(state).st_mode & 0o077 == 0 and identity(seeds)[0] == identity(root)[0],
                "Private local records on the same volume are required")
        data, log = load_manifest(state, root, args.root, plan)
        position, tree, staged = audit(root, seeds, plan, data, log)
        if args.action == "verify":
            require(log.pending is None, "Interrupted rename, resume or reverse first")
            require(position == (len(plan.steps) if args.layout == "new" else 0),
                    "The verified tree is not at the requested endpoint")
            dataset_dates(root, plan, data, tree, args.layout == "new")
            report("VERIFIED " + args.layout, plan)
            return 0
        if log.pending is not None:
            if position != log.position:
                step = plan.steps[min(position, log.position)]
                old_root, old_tree = (seeds, staged) if step.kind == "seed" else (root, tree)
                with endpoint(old_root, step.old, old_tree) as (source, _), \
                        endpoint(root, step.new, tree) as (destination, _):
                    os.fsync(source)
                    os.fsync(destination)
            log.append("position", position)

        forward = args.action == "forward"
        end = len(plan.steps) if forward else 0
        direction = 1 if forward else -1
        completed = 0
        while log.position != end:
            target = log.position + direction
            step = plan.steps[min(log.position, target)]
            apply_step(root, seeds, tree, staged, step, log, target)
            if step.kind == "file":
                completed += 1
                if completed == args.stop_after and log.position != end:
                    print(f"INTERRUPTED | {completed} files this run | position {log.position}")
                    return 3

        data, log = load_manifest(state, root, args.root, plan)
        require(log.position == end and log.pending is None, "Journal did not reach the endpoint")
        _, checked, _ = audit(root, seeds, plan, data, log)
        dataset_dates(root, plan, data, checked, forward, restore=True)
        report("VERIFIED " + ("new" if forward else "old"), plan)
        return 0


def run(args):
    path = args.root
    local(path)
    require(path == REHEARSAL_ROOT,
            "Only the second rehearsal clone is enabled. Live cutover is disabled.")
    if args.stop_after is not None:
        require(args.action in ("forward", "reverse") and args.stop_after > 0,
                "--stop-after requires a positive count and forward or reverse")
    require(args.layout is None or args.action == "verify", "--layout is for verify only")
    if args.layout is None:
        args.layout = "new"

    with absolute_directory(path.parent) as parent, directory(parent, path.name) as root:
        require(identity(parent)[0] == identity(root)[0], "Clone and journal must share a volume")
        fcntl.flock(root, fcntl.LOCK_EX | fcntl.LOCK_NB)
        plan = approved(checkpoint())
        if args.action in ("plan", "prepare"):
            tree = inventory(root)
            check_original(plan, tree)
            if args.action == "prepare":
                require(RECORDS not in os.listdir(parent), "Records already exist. Resume or reverse.")
                prepare(parent, root, path, plan, tree)
            report(args.action.upper(), plan)
            return 0
        return migrate(args, parent, root, plan)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("action", nargs="?", default="plan",
                        choices=("plan", "prepare", "forward", "reverse", "verify"))
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--stop-after", type=int, help="Interrupt after this many file moves")
    parser.add_argument("--layout", choices=("old", "new"), help="Expected endpoint for verify (new)")
    try:
        return run(parser.parse_args(argv))
    except (OSError, ValueError, KeyError, TypeError, csv.Error, AttributeError) as error:
        print("STOP | " + str(error), file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        print("INTERRUPTED | Check the journal before resuming or reversing", file=sys.stderr)
        return 130


if __name__ == "__main__":
    sys.exit(main())
