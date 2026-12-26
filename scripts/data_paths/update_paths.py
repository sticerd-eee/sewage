"""Preview source edits from a successful old-layout check, then replay with --apply.

Run from the checkout with --references references.tsv --mapping mapping_table.tsv
--evidence <fresh local directory>. Inspect operations.tsv, manual.tsv, and
excluded.tsv before repeating with --apply. Each indirect use still needs the
checker's resolved-path comparison, even if its binding was edited here.
"""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import os
import re
import stat
import sys
import tempfile
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path

from operation_review import READERS
from path_extractor import DYNAMIC
from path_rules import Layout, contains, relative, rows
from path_syntax import chunks


DOCUMENTS = ("README.md", "CONCEPTS.md", "docs/pipeline_documentation.md")
CATALOG = "scripts/config/lexis_nexis_geographic_sources.csv"
EXTENSIONS = {".r", ".rmd", ".qmd", ".py", ".do", ".ado", ".m", ".sql", ".sh"}
FORBIDDEN = {"data", "output", "dropbox", "cloudstorage", ".git", ".quarto", "_freeze",
             "_site", "site_libs", "__pycache__", "data_paths"}
FROZEN = ("temp", "processed/lexis_nexis", "raw/lexis_nexis", "processed/upstream_downstream",
          "processed/model_estimation", "processed/travel times", "processed/planar distances",
          "processed/r5r", "raw/model_estimation", "raw/travel_time_computation",
          "raw/trade_elasticity_estimation", "raw/beta_estimation")
RETIRED = READERS["approved"] | {"scripts/stata/load_house_panel.do"}
HELD = RETIRED | READERS["chapter"] | READERS["old_scripts"]
MANUAL = set().union(*(READERS[k] for k in ("legacy", "archive", "direction", "retired_panels")))
QUOTED = re.compile(r"""(['"])([^'"\\\r\n]+)\1""")
CALL = r"(?:here::here|here|file\.path|root_path|fs::path|os\.path\.join)"
CONSTANT_CALL = re.compile(CALL + r"\s*\(\s*@(?:\s*,\s*@)*\s*\)")
BASE = re.compile(r"(?:file\.path|fs::path|os\.path\.join)\s*\(\s*[\w.]+(?:\$[\w.]+)*\s*,\s*")
MARKDOWN = re.compile(r"\x60((?:data/)?(?:raw/|processed/|final/|cache/|duckdb)[^\x60\r\n]*)\x60")


def digest(payload):
    return hashlib.sha256(payload).hexdigest()


def local(root, path):
    path = root / path
    if not path.is_relative_to(root) or any(
        p.casefold() in FORBIDDEN or p == ".." for p in path.parts
    ):
        raise ValueError(f"Outside local scope: {path}")
    for part in [*reversed(path.parents), path]:
        if part.is_symlink():
            raise ValueError(f"Symlink in local path: {part}")
    return path


def regular(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1:
        raise ValueError(f"Expected a single local regular file: {path}")
    return path


def source(root, name):
    path = Path(name)
    if (path.as_posix() != name or path.is_absolute() or "\\" in name
            or name not in DOCUMENTS + (CATALOG,) and (
                not name.startswith(("scripts/", "book/", "tests/", "docs/reports/"))
                or path.suffix.lower() not in EXTENSIONS)):
        raise ValueError(f"Unexpected source: {name}")
    return local(root, path)


class Translation:
    translated = Layout.translated

    def __init__(self, path):
        self.mapping = {}
        origins, targets = set(), set()
        for row in rows(path, "old_path new_path unit"):
            old, new = relative(row["old_path"]), relative(row["new_path"])
            if (row["unit"] not in {"file", "folder"} or old.casefold() in origins
                    or new.casefold() in targets or "." in (old, new)
                    or not re.fullmatch(r"[\w ./=-]+", new)
                    or old != new and any(contains(p, v) or contains(v, p)
                                          for p in FROZEN for v in (old, new))):
                raise ValueError("Unsafe mapping for " + old)
            origins.add(old.casefold())
            targets.add(new.casefold())
            self.mapping[old] = new
        if not origins or any(old != new and new.casefold() in origins
                              for old, new in self.mapping.items()):
            raise ValueError("Empty or colliding mapping")


@dataclass(frozen=True)
class Edit:
    start: int
    stop: int
    replacement: str


def constant(expression, old, new, layout):
    """Match only a literal, a tree of constant joins, or one resolved directory and literals."""
    tokens = list(QUOTED.finditer(expression))
    if not tokens or "@" in expression:
        return None
    shape = QUOTED.sub("@", expression)
    base = BASE.match(shape)
    if base:
        shape = "file.path(" + shape[base.end():]
    while True:
        inner = CONSTANT_CALL.sub("@", shape)
        if inner == shape:
            break
        shape = inner
    if shape != "@":
        return None

    parts = [m[2] for m in tokens]
    value = "/".join(parts)
    slash = "/" if value.endswith("/") else ""
    if base and not value.startswith("data/"):
        suffix = "/" + value.removesuffix("/")
        if not old.endswith(suffix):
            return None
        parent = old[:-len(suffix)]
        if layout.translated(parent) != parent or not new.startswith(parent + "/"):
            return None
        target = new[len(parent) + 1:]
    elif value == "data/" + old + slash:
        target = "data/" + new
    else:
        return None

    pieces = target.split("/")
    if len(pieces) < len(parts):
        return None
    if all("/" not in p for p in parts) and len(parts) < len(pieces):
        token = tokens[-1]
        joiner = token[1] + ", " + token[1]
        if len(tokens) > 1:
            separator = expression[tokens[-2].end():token.start()]
            if re.fullmatch(r",[ \t]*", separator):
                joiner = token[1] + separator + token[1]
        pieces[len(parts)-1:] = [joiner.join(pieces[len(parts)-1:])]
    result, start = "", 0
    for i, token in enumerate(tokens):
        remaining = len(parts) - i - 1
        size = min(parts[i].count("/") + 1, len(pieces) - remaining)
        if not remaining:
            size = len(pieces)
        segment = "/".join(pieces[:size])
        pieces = pieces[size:]
        if not remaining:
            segment += slash
        result += expression[start:token.start(2)] + segment
        start = token.end(2)
    return result + expression[start:]


def occurrence(text, needle):
    at = text.find(needle)
    if needle and at >= 0 and text.find(needle, at + 1) == -1:
        return at
    return None


def candidate(ref, new, lines, offsets, layout):
    line, end = int(ref["line"]), int(ref["end"])
    expr, op, old = ref["expression"], ref["operation"], ref["path"]
    if not 1 <= line <= end <= len(lines) or digest(lines[line-1].encode()) != ref["fingerprint"]:
        return None, "stale location"
    start = offsets[line-1]
    span = "\n".join(lines[line-1:end])
    at = occurrence(span, expr)
    if at is None or "\n" in span[:at] or expr.count("\n") != end - line:
        return None, "ambiguous or stale expression"
    start += at
    if op in {"catalog", "comment", "markdown"}:
        if op == "catalog":
            fields = next(csv.reader([expr], strict=True))
            if ref["file"] != CATALOG or fields[1:2] != ["data/" + old]:
                return None, "check catalog field"
        if op == "comment" and not expr.lstrip().startswith(("#", "//", "%", "--", "*")):
            return None, "check document text"
        prefix = "" if op == "markdown" and not expr.startswith("data/") else "data/"
        value = prefix + old
        at = occurrence(expr, value)
        if at is None or at and (expr[at-1] in "/\\._-" or expr[at-1].isalnum()):
            return None, "check literal boundary"
        tail = expr[at+len(value):].removeprefix("/")
        if tail and tail[0] not in " \t\x60'\"),;]>":
            return None, "check literal suffix"
        return Edit(start + at, start + at + len(value), prefix + new), ""
    if op in {"text", "sql", "review", "override"} or ref["disposition"]:
        return None, "check reviewed or embedded use"
    replacement = constant(expr, old, new, layout)
    if replacement is None:
        reason = "verify binding" if re.fullmatch(r"[\w.$]+", expr) else "check computed path"
        return None, reason
    return Edit(start, start + len(expr), replacement), ""


def documentation(file, lines):
    for line, text in enumerate(lines, 1):
        for match in MARKDOWN.finditer(text):
            yield dict(file=file, line=str(line), end=str(line), role="documentation",
                       path=match[1].removeprefix("data/").rstrip("/"), operation="markdown",
                       expression=match[1], fingerprint=digest(text.encode()), disposition="")


def table(header, records):
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, delimiter="\t", lineterminator="\n")
    writer.writerow(header.split())
    writer.writerows(records)
    return buffer.getvalue().encode()


def preview(root, references, mapping):
    layout = Translation(mapping)
    by_file = defaultdict(list)
    columns = "file line end role path operation expression fingerprint disposition"
    for ref in rows(references, columns):
        by_file[ref["file"]].append(ref)
    if not by_file:
        raise ValueError("Empty reference table")
    for file in DOCUMENTS:
        if source(root, file).exists():
            by_file.setdefault(file, [])

    changes, operations, manual, excluded = {}, [], [], []
    inputs = [(str(p.relative_to(root)), digest(p.read_bytes())) for p in (references, mapping)]
    for file, refs in sorted(by_file.items()):
        path = source(root, file)
        if file in RETIRED and not path.exists():
            excluded.append((file, 0, "", "", "", "", "retired source", ""))
            continue
        payload = regular(path).read_bytes()
        source_digest = digest(payload)
        inputs.append((file, source_digest))
        raw = payload.decode()
        endings = re.findall(r"\r\n?|\n", raw)
        text = re.sub(r"\r\n?", "\n", raw)
        lines = text.split("\n")
        offsets = [0]
        for line in lines:
            offsets.append(offsets[-1] + len(line) + 1)
        if file in DOCUMENTS and not refs:
            refs.extend(documentation(file, lines))
        report = file.startswith("docs/reports/") and path.suffix.lower() in {".rmd", ".qmd"}
        bodies = chunks(lines) if report else {}
        proposals = {}
        for ref in refs:
            old, op, role = ref["path"], ref["operation"], ref["role"]
            if role in {"non_data", "fixture"}:
                continue
            line, end = int(ref["line"]), int(ref["end"])
            new = layout.translated(old)
            if new == old and not (old not in {".", "processed", "raw"} and any(
                contains(old, p) and p != target for p, target in layout.mapping.items()
            )):
                continue
            record = (file, line, role, op, old, new)
            reason = ""
            if file in HELD or role == "unsupported" or role == "historical" and op != "comment":
                reason = "held source or operation"
            elif (file.startswith("docs/reports/") and op == "comment" and
                  re.search(r"\(read \d{4}-\d{2}-\d{2}\)", ref["expression"])):
                reason = "dated source record"
            elif report and not any(1 <= line <= end <= len(lines) and
                                    body[line-1:end] == lines[line-1:end] for body in bodies.values()):
                reason = "past report prose or inline code"
            if reason:
                excluded.append((*record, reason, ref["expression"]))
                continue
            if file in MANUAL or any(p.lower() in {"_old", "archive", "_archive"} for p in path.parts):
                reason = "review active uses separately"
            elif new == old:
                reason = "directory with moved children"
            elif DYNAMIC.search(old) or relative(old) != old:
                reason = "check path pattern"
            else:
                edit, reason = candidate(ref, new, lines, offsets, layout)
                if edit:
                    proposals.setdefault(edit, (*record, ref["expression"]))
                    continue
            manual.append((*record, reason, ref["expression"]))

        edits = sorted(proposals, key=lambda e: (e.start, e.stop, e.replacement))
        for i, edit in enumerate(edits):
            if i and edit.start < edits[i-1].stop:
                raise ValueError("Overlapping edits in " + file)
            record = proposals[edit]
            operations.append((*record[:-1], edit.start, edit.stop, text[edit.start:edit.stop],
                               edit.replacement, source_digest))
        if edits:
            for edit in reversed(edits):
                text = text[:edit.start] + edit.replacement + text[edit.stop:]
            if text.count("\n") != len(endings):
                raise ValueError("Unexpected line count change in " + file)
            breaks = iter(endings)
            changes[file] = payload, re.sub("\n", lambda _: next(breaks), text).encode()

    header = "file line role operation old_path new_path "
    evidence = {
        "inputs.tsv": table("file sha256", inputs),
        "operations.tsv": table(header + "start stop before after source_sha256", operations),
        "manual.tsv": table(header + "reason expression", manual),
        "excluded.tsv": table(header + "reason expression", excluded),
    }
    print(f"{len(operations)} edits across {len(changes)} files | {len(manual)} manual uses | "
          f"{len(excluded)} exclusions")
    return changes, evidence


def apply(root, changes):
    for file, (before, after) in changes.items():
        path = regular(source(root, file))
        with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
            handle.write(after)
            os.fchmod(handle.fileno(), stat.S_IMODE(path.stat().st_mode))
        temporary = Path(handle.name)
        try:
            if regular(source(root, file)).read_bytes() != before:
                raise ValueError("Source changed during replay: " + file)
            os.replace(temporary, path)
        finally:
            temporary.unlink(missing_ok=True)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    for name in ("references", "mapping", "evidence"):
        parser.add_argument("--" + name, type=Path, required=True)
    parser.add_argument("--apply", action="store_true", help="Require an identical preview")
    args = parser.parse_args(argv)
    try:
        root = args.root.absolute()
        folder = local(root, args.evidence)
        if folder.relative_to(root).parts[:1] in {("scripts",), ("tests",), ("book",), ("docs",)}:
            raise ValueError("Keep evidence outside source folders")
        changes, evidence = preview(root, regular(local(root, args.references)),
                                    regular(local(root, args.mapping)))
        if args.apply:
            for name, payload in evidence.items():
                if regular(local(root, folder / name)).read_bytes() != payload:
                    raise ValueError("Preview differs: " + name)
            apply(root, changes)
            print("Applied preview. Review manual uses and rerun the static checker.")
        else:
            folder.mkdir(parents=True, mode=0o700)
            for name, payload in evidence.items():
                with (folder / name).open("xb") as handle:
                    handle.write(payload)
            print("Preview only. Inspect the evidence before using --apply.")
        return 0
    except (OSError, ValueError, csv.Error) as error:
        print("STOP | " + str(error), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
