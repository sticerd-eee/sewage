#!/usr/bin/env python3
"""Side-by-side comparison of a Beamer deck on Overleaf with a proposed version.

Commands: start, build, sync, write. The workflow is in SKILL.md next to this file.
"""
from __future__ import annotations

import argparse
import datetime as dt
import difflib
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
from dataclasses import dataclass, field
from itertools import zip_longest
from pathlib import Path

REPO = Path(__file__).resolve().parents[3]
REVIEWS = REPO / "temp" / "slide_comparison"
OVERLEAF = Path(
    os.environ.get(
        "SEWAGE_OVERLEAF",
        Path.home() / "Library/CloudStorage/Dropbox/Apps/Overleaf/Sewage in Our Waters",
    )
)
DOWNLOADS = Path.home() / "Downloads"
TEXBIN = "/Library/TeX/texbin"
DEFAULT_DECK = "slides/short_pres.tex"
JUNK = (
    ".aux", ".nav", ".snm", ".toc", ".out", ".vrb", ".bbl", ".bcf", ".blg", ".run.xml",
    ".fls", ".fdb_latexmk", ".log", ".synctex.gz", ".scm", ".stamp",
)
SKIP_NAMES = {".DS_Store", ".claude", ".git"}
TEXT_SUFFIXES = {".tex", ".sty", ".bib", ".cls", ".txt", ".csv"}

INJECT = (
    "\\newwrite\\scmout\\immediate\\openout\\scmout=\\jobname.scm\n"
    "\\newcommand{\\scmmark}[1]{\\immediate\\write\\scmout{#1:\\the\\value{page}:\\the\\value{framenumber}}}\n"
    "\\DeclareRobustCommand{\\scmchg}[1]{\\texorpdfstring{\\textcolor{red}{#1}}{#1}}\n"
    "\\newcommand{\\scmupd}{\\texorpdfstring{ \\mbox{\\textcolor{red}{[updated]}}}{}}\n"
    "\\newcommand{\\scmnew}{\\texorpdfstring{ \\mbox{\\textcolor{red}{[new]}}}{}}\n"
)


def die(message, code=1):
    print(message, file=sys.stderr)
    sys.exit(code)


def sha(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def slug(text):
    return re.sub(r"[^a-z0-9]+", "_", text.lower()).strip("_")


def rel_files(root):
    return sorted(
        p.relative_to(root).as_posix()
        for p in Path(root).rglob("*")
        if p.is_file() and p.name not in SKIP_NAMES and not p.name.endswith(JUNK)
    )


def digest(root):
    h = hashlib.sha256()
    for rel in rel_files(root):
        h.update(rel.encode() + b"\0" + sha(Path(root) / rel).encode())
    return h.hexdigest()


def copy_file(src, dst):
    dst.parent.mkdir(parents=True, exist_ok=True)
    shutil.copy2(src, dst)


# --- LaTeX source -----------------------------------------------------------

TOKEN = re.compile(
    r"(?P<comment>%[^\n]*\n?)"
    r"|(?P<cs>\\[A-Za-z@]+\*?|\\.)"
    r"|(?P<lb>\{)|(?P<rb>\})|(?P<lsq>\[)|(?P<rsq>\])"
    r"|(?P<math>\$\$?)"
    r"|(?P<ovl><[0-9,\-+ ]+>)"
    r"|(?P<special>[&~_^#])"
    r"|(?P<ws>\s+)"
    r"|(?P<word>[A-Za-z0-9]+(?:[-'.][A-Za-z0-9]+)*)"
    r"|(?P<punct>[^\\{}\[\]$&~_^#%\sA-Za-z0-9])"
    r"|(?P<other>.)",
    re.S,
)

TEXT_ARG_ENVS = {"frame", "block", "alertblock", "exampleblock"}
MATH_ENVS = {
    "equation", "equation*", "align", "align*", "aligned", "gather", "gather*", "multline",
    "multline*", "eqnarray", "eqnarray*", "displaymath", "math", "split", "alignat",
    "alignat*", "flalign", "flalign*", "cases", "array", "matrix", "pmatrix", "bmatrix",
}
NOCOLOUR_ENVS = {
    "tikzpicture", "tabular", "tabular*", "tabularx", "tblr", "longtblr", "talltblr",
    "verbatim", "lstlisting", "minted", "axis", "pgfpicture", "scope", "thebibliography",
}
TEXT_IN_MATH = {
    "\\text", "\\textnormal", "\\textrm", "\\textbf", "\\textit", "\\textsf", "\\texttt",
    "\\mbox", "\\hbox", "\\intertext",
}
TEXT_CMDS = TEXT_IN_MATH | {
    "\\emph", "\\underline", "\\textsc", "\\alert", "\\structure", "\\item", "\\footnote",
    "\\caption", "\\frametitle", "\\framesubtitle", "\\section", "\\subsection",
    "\\textsuperscript", "\\textsubscript", "\\enquote", "\\uline",
}
WRAP_WHOLE = {
    "\\num", "\\qty", "\\SI", "\\si", "\\numrange", "\\qtyrange", "\\ang", "\\unit", "\\numlist",
}
NEVER_ARGS = {
    "\\hyperlink": {1}, "\\hyperref": set(), "\\href": {1}, "\\hypertarget": {1},
    "\\textcolor": {1}, "\\colorbox": {1}, "\\fcolorbox": {1, 2},
    "\\resizebox": {1, 2}, "\\scalebox": {1}, "\\raisebox": {1}, "\\parbox": {1},
    "\\makebox": set(), "\\multicolumn": {1, 2}, "\\multirow": {1, 2},
    "\\texorpdfstring": {2},
}
NEVER = re.compile(
    r"input|include|cite|ref$|label$|space$|length|counter|tikz|pgf|color$|font|bibliography"
    r"|phantom|^\\(the|if|new|renew|provide|def|let|set|use|url|note|node|draw|path|fill"
    r"|coordinate|againframe|column|rowcolor|cellcolor|symbol|char|rule|insert)"
)
LENGTH = re.compile(r"^\s*-?[\d.]+\s*(pt|em|ex|cm|mm|in|bp|sp|\\[A-Za-z]+)?\s*$")
IDENT = re.compile(r"^[A-Za-z0-9:_\-.!]+$")
FILE_CMDS = {
    "\\input", "\\include", "\\includegraphics", "\\includestandalone", "\\subfile",
    "\\lstinputlisting", "\\pgfimage", "\\includesvg",
}
CALL = re.compile(r"(\\[A-Za-z@]+)\*?((?:\s*\[[^\[\]]*\])*)((?:\s*\{[^{}]*\})+)")
MACRO_DEF = re.compile(
    r"\\(?:(?:re)?newcommand|providecommand|DeclareRobustCommand)\*?\s*\{?\s*(\\[A-Za-z@]+)\s*\}?"
    r"\s*(?:\[(\d)\])?\s*(\[[^\]]*\])?\s*\{"
)


def tokenize(text):
    return [(m.lastgroup, m.group()) for m in TOKEN.finditer(text)]


def strip_comments(text):
    return "".join(t for kind, t in tokenize(text) if kind != "comment")


def plain(text):
    text = re.sub(r"\\[A-Za-z@]+\*?|[{}$~]", " ", text)
    return re.sub(r"\s+", " ", text).strip()


def close_brace(text, pos):
    depth, i = 0, pos
    while i < len(text):
        c = text[i]
        if c == "\\":
            i += 2
            continue
        if c == "%":
            j = text.find("\n", i)
            i = len(text) if j < 0 else j + 1
            continue
        if c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
            if depth == 0:
                return i
        i += 1
    return len(text) - 1


def close_bracket(text, pos):
    depth, i = 0, pos + 1
    while i < len(text):
        c = text[i]
        if c == "\\":
            i += 2
            continue
        if c == "{":
            depth += 1
        elif c == "}":
            depth -= 1
        elif c == "]" and depth == 0:
            return i
        i += 1
    return len(text) - 1


def arg_ok(cmd, argno, env, macros):
    if cmd == "\\begin":
        return argno >= 2 and env in TEXT_ARG_ENVS
    if cmd == "\\end":
        return False
    if cmd in macros:
        mac = macros[cmd]
        return mac["param_ok"].get(argno + (1 if mac["opt"] else 0), True)
    if cmd in NEVER_ARGS:
        return argno not in NEVER_ARGS[cmd]
    if cmd in TEXT_CMDS:
        return True
    return not NEVER.search(cmd.rstrip("*"))


def scan(toks, macros):
    """Per token: can it take colour, is its context text, is it invisible (comment or note)."""
    n = len(toks)
    ok, ctxs, ignored = [False] * n, [False] * n, [False] * n
    stack, envs, dollars, wraps, first_args = [], [], [], {}, {}
    pending, math, nocol = None, 0, 0
    for i, (kind, text) in enumerate(toks):
        ctx = math == 0 and nocol == 0 and all(f["ok"] for f in stack)
        ctxs[i] = ctx
        ignored[i] = kind == "comment" or any(f.get("note") for f in stack)
        if kind in ("comment", "ws", "ovl"):
            continue
        if kind == "cs":
            if text in ("\\(", "\\["):
                math, pending = math + 1, None
            elif text in ("\\)", "\\]"):
                math, pending = max(0, math - 1), None
            elif text == "\\\\" or text[1:].rstrip("*").replace("@", "a").isalpha():
                pending = [text, 0, i, None]
            else:
                pending = None
        elif kind == "lsq":
            if pending and (pending[1] == 0 or pending[0] == "\\begin"):
                stack.append({"kind": "opt", "ok": False, "restore": pending})
            pending = None
        elif kind == "rsq":
            if stack and stack[-1]["kind"] == "opt":
                pending = stack.pop()["restore"]
        elif kind == "lb":
            if pending:
                cmd, argno, cs_idx, env = pending
                argno += 1
                frame = {
                    "kind": "arg", "start": i, "cmd": cmd, "argno": argno, "cs": cs_idx,
                    "restore": [cmd, argno, cs_idx, env],
                    "ok": arg_ok(cmd, argno, env, macros) and cmd not in WRAP_WHOLE,
                }
                if cmd == "\\note":
                    frame["note"] = True
                    for j in range(cs_idx, i + 1):
                        ignored[j] = True
                if cmd in TEXT_IN_MATH:
                    frame["math"], math = math, 0
                stack.append(frame)
                pending = None
            else:
                stack.append({"kind": "group", "ok": True})
        elif kind == "rb":
            if not stack or stack[-1]["kind"] == "opt":
                continue
            frame, pending = stack.pop(), None
            if frame["kind"] != "arg":
                continue
            if "math" in frame:
                math = frame["math"]
            cmd, argno = frame["cmd"], frame["argno"]
            content = "".join(t for _, t in toks[frame["start"] + 1:i])
            if cmd in WRAP_WHOLE:
                wraps[frame["cs"]] = i
            if cmd in ("\\begin", "\\end") and argno == 1:
                name = content.strip()
                if cmd == "\\begin":
                    envs.append(name)
                    math += name in MATH_ENVS
                    nocol += name in NOCOLOUR_ENVS
                    pending = ["\\begin", 1, frame["cs"], name]
                elif name in envs:
                    while envs:
                        closed = envs.pop()
                        math -= closed in MATH_ENVS
                        nocol -= closed in NOCOLOUR_ENVS
                        if closed == name:
                            break
                continue
            pending = frame["restore"]
            known = cmd in macros or cmd in TEXT_CMDS
            if frame["ok"] and not known and LENGTH.match(content):
                for j in range(frame["start"], i + 1):
                    ok[j] = False
            if argno == 1:
                first_args[frame["cs"]] = (frame["start"], i, content)
            elif argno == 2 and not known and cmd not in NEVER_ARGS:
                start, end, first = first_args.get(frame["cs"], (0, -1, ""))
                if IDENT.match(first):
                    for j in range(start, end + 1):
                        ok[j] = False
        elif kind == "math":
            depth = len(stack)
            if dollars and dollars[-1] == depth:
                dollars.pop()
                math -= 1
            else:
                dollars.append(depth)
                math += 1
            pending = None
        else:
            pending = None
            ok[i] = ctx and kind in ("word", "punct")
    return ok, ctxs, ignored, wraps


def parse_macros(preamble):
    preamble = strip_comments(preamble)
    macros = {}
    for m in MACRO_DEF.finditer(preamble):
        start = m.end() - 1
        body = preamble[start + 1:close_brace(preamble, start)]
        templates = [
            t for t in re.findall(
                r"\\(?:input|include|includegraphics)\*?(?:\s*\[[^\]]*\])*\s*\{([^{}]*)\}", body
            ) if "#" in t
        ]
        macros[m.group(1)] = {
            "opt": bool(m.group(3)), "body": body, "templates": templates, "param_ok": {},
        }
    for _ in range(2):
        for mac in macros.values():
            toks = tokenize(mac["body"])
            _, ctxs, _, _ = scan(toks, macros)
            seen = {}
            for i in range(len(toks) - 1):
                nxt = toks[i + 1][1]
                if toks[i][1] == "#" and nxt[:1].isdigit():
                    k = int(nxt[0])
                    seen[k] = seen.get(k, True) and ctxs[i]
            mac["param_ok"] = seen
    return macros


@dataclass
class Frame:
    idx: int
    start: int
    end: int
    src: str
    options: str = ""
    label: str = ""
    title: str = ""
    section: str = ""
    subsection: str = ""
    appendix: bool = False
    key: str = ""
    pages: list = field(default_factory=list)
    span: tuple = ()
    number: str = ""


@dataclass
class Deck:
    tex: str
    doc_start: int
    frames: list
    macros: dict


HEAD = re.compile(r"\\begin\{frame\}\s*(?:<[^>\n]*>)?[ \t]*")
GAP = re.compile(r"[ \t]*\n?[ \t]*")


def frame_header(src):
    """Options text and the (start, end) of the title's content, if the frame has a title."""
    pos, options = HEAD.match(src).end(), ""
    if src[pos:pos + 1] == "[":
        end = close_bracket(src, pos)
        options, pos = src[pos + 1:end], end + 1
    pos = GAP.match(src, pos).end()
    if src[pos:pos + 1] == "{":
        return options, (pos + 1, close_brace(src, pos))
    m = re.search(r"\\frametitle\s*(?:<[^>\n]*>)?\s*(?:\[[^\]]*\])?\s*\{", src)
    if m:
        return options, (m.end(), close_brace(src, m.end() - 1))
    return options, None


def group_after(tex, pos):
    pos = GAP.match(tex, pos).end()
    if tex[pos:pos + 1] == "[":
        pos = GAP.match(tex, close_bracket(tex, pos) + 1).end()
    if tex[pos:pos + 1] != "{":
        return ""
    return tex[pos + 1:close_brace(tex, pos)]


def parse_deck(tex):
    toks = list(TOKEN.finditer(tex))
    kinds = [m.lastgroup for m in toks]
    texts = [m.group() for m in toks]

    def env_name(i):
        if i + 3 < len(toks) and kinds[i + 1] == "lb" and kinds[i + 3] == "rb":
            return texts[i + 2]
        return ""

    frames, doc_start, start, in_comment = [], None, None, False
    section = subsection = ""
    appendix, context, titles = False, None, {}
    for i, text in enumerate(texts):
        if kinds[i] != "cs":
            continue
        if text in ("\\begin", "\\end"):
            name = env_name(i)
            if name == "comment":
                in_comment = text == "\\begin"
            elif in_comment:
                continue
            elif name == "document" and text == "\\begin":
                doc_start = toks[i].start()
            elif name == "frame" and doc_start is not None:
                if text == "\\begin":
                    start, context = toks[i].start(), (section, subsection, appendix)
                elif start is not None:
                    end = toks[i + 3].end()
                    src = tex[start:end]
                    options, span = frame_header(src)
                    title = src[span[0]:span[1]] if span else ""
                    title = plain(title.split("\\hfill")[0])
                    label = re.search(r"label\s*=\s*([^,\]\s]+)", options)
                    label = label.group(1) if label else ""
                    base = "L:" + label if label else "T:" + title.lower()
                    titles[base] = titles.get(base, 0) + 1
                    frames.append(Frame(
                        len(frames), start, end, src, options, label, title,
                        context[0], context[1], context[2], f"{base}#{titles[base]}",
                    ))
                    start = None
        elif in_comment or doc_start is None or start is not None:
            continue
        elif text == "\\appendix":
            appendix = True
        elif text.rstrip("*") == "\\section":
            section, subsection = plain(group_after(tex, toks[i].end())), ""
        elif text.rstrip("*") == "\\subsection":
            subsection = plain(group_after(tex, toks[i].end()))
    if doc_start is None:
        die("No \\begin{document} found in the deck.")
    return Deck(tex, doc_start, frames, parse_macros(tex[:doc_start]))


def compose(deck, bodies):
    """Deck source with the marker macros, and each frame replaced by its entry in bodies."""
    out, pos, spans = [], 0, {}
    lines = 0

    def emit(text):
        nonlocal lines
        out.append(text)
        lines += text.count("\n")

    emit(deck.tex[:deck.doc_start])
    emit(INJECT)
    pos = deck.doc_start
    for fr in deck.frames:
        emit(deck.tex[pos:fr.start])
        body = bodies.get(fr.idx, fr.src)
        first = lines + 1
        emit(body[:-len("\\end{frame}")] + "\\scmmark{%d}\n\\end{frame}" % fr.idx)
        spans[fr.idx] = (first, lines + 1)
        pos = fr.end
    emit(deck.tex[pos:])
    return "".join(out), spans


# --- Comparing frames -------------------------------------------------------

def mark_frame(old_src, new_src, macros):
    """Whether the visible source changed, and the new source with changed words coloured."""
    if old_src == new_src:
        return False, new_src
    old, new = tokenize(old_src), tokenize(new_src)
    _, _, old_ignored, _ = scan(old, macros)
    new_ok, new_ctx, new_ignored, wraps = scan(new, macros)
    oi = [i for i, (kind, _) in enumerate(old) if kind not in ("comment", "ws")]
    ni = [i for i, (kind, _) in enumerate(new) if kind not in ("comment", "ws")]
    matcher = difflib.SequenceMatcher(
        None, [old[i][1] for i in oi], [new[i][1] for i in ni], autojunk=False
    )
    old_changed, new_changed = set(), set()
    for tag, i1, i2, j1, j2 in matcher.get_opcodes():
        if tag != "equal":
            old_changed.update(oi[i1:i2])
            new_changed.update(ni[j1:j2])
    if all(old_ignored[i] for i in old_changed) and all(new_ignored[j] for j in new_changed):
        return False, new_src

    marks, j, n = {}, 0, len(new)
    while j < n:
        if j in new_changed and new_ok[j]:
            end, k = j, j + 1
            while k < n:
                kind, text = new[k]
                if kind == "ws" and text.count("\n") < 2:
                    k += 1
                elif k in new_changed and new_ok[k]:
                    end, k = k, k + 1
                else:
                    break
            marks[j] = end
            j = end + 1
        else:
            j += 1
    for cs_idx, end in wraps.items():
        if new_ctx[cs_idx] and not new_ignored[cs_idx] and new_changed & set(range(cs_idx, end + 1)):
            marks[cs_idx] = end
    ends = set(marks.values())
    out = []
    for i, (_, text) in enumerate(new):
        if i in marks:
            out.append("\\scmchg{")
        out.append(text)
        if i in ends:
            out.append("}")
    return True, "".join(out)


def add_tag(src, macro):
    _, span = frame_header(src)
    if span is None:
        return src
    title = src[span[0]:span[1]]
    k = title.find("\\hfill")
    title = title[:k].rstrip() + macro + title[k:] if k >= 0 else title.rstrip() + macro
    return src[:span[0]] + title + src[span[1]:]


def file_templates(src, macros):
    found = []
    for m in CALL.finditer(strip_comments(src)):
        cmd, args = m.group(1), re.findall(r"\{([^{}]*)\}", m.group(3))
        if cmd in FILE_CMDS:
            found.append(args[0])
        elif cmd in macros:
            mac = macros[cmd]
            for template in mac["templates"]:
                def fill(p):
                    j = int(p.group(1)) - 1 - (1 if mac["opt"] else 0)
                    return args[j] if 0 <= j < len(args) else ""
                found.append(re.sub(r"#(\d)", fill, template))
    return found


def resolve(template, files):
    target = re.sub(r"^(\./|\.\./)+", "", template.strip())
    if not target:
        return []
    hits = []
    for rel in files:
        stem = rel.rsplit(".", 1)[0] if "." in rel.rsplit("/", 1)[-1] else rel
        if any(c == target or c.endswith("/" + target) for c in (rel, stem)):
            hits.append(rel)
    return hits


def frame_files(src, files, root, macros, depth=0):
    deps = set()
    for template in file_templates(src, macros):
        for rel in resolve(template, files):
            if rel in deps:
                continue
            deps.add(rel)
            if rel.endswith(".tex") and depth < 3:
                text = (Path(root) / rel).read_text(errors="replace")
                deps |= frame_files(text, files, root, macros, depth + 1)
    return deps


@dataclass
class Pair:
    old: Frame = None
    new: Frame = None
    text: bool = False
    files: list = field(default_factory=list)
    marked: str = ""
    moved: bool = False

    @property
    def changed(self):
        return self.old is None or self.new is None or self.text or bool(self.files)


def similar(a, b):
    return difflib.SequenceMatcher(None, strip_comments(a.src), strip_comments(b.src)).ratio() >= 0.6


def align(old, new):
    matcher = difflib.SequenceMatcher(None, [f.key for f in old], [f.key for f in new], autojunk=False)
    pairs = []
    for tag, i1, i2, j1, j2 in matcher.get_opcodes():
        if tag == "equal":
            pairs += [Pair(old[i1 + k], new[j1 + k]) for k in range(i2 - i1)]
            continue
        p = i1
        for nf in new[j1:j2]:
            hit = next((i for i in range(p, i2) if similar(old[i], nf)), None)
            if hit is None:
                pairs.append(Pair(None, nf))
            else:
                pairs += [Pair(old[i], None) for i in range(p, hit)]
                pairs.append(Pair(old[hit], nf))
                p = hit + 1
        pairs += [Pair(old[i], None) for i in range(p, i2)]
    removed = {p.old.key: p for p in pairs if p.new is None and p.old.label}
    twins = []
    for p in pairs:
        if p.old is None and p.new.key in removed:
            twin = removed.pop(p.new.key)
            p.old, p.moved = twin.old, True
            twins.append(id(twin))
    return [p for p in pairs if id(p) not in twins]


def analyse(old_deck, new_deck, base_dir, new_dir):
    pairs = align(old_deck.frames, new_deck.frames)
    base_files, new_files = set(rel_files(base_dir)), set(rel_files(new_dir))

    def differs(rel):
        a, b = Path(base_dir) / rel, Path(new_dir) / rel
        return not (a.is_file() and b.is_file() and a.read_bytes() == b.read_bytes())

    for p in pairs:
        if p.old is None or p.new is None:
            continue
        p.text, p.marked = mark_frame(p.old.src, p.new.src, new_deck.macros)
        if "fragile" in p.new.options:
            p.marked = p.new.src
        deps = frame_files(p.old.src, base_files, base_dir, old_deck.macros)
        deps |= frame_files(p.new.src, new_files, new_dir, new_deck.macros)
        p.files = sorted(rel for rel in deps if differs(rel))
    return pairs


# --- Building PDFs ----------------------------------------------------------

def latexmk(root, deck):
    cwd = (Path(root) / deck).parent
    env = dict(os.environ, max_print_line="5000")
    env["PATH"] = f"{TEXBIN}:{env.get('PATH', '')}"
    subprocess.run(
        ["latexmk", "-pdf", "-f", "-interaction=nonstopmode", "-file-line-error", "-recorder",
         Path(deck).name],
        cwd=cwd, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=1800,
    )
    stem = (Path(root) / deck).with_suffix("")
    pdf, log = stem.with_suffix(".pdf"), stem.with_suffix(".log")
    return (pdf if pdf.exists() else None), (log.read_text(errors="replace") if log.exists() else "")


FLOAT_LINE = re.compile(
    r"^\s*\\(?:begin|end)\{table\*?\}(?:\[[^\]]*\])?\s*$"
    r"|^\s*\\(?:caption|label)\{.*\}\s*$|^\s*\\centering\s*$"
)


def strip_float_wrappers(root, deck):
    """A table float cannot sit inside \\resizebox. Build copies drop the float wrapper."""
    changed = False
    for path in Path(root).rglob("*.tex"):
        if path == Path(root) / deck:
            continue
        text = path.read_text(errors="replace")
        if "\\begin{table}" in text:
            path.write_text("\n".join(l for l in text.split("\n") if not FLOAT_LINE.match(l)))
            changed = True
    return changed


def compile_deck(root, deck):
    pdf, log = latexmk(root, deck)
    if (pdf is None or "Not allowed in LR mode" in log) and strip_float_wrappers(root, deck):
        pdf, log = latexmk(root, deck)
    return pdf, log


def first_errors(log):
    lines = re.findall(r"^(?:!.*|\S+\.tex:\d+: .*)$", log, re.M)
    fatal = [l for l in lines if re.search(r"not found|Emergency stop|Fatal error|File ended", l)]
    return "\n".join("  " + line for line in (fatal + [l for l in lines if l not in fatal])[:6])


def deck_error_lines(log, deck):
    name = re.escape(Path(deck).name)
    return [int(n) for n in re.findall(rf"^(?:\./)?{name}:(\d+): ", log, re.M)]


def pdf_info(pdf):
    out = subprocess.run(["pdfinfo", str(pdf)], capture_output=True, text=True).stdout
    size = re.search(r"Page size:\s+([\d.]+) x ([\d.]+)", out)
    return int(re.search(r"Pages:\s+(\d+)", out).group(1)), float(size.group(2)) / float(size.group(1))


def read_inputs(root, deck):
    """Project files the deck read when it was last compiled in root."""
    root = Path(root)
    cwd, resolved = (root / deck).parent, root.resolve()
    stem = (root / deck).with_suffix("")
    read, written, pwd = set(), set(), cwd
    for line in stem.with_suffix(".fls").read_text(errors="replace").splitlines():
        kind, _, name = line.partition(" ")
        if kind == "PWD":
            pwd = Path(name)
        elif kind in ("INPUT", "OUTPUT"):
            path = Path(name) if os.path.isabs(name) else pwd / name
            try:
                rel = path.resolve().relative_to(resolved).as_posix()
            except ValueError:
                continue
            (read if kind == "INPUT" else written).add(rel)
    rels = {r for r in read - written if not r.endswith(JUNK) and (root / r).is_file()}
    bcf = stem.with_suffix(".bcf")
    if bcf.exists():
        for name in re.findall(r"<bcf:datasource[^>]*>([^<]+)</bcf:datasource>", bcf.read_text(errors="replace")):
            for candidate in (cwd / name, root / name):
                if candidate.is_file():
                    rels.add(candidate.resolve().relative_to(resolved).as_posix())
                    break
    return rels


def build_copy(rdir, name, source, deck, tex=None):
    """Compile a throwaway copy of source, reusing the last build when nothing changed."""
    dst = rdir / "build" / name
    stamp = hashlib.sha256((digest(source) + (tex or "")).encode()).hexdigest()
    stem = (dst / deck).with_suffix("")
    if (dst / ".stamp").exists() and (dst / ".stamp").read_text() == stamp and stem.with_suffix(".pdf").exists():
        return dst, stem.with_suffix(".pdf"), stem.with_suffix(".log").read_text(errors="replace")
    if dst.exists():
        shutil.rmtree(dst)
    shutil.copytree(source, dst)
    if tex is not None:
        (dst / deck).write_text(tex)
    pdf, log = compile_deck(dst, deck)
    if pdf is not None:
        (dst / ".stamp").write_text(stamp)
    return dst, pdf, log


NAV = re.compile(r"\\beamer@framepages\s*\{(\d+)\}\{(\d+)\}")


def assign_pages(frames, dst, deck):
    stem = (dst / deck).with_suffix("")
    firsts, numbers = {}, {}
    scm = stem.with_suffix(".scm")
    for line in scm.read_text().splitlines() if scm.exists() else []:
        idx, page, number = (line.split(":") + ["", ""])[:3]
        if idx.isdigit() and page.isdigit() and int(page) < firsts.get(int(idx), 10 ** 9):
            firsts[int(idx)], numbers[int(idx)] = int(page), number
    nav = stem.with_suffix(".nav")
    ranges = [(int(a), int(b)) for a, b in NAV.findall(nav.read_text(errors="replace"))] if nav.exists() else []
    order = sorted(firsts.values())
    for fr in frames:
        page = firsts.get(fr.idx)
        if page is None:
            fr.pages, fr.span = [], ()
            continue
        fr.number = numbers.get(fr.idx, "")
        fr.span = next(((a, b) for a, b in ranges if a <= page <= b), (page, page))
        fr.pages = [fr.span[1]]
        if "allowframebreaks" in fr.options:
            nxt = min((q for q in order if q > page), default=10 ** 9)
            fr.pages = [b for a, b in ranges if page <= a < nxt] or fr.pages
            fr.span = (page, fr.pages[-1])


def build_review(rdir, name, vdir, deck, new_deck, pairs, clean_pages, clean_errors):
    """Compile the review copy, dropping colour from any frame it breaks."""
    candidates = {p.new.idx for p in pairs if p.new and p.old and p.text and p.marked != p.new.src}

    def attempt(coloured, tagged=True):
        bodies = {}
        for p in pairs:
            if p.new is None or not p.changed:
                continue
            src = p.marked if p.new.idx in coloured else p.new.src
            if tagged:
                src = add_tag(src, "\\scmnew" if p.old is None else "\\scmupd")
            bodies[p.new.idx] = src
        tex, spans = compose(new_deck, bodies)
        dst, pdf, log = build_copy(rdir, name, vdir, deck, tex)
        errors = deck_error_lines(log, deck)
        ok = pdf is not None and pdf_info(pdf)[0] == clean_pages and len(errors) <= clean_errors
        blamed = {i for i in coloured for line in errors if spans[i][0] <= line <= spans[i][1]}
        return ok, blamed, dst, pdf

    budget = [10]

    def sound(group, keep):
        """The part of group that compiles in colour alongside keep."""
        if not group or budget[0] <= 0:
            return set()
        budget[0] -= 1
        if attempt(keep | group)[0]:
            return group
        if len(group) == 1:
            return set()
        ordered = sorted(group)
        left = sound(set(ordered[:len(ordered) // 2]), keep)
        return left | sound(set(ordered[len(ordered) // 2:]), keep | left)

    coloured = set(candidates)
    ok, blamed, dst, pdf = attempt(coloured)
    for _ in range(3):
        if ok or not blamed:
            break
        coloured -= blamed
        ok, blamed, dst, pdf = attempt(coloured)
    if not ok and coloured:
        ordered = sorted(coloured)
        left = sound(set(ordered[:len(ordered) // 2]), set())
        coloured = left | sound(set(ordered[len(ordered) // 2:]), left)
        ok, _, dst, pdf = attempt(coloured)
    if ok:
        return dst, pdf, candidates - coloured, True
    ok, _, dst, pdf = attempt(set(), tagged=False)
    if ok:
        return dst, pdf, candidates, False
    die(f"The review copy of {name} does not compile to the same pages as the proposed deck. "
        f"See {rdir / 'build' / name}.")


# --- Choosing frames --------------------------------------------------------

def parse_pages(spec):
    pages = set()
    for part in filter(None, (s.strip() for s in spec.split(","))):
        a, _, b = part.partition("-")
        pages.update(range(int(a), int(b or a) + 1))
    return pages


def select(frames, parts, titles, pages):
    """Frames in the named part, with the appendix frames reached through its links."""
    seeds = {
        f.idx for f in frames
        if any(p in f.section.lower() or p in f.subsection.lower() for p in parts)
    }
    by_label = {f.label: f.idx for f in frames if f.label}
    links = {}
    chosen, size = set(seeds), -1
    while len(chosen) != size:
        size = len(chosen)
        for i in sorted(chosen):
            if i not in links:
                targets = re.findall(r"\{([^{}\s]+)\}", strip_comments(frames[i].src))
                links[i] = {by_label[x] for x in targets if x in by_label}
            chosen |= {j for j in links[i] if frames[j].appendix}
            j = i + 1
            while frames[i].appendix and j < len(frames) and frames[j].appendix and not frames[j].label:
                chosen.add(j)
                j += 1
    chosen |= {f.idx for f in frames if any(t in f.title.lower() for t in titles)}
    chosen |= {f.idx for f in frames if f.span and pages & set(range(f.span[0], f.span[1] + 1))}
    return chosen


def write_sbs(path, columns, rows, aspect):
    """columns: (heading, pdf path relative to the build folder). rows: one page or text per column."""
    width, gap, margin = 13.2, 0.35, 0.3
    height = width * aspect
    paper_w = len(columns) * width + (len(columns) - 1) * gap + 2 * margin + 0.3
    paper_h = height + 1.0 + 2 * margin
    lines = [
        "\\documentclass{article}",
        f"\\usepackage[paperwidth={paper_w:.2f}cm,paperheight={paper_h:.2f}cm,margin={margin}cm]{{geometry}}",
        "\\usepackage{graphicx,xcolor}\\usepackage[T1]{fontenc}\\usepackage{lmodern}",
        "\\renewcommand{\\familydefault}{\\sfdefault}\\parindent0pt\\pagestyle{empty}\\fboxsep0pt",
        "\\begin{document}",
    ]
    heads = f"\\hspace{{{gap}cm}}".join(
        f"\\makebox[{width}cm]{{\\large\\textbf{{{heading}}}}}" for heading, _ in columns
    )
    for row in rows:
        panels = []
        for (_, pdf), cell in zip(columns, row):
            if isinstance(cell, int):
                panels.append(f"\\fbox{{\\includegraphics[page={cell},width={width}cm]{{{pdf}}}}}")
            else:
                panels.append(
                    f"\\fbox{{\\parbox[b][{height:.3f}cm][c]{{{width}cm}}"
                    f"{{\\centering\\large\\color{{gray}}{cell}}}}}"
                )
        lines.append(
            "\\noindent" + heads + "\\par\\vspace{0.2cm}\\noindent"
            + f"\\hspace{{{gap}cm}}".join(panels) + "\\newpage"
        )
    lines.append("\\end{document}")
    path.write_text("\n".join(lines))
    env = dict(os.environ)
    env["PATH"] = f"{TEXBIN}:{env.get('PATH', '')}"
    subprocess.run(
        ["pdflatex", "-interaction=nonstopmode", path.name], cwd=path.parent, env=env,
        stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=900,
    )
    return path.with_suffix(".pdf")


# --- Reviews ----------------------------------------------------------------

@dataclass
class Review:
    dir: Path
    meta: dict

    def save(self):
        (self.dir / "review.json").write_text(json.dumps(self.meta, indent=2))

    @property
    def deck(self):
        return self.meta["deck"]

    @property
    def root(self):
        return Path(self.meta["overleaf"])

    @property
    def variants(self):
        return sorted(p for p in self.dir.glob("proposed*") if p.is_dir())

    @property
    def stem(self):
        deck = Path(self.deck).stem
        return ("sewage_slides" if deck == "short_pres" else f"sewage_{deck}") + "_" + slug(self.meta["topic"])


def load_review(name):
    candidates = sorted(p for p in REVIEWS.glob("*") if (p / "review.json").exists()) if REVIEWS.exists() else []
    if name and Path(name).is_dir():
        chosen = [Path(name).resolve()]
    elif name:
        chosen = [p for p in candidates if slug(name) in slug(p.name)]
    else:
        chosen = candidates
    if len(chosen) != 1:
        listing = "\n".join(f"  {p.name}" for p in candidates) or "  (none)"
        die(f"Name one review. Open reviews in {REVIEWS}:\n{listing}")
    return Review(chosen[0], json.loads((chosen[0] / "review.json").read_text()))


def drift(review):
    changes = []
    for rel, known in review.meta["files"].items():
        live = review.root / rel
        if not live.is_file():
            changes.append((rel, "removed on Overleaf"))
        elif sha(live) != known:
            changes.append((rel, "changed on Overleaf"))
    return changes


def stop_on_drift(review):
    changes = drift(review)
    if changes:
        listing = "\n".join(f"  {rel}: {what}" for rel, what in changes)
        die(f"Overleaf changed since this review's working copy was made:\n{listing}\n"
            "Tell the user which files, then run sync and rebuild.", 3)


def cmd_start(args):
    root = Path(args.baseline).expanduser().resolve() if args.baseline else OVERLEAF
    if not (root / args.deck).is_file():
        die(f"No deck at {root / args.deck}")
    rdir = REVIEWS / f"{dt.date.today():%Y-%m-%d}-{slug(args.topic).replace('_', '-')}"
    if rdir.exists():
        die(f"This review already exists: {rdir}")
    probe = rdir / "build" / "discover"

    def skip(_, names):
        return [n for n in names if n in SKIP_NAMES or n.endswith(JUNK) or n.startswith("_minted")]

    shutil.copytree(root, probe, ignore=skip)
    pdf, log = compile_deck(probe, args.deck)
    if pdf is None:
        shutil.rmtree(rdir)
        die("The deck on Overleaf does not compile here:\n" + "\n".join(log.splitlines()[-30:]))
    rels = sorted(read_inputs(probe, args.deck))
    for rel in rels:
        copy_file(root / rel, rdir / "base" / rel)
        copy_file(root / rel, rdir / "proposed" / rel)
    shutil.rmtree(probe)
    review = Review(rdir, {
        "deck": args.deck, "overleaf": str(root), "topic": args.topic,
        "created": f"{dt.date.today()}", "files": {rel: sha(rdir / "base" / rel) for rel in rels},
    })
    review.save()
    print(f"Review: {rdir}")
    print(f"Copied the {len(rels)} files {args.deck} reads.")
    print(f"Edit the proposed deck in: {rdir / 'proposed'}")


def cmd_build(args):
    review = load_review(args.review)
    stop_on_drift(review)
    rdir, deck, base = review.dir, review.deck, review.dir / "base"
    old_deck = parse_deck((base / deck).read_text())
    cur_dst, cur_pdf, cur_log = build_copy(rdir, "current", base, deck, compose(old_deck, {})[0])
    if cur_pdf is None:
        die(f"The current deck does not compile. See {cur_dst}.\n{first_errors(cur_log)}")
    assign_pages(old_deck.frames, cur_dst, deck)
    aspect = pdf_info(cur_pdf)[1]

    parts = [p.lower() for p in args.part]
    titles = [t.lower() for t in args.title]
    pages = parse_pages(args.pages)
    chosen_old = select(old_deck.frames, parts, titles, pages)
    any_selector = bool(parts or titles or pages)

    columns = [("Current (Overleaf)", cur_pdf.relative_to(rdir / "build").as_posix())]
    rows, notes, built = {}, [], {}
    for vdir in review.variants:
        name = vdir.name
        new_deck = parse_deck((vdir / deck).read_text())
        if "\\scm" in new_deck.tex:
            die(f"{vdir / deck} contains review markup. The proposed deck must stay clean.")
        pairs = analyse(old_deck, new_deck, base, vdir)
        clean_dst, clean_pdf, clean_log = build_copy(rdir, f"{name}-clean", vdir, deck)
        if clean_pdf is None:
            die(f"The proposed deck in {name} does not compile. See {clean_dst}.\n{first_errors(clean_log)}")
        shutil.copy2(clean_pdf, rdir / f"{review.stem}_{name}.pdf")
        dst, pdf, dropped, tagged = build_review(
            rdir, f"{name}-review", vdir, deck, new_deck, pairs,
            pdf_info(clean_pdf)[0], len(deck_error_lines(clean_log, deck)),
        )
        assign_pages(new_deck.frames, dst, deck)
        if dropped:
            where = ", ".join(str(f.pages[-1]) for f in new_deck.frames if f.idx in dropped and f.pages)
            notes.append(f"{name}: red could not be placed on proposed page(s) {where}. Those frames carry the tag only.")
        if not tagged:
            notes.append(f"{name}: title tags broke the build and were left out.")
        heading = "Proposed" if name == "proposed" else "Proposed: " + name[len("proposed"):].strip("-_").replace("_", " ")
        columns.append((f"{heading} (changes in red)", pdf.relative_to(rdir / "build").as_posix()))
        chosen_new = select(new_deck.frames, parts, titles, set())
        last_old, seq = -1, 0
        for p in pairs:
            if p.old is not None:
                key, sort, last_old, seq = ("old", p.old.idx), (p.old.idx, 0), p.old.idx, 0
            else:
                seq += 1
                key, sort = ("new", p.new.key), (last_old, seq)
            row = rows.setdefault(key, {"old": p.old, "pairs": {}, "sort": sort, "chosen": False})
            row["pairs"][name] = p
            row["chosen"] |= (p.old is not None and p.old.idx in chosen_old) or (
                p.new is not None and p.new.idx in chosen_new)
        built[name] = digest(vdir)
    review.meta["built"] = built
    review.save()

    names = [v.name for v in review.variants]
    ordered = sorted(rows.values(), key=lambda r: r["sort"])
    table, shown, outside = [], [], {}
    for row in ordered:
        old, some = row["old"], next(iter(row["pairs"].values()))
        ref = old or some.new
        changed = any(p.changed for p in row["pairs"].values())
        rendered = bool(old and old.pages) or any(p.new and p.new.pages for p in row["pairs"].values())
        selected = row["chosen"] or not any_selector
        status = []
        for name in names:
            p = row["pairs"].get(name)
            if p is None:
                status.append("absent")
            elif p.old is None:
                status.append("new")
            elif p.new is None:
                status.append("removed")
            else:
                kinds = [k for k, on in (("text", p.text), ("file", p.files), ("moved", p.moved)) if on]
                status.append("+".join(kinds) or "same")
        table.append("\t".join([
            str(old.pages[-1]) if old and old.pages else "-",
            (old.number if old and old.pages else "") or "-",
            *[str(p.new.pages[-1]) if (p := row["pairs"].get(n)) and p.new and p.new.pages else "-" for n in names],
            ",".join(status), "yes" if selected else "no",
            ref.section + (" > " + ref.subsection if ref.subsection else "") + (" (appendix)" if ref.appendix else ""),
            ref.label or "-", ref.title or "-",
        ]))
        if not rendered:
            continue
        if selected and (changed or args.all_frames):
            shown.append(row)
        elif changed:
            where = " > ".join(filter(None, [ref.section, ref.subsection])) or "Before the first section"
            outside[where] = outside.get(where, 0) + 1

    header = "\t".join(["current_page", "current_frame_number", *[f"{n}_page" for n in names], "status", "selected", "section", "label", "title"])
    (rdir / "frames.tsv").write_text(header + "\n" + "\n".join(table) + "\n")
    moved = [r for r in ordered if any(p.moved for p in r["pairs"].values())]
    total_changed = sum(1 for r in ordered if any(p.changed for p in r["pairs"].values()))
    print(f"Frames: {len(ordered)} in all, {total_changed} changed. Full list: {rdir / 'frames.tsv'}")
    if args.list:
        print(header)
        print("\n".join(line for line in table if any_selector is False or "\tyes\t" in line))
        return
    if not shown:
        if not any(line.split("\t")[-4] == "yes" for line in table):
            die("No frame matches the selection.")
        die("No frame to show: nothing in the selection differs from the current deck." if any_selector
            else "No frame to show: the proposed deck matches the current deck.")

    sbs_rows = []
    for row in shown:
        old = row["old"]
        cells = [old.pages if old and old.pages else ["Not in the current deck"]]
        for name in names:
            p = row["pairs"].get(name)
            if p is None:
                cells.append(["Not in this version"])
            elif p.new is None:
                cells.append(["Removed"])
            else:
                cells.append(p.new.pages or ["Not rendered"])
        for line in zip_longest(*cells):
            sbs_rows.append([cell if cell is not None else "" for cell in line])
    sbs = write_sbs(rdir / "build" / "side_by_side.tex", columns, sbs_rows, aspect)
    if not sbs.exists():
        die(f"The side-by-side document did not compile. See {rdir / 'build' / 'side_by_side.log'}.")
    final = rdir / f"{review.stem}_side_by_side.pdf"
    shutil.copy2(sbs, final)
    shutil.copy2(sbs, DOWNLOADS / final.name)
    print(f"Side by side: {final}")
    print(f"Copy: {DOWNLOADS / final.name}")
    print(f"Shown: {len(shown)} frame(s)" + ("" if any_selector else ", every changed frame in the deck") + ".")
    review.meta["outside"] = ""
    if outside:
        listing = ", ".join(f"{where} ({n})" for where, n in outside.items())
        review.meta["outside"] = f"{sum(outside.values())} changed frame(s) not shown: {listing}."
        print("Outside the selection: " + review.meta["outside"])
    review.save()
    if moved:
        print("Moved: " + ", ".join(r["old"].label or r["old"].title for r in moved) + ".")
    for note in notes:
        print(note)


def fetch_missing(review):
    """Copy in Overleaf files that a proposed deck reads but the working copy lacks."""
    live = None
    fetched = []
    for vdir in review.variants:
        deck = parse_deck((vdir / review.deck).read_text())
        have = set(rel_files(vdir))
        for fr in deck.frames:
            for template in file_templates(fr.src, deck.macros):
                if resolve(template, have):
                    continue
                live = live if live is not None else set(rel_files(review.root))
                for rel in resolve(template, live):
                    copy_file(review.root / rel, review.dir / "base" / rel)
                    for other in review.variants:
                        if not (other / rel).exists():
                            copy_file(review.root / rel, other / rel)
                    review.meta["files"][rel] = sha(review.root / rel)
                    have.add(rel)
                    fetched.append(rel)
    return sorted(set(fetched))


def cmd_sync(args):
    review = load_review(args.review)
    conflicts = []
    for rel, what in drift(review):
        live, base = review.root / rel, review.dir / "base" / rel
        if not live.is_file():
            print(f"{rel}: {what}. Left in the working copy.")
            continue
        clash = False
        for vdir in review.variants:
            mine = vdir / rel
            if rel in args.resolved or not mine.exists() or mine.read_bytes() == live.read_bytes():
                continue
            if mine.read_bytes() == base.read_bytes():
                copy_file(live, mine)
            elif Path(rel).suffix in TEXT_SUFFIXES:
                merged = subprocess.run(
                    ["git", "merge-file", "-p", str(mine), str(base), str(live)], capture_output=True
                )
                if merged.returncode == 0:
                    mine.write_bytes(merged.stdout)
                else:
                    clash = True
            else:
                clash = True
            if clash:
                conflicts.append(f"{vdir.name}/{rel}")
        if not clash:
            copy_file(live, base)
            review.meta["files"][rel] = sha(live)
            print(f"{rel}: Overleaf's change is now in the working copy.")
    fetched = fetch_missing(review)
    for rel in fetched:
        print(f"{rel}: fetched from Overleaf.")
    review.save()
    if conflicts:
        die("Overleaf and the proposed deck both changed:\n  " + "\n  ".join(conflicts)
            + "\nPut Overleaf's change into each by hand, then run sync --resolved FILE.", 4)
    print("The working copy starts from Overleaf as it is now.")


def cmd_write(args):
    review = load_review(args.review)
    name = args.variant or "proposed"
    vdir = review.dir / name
    if not vdir.is_dir():
        die(f"No such version: {vdir}")
    stop_on_drift(review)
    if review.meta.get("built", {}).get(name) != digest(vdir):
        die("The proposed deck changed after the last build. Rebuild, and have the comparison approved.")
    if "\\scm" in (vdir / review.deck).read_text():
        die("The proposed deck contains review markup.")
    reads = read_inputs(review.dir / "build" / f"{name}-clean", review.deck)
    todo = []
    for rel in sorted(reads):
        live = review.root / rel
        if not live.is_file():
            todo.append((rel, "new"))
        elif live.read_bytes() != (vdir / rel).read_bytes():
            todo.append((rel, "replace"))
    unused = sorted(set(review.meta["files"]) - reads)
    backup, n = DOWNLOADS / f"{review.stem}_overleaf_backup_{dt.date.today()}", 1
    while backup.exists():
        n += 1
        backup = DOWNLOADS / f"{review.stem}_overleaf_backup_{dt.date.today()}_{n}"
    print(f"Overleaf project: {review.root}")
    for rel, kind in todo:
        print(f"  {kind}: {rel}")
    if not todo:
        print("  Nothing differs from Overleaf.")
    if unused:
        print("No longer read by the deck, left on Overleaf for the user to remove:")
        for rel in unused:
            print(f"  {rel}")
    if review.meta.get("outside"):
        print("Left out of the last comparison: " + review.meta["outside"])
    if not args.confirm:
        print(f"Dry run. With --confirm the replaced files are first backed up to {backup}.")
        return
    for rel, kind in todo:
        if kind == "replace":
            copy_file(review.root / rel, backup / rel)
        copy_file(vdir / rel, review.root / rel)
    for rel in sorted(reads):
        copy_file(vdir / rel, review.dir / "base" / rel)
        review.meta["files"][rel] = sha(vdir / rel)
    review.meta["written"] = f"{dt.date.today()}"
    review.save()
    print(f"Wrote {len(todo)} file(s)."
          + (f" Backup of the replaced files: {backup}" if backup.exists() else ""))


def main():
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest="command", required=True)

    start = sub.add_parser("start", help="make the working copy for a new review")
    start.add_argument("--topic", required=True)
    start.add_argument("--deck", default=DEFAULT_DECK, help="deck path inside the Overleaf project")
    start.add_argument("--baseline", help="folder to use in place of the live Overleaf project")
    start.set_defaults(run=cmd_start)

    build = sub.add_parser("build", help="build the side-by-side PDF")
    build.add_argument("review", nargs="?")
    build.add_argument("--part", action="append", default=[], help="section or subsection title text")
    build.add_argument("--title", action="append", default=[], help="frame title text")
    build.add_argument("--pages", default="", help="pages of the current deck, e.g. 37-41,70")
    build.add_argument("--all-frames", action="store_true", help="show unchanged frames of the selection too")
    build.add_argument("--list", action="store_true", help="print the frame list and stop")
    build.set_defaults(run=cmd_build)

    sync = sub.add_parser("sync", help="bring Overleaf's own changes into the working copy")
    sync.add_argument("review", nargs="?")
    sync.add_argument("--resolved", action="append", default=[], help="file merged by hand")
    sync.set_defaults(run=cmd_sync)

    write = sub.add_parser("write", help="copy the approved deck to Overleaf")
    write.add_argument("review", nargs="?")
    write.add_argument("--variant", help="proposed folder to write when there are several")
    write.add_argument("--confirm", action="store_true")
    write.set_defaults(run=cmd_write)

    args = parser.parse_args()
    args.run(args)


if __name__ == "__main__":
    main()
