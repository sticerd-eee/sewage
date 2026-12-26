"""Non-evaluating front ends for the data path audit."""

from __future__ import annotations

import ast
import csv
import io
import os
import re
import subprocess
import tokenize
from collections import defaultdict
from dataclasses import dataclass
from pathlib import Path


@dataclass(eq=False)
class Node:
    op: str
    line: int
    end: int
    text: str = ""
    args: tuple = ()
    names: tuple = ()
    col: int = 1
    last: int = 0
    params: tuple = ()
    receiver: Node | None = None
    write_target: bool = False
    arithmetic: bool = False
    arcpy: bool = False

    def walk(self):
        yield self
        if self.receiver is not None:
            yield from self.receiver.walk()
        for arg in self.args:
            yield from arg.walk()

    def source(self, lines):
        part = lines[self.line - 1:self.end]
        if not part:
            return ""
        if self.last:
            part[-1] = part[-1][:self.last]
        part[0] = part[0][self.col - 1:]
        return "\n".join(part)


def r_tree(records, lines):
    children = defaultdict(list)
    nodes = {}
    comments = []
    for uid, parent, token, start, col, end, last, text in records:
        node = Node(token, int(start), int(end), text, col=int(col), last=int(last))
        if token == "COMMENT":
            comments.append(node)
        else:
            children[parent].append(node)
            nodes[uid] = node

    # Equal source positions do not imply a traversal order.
    ids = {node: uid for uid, node in nodes.items()}
    order = list(children["0"])
    for node in order:
        order.extend(children.get(ids[node], ()))
    if len(order) != len(nodes):
        raise ValueError("Disconnected R parse tree")
    for node in reversed(order):
        uid = ids[node]
        parts = children.get(uid, ())
        if not parts:
            if node.op == "STR_CONST":
                node.op = "str"
                raw = node.source(lines) if not node.text.startswith(("'", '"', "r", "R")) else node.text
                if re.match(r"""^[rR]["']-*[({\[]""", raw):
                    node.text = re.sub(r"""^[rR]["']-*[({\[]|[)}\]]-*["']$""", "", raw)
                else:
                    node.text = re.sub(r"""\\([\\'"nt])""", lambda m: {"t": "\t", "n": "\n"}.get(
                        m[1], m[1]), raw[1:-1])
            elif node.op.startswith("SYMBOL"):
                node.op = {"SYMBOL_SUB": "key", "SYMBOL_FORMALS": "formal"}.get(node.op, "id")
                node.text = node.text.strip(chr(96))
            elif node.op == "NUM_CONST":
                node.op = "number"
            continue

        first = parts[0]
        if len(parts) == 1:
            node.op, node.text, node.args, node.names = first.op, first.text, first.args, first.names
            continue
        if len(parts) == 3 and parts[1].text in ("::", ":::"):
            node.op, node.text = "id", parts[-1].text
            continue
        if len(parts) == 3 and parts[1].text in ("<-", "<<-", "=", "->", "->>", "$"):
            node.op = "member" if parts[1].text == "$" else "assign"
            node.args = (first, parts[-1]) if not parts[1].text.startswith("-") else (parts[-1], first)
            continue
        if first.text == "function" or first.op == "FUNCTION":
            node.op = "function"
            node.params = tuple(p.text for p in parts if p.op == "formal")
        elif parts[1].text == "(" and first.op in ("id", "member"):
            node.op = first.text if first.op == "id" else first.args[-1].text
            parts = parts[2:-1]
        elif len(parts) > 2 and parts[1].text in ("[", "[["):
            node.op = "index"
        elif first.text == "{":
            node.op = "block"
        elif first.text == "(":
            node.op = "group"
        elif first.text == "if":
            node.op = "if"
        else:
            node.op = "expr"
        args, keys, key = [], [], ""
        for part in parts:
            if part.op in {"key", "formal"}:
                key = part.text
            elif part.text in {",", ")"} and part.op != "str":
                key = ""
            elif part.op in {"id", "number", "str"} or ids[part] in children:
                args.append(part)
                keys.append(key)
                key = ""
        node.args, node.names = tuple(args), tuple(keys)
    return children["0"] + comments


def parse_r(sources):
    exe = os.environ.get("RSCRIPT_BIN", "")
    if not exe or not Path(exe).is_absolute():
        raise ValueError("Set RSCRIPT_BIN to the absolute path of Rscript 4.6.0")
    script = Path(__file__).with_name("parse_r.R")
    requests = iter(sources.items())
    while True:
        group, payload = [], []
        count = 0
        for name, lines in requests:
            group.append((name, lines))
            payload.extend([str(len(lines)), *lines])
            count += sum(map(len, lines))
            if count > 300_000:
                break
        if not group:
            return
        proc = subprocess.run([exe, "--vanilla", str(script)],
                              input="\n".join(payload) + "\n", capture_output=True, encoding="utf-8")
        if proc.returncode:
            raise ValueError("R parse process failed: " + proc.stderr)
        rows = csv.reader(io.StringIO(proc.stdout), delimiter="\t", strict=True)
        for name, lines in group:
            records, error = [], ""
            for row in rows:
                if row == ["end"]:
                    break
                if row[0] == "error":
                    error = row[1]
                else:
                    records.append(row)
            else:
                raise ValueError("Incomplete parse response for " + name)
            yield name, r_tree(records, lines), error
        if next(rows, None) is not None:
            raise ValueError("Excess R parse responses")


def python_context(tree):
    """Recognise direct, unshadowed calls within this module."""
    nodes = list(ast.walk(tree))
    parents = {child: n for n in nodes for child in ast.iter_child_nodes(n)}
    definitions = (ast.FunctionDef, ast.AsyncFunctionDef)
    bindings = defaultdict(list)
    docs = set()
    for n in nodes:
        if isinstance(n, (ast.Module, ast.ClassDef, *definitions)) and ast.get_docstring(n) is not None:
            docs.add(n.body[0])
        if isinstance(n, (ast.ClassDef, *definitions)):
            bindings[n.name].append(n)
        elif isinstance(n, ast.Name) and not isinstance(n.ctx, ast.Load):
            bindings[n.id].append(n)
        elif isinstance(n, ast.arg):
            bindings[n.arg].append(n)
        elif isinstance(n, ast.alias):
            bindings[n.asname or n.name.split(".")[0]].append(n)
        elif isinstance(n, ast.ExceptHandler) and n.name:
            bindings[n.name].append(n)

    def target_use(ref):
        parent = parents[ref]
        if isinstance(parent, ast.Call) and isinstance(parent.func, ast.Attribute):
            if parent.func.attr in {"save_as", "to_parquet", "to_csv"} and parent.args[:1] == [ref]:
                return "output"
        if isinstance(parent, ast.Attribute):
            call = parents[parent]
            if parent.attr in {"write_bytes", "write_text"} and isinstance(call, ast.Call) and call.func is parent:
                return "output"
            if parent.attr == "name" and isinstance(call, ast.FormattedValue):
                return "label"
            if parent.attr == "parent" and isinstance(call, ast.Attribute) and call.attr == "mkdir":
                return "directory"
        return "unknown"

    def numeric(n):
        if isinstance(n, ast.Constant):
            return type(n.value) in (int, float)
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name):
            return n.func.id in {"int", "float", "len"} and not bindings[n.func.id]
        if isinstance(n, ast.BinOp) and isinstance(n.op, (ast.Pow, ast.Mult)):
            return numeric(n.left) and numeric(n.right)
        if isinstance(n, ast.BinOp) and isinstance(n.op, ast.Div):
            return numeric(n.left) or numeric(n.right)
        if isinstance(n, ast.Name) and len(bindings[n.id]) == 1:
            assignment = parents[bindings[n.id][0]]
            if isinstance(assignment, ast.Assign) and assignment.lineno < n.lineno:
                owner = n
                while owner in parents and parents[owner] is not parents[assignment]:
                    owner = parents[owner]
                return (owner in parents and isinstance(assignment.value, ast.Call)
                        and numeric(assignment.value))
        return False

    params = {}
    for fn in tree.body:
        if not isinstance(fn, definitions) or fn.decorator_list or bindings[fn.name] != [fn]:
            continue
        if any(isinstance(t, (*definitions, ast.Lambda, ast.ClassDef)) for s in fn.body for t in ast.walk(s)):
            continue
        args = fn.args.posonlyargs + fn.args.args
        formals = [a.arg for a in args + fn.args.kwonlyargs]
        body = [s for s in fn.body if s not in docs]
        displays, targets = set(), set()
        if len(body) == 1 and isinstance(body[0], ast.Expr):
            call = body[0].value
            if (isinstance(call, ast.Call) and isinstance(call.func, ast.Name)
                    and call.func.id == "print" and not bindings["print"]):
                displays.update(a.id for a in call.args if isinstance(a, ast.Name))
        uses = defaultdict(set)
        for statement in body:
            for ref in ast.walk(statement):
                if isinstance(ref, ast.Name) and ref.id in formals:
                    uses[ref.id].add(target_use(ref))
        for param, roles in uses.items():
            if "output" in roles and roles <= {"output", "directory", "label"}:
                targets.add(param)
        if displays or targets:
            params[fn.name] = formals[:len(args)], displays, targets

    output, display, arithmetic = set(), set(), set()
    for n in nodes:
        if isinstance(n, ast.BinOp) and isinstance(n.op, ast.Div):
            differences = all(isinstance(x, ast.BinOp) and isinstance(x.op, ast.Sub)
                              for x in (n.left, n.right))
            if differences or numeric(n.left) or numeric(n.right):
                arithmetic.add(n)
        if not isinstance(n, ast.Call):
            continue
        method = isinstance(n.func, ast.Attribute) and n.func.attr == "open"
        builtin = isinstance(n.func, ast.Name) and n.func.id == "open" and not bindings["open"]
        if (method or builtin) and not any(isinstance(a, ast.Starred) for a in n.args):
            kwargs = {k.arg: k.value for k in n.keywords}
            target = n.func.value if method else (n.args[0] if n.args else kwargs.get("file"))
            pos = 0 if method else 1
            mode = n.args[pos] if len(n.args) > pos else kwargs.get("mode")
            if (target and isinstance(mode, ast.Constant) and isinstance(mode.value, str)
                    and re.fullmatch(r"[awx][bt]?", mode.value)):
                output.add(target)
        if not isinstance(n.func, ast.Name):
            continue
        if n.func.id == "print" and not bindings["print"]:
            display.update(n.args)
        if (n.func.id in params and not any(isinstance(x, ast.Starred) for x in n.args)
                and all(k.arg for k in n.keywords)):
            order, displays, targets = params[n.func.id]
            actual = list(zip(order, n.args)) + [(k.arg, k.value) for k in n.keywords]
            for label, arg in actual:
                if label in targets:
                    output.add(arg)
                if label in displays:
                    display.add(arg)

    # Only a directly preceding writer in the same block can supply the
    # destination of a status message.
    for node in nodes:
        block = getattr(node, "body", None)
        if not isinstance(block, list):
            continue
        for left, right in zip(block, block[1:]):
            if not (isinstance(left, ast.Expr) and isinstance(right, ast.Expr)):
                continue
            write, show = left.value, right.value
            if (not isinstance(write, ast.Call) or not isinstance(show, ast.Call)
                    or not isinstance(write.func, ast.Attribute) or not write.args
                    or write.func.attr not in {"to_parquet", "to_csv", "save_as"}
                    or not isinstance(write.args[0], ast.Name)):
                continue
            for arg in show.args:
                if arg in display and isinstance(arg, ast.JoinedStr) and message_fields(arg.values):
                    for part in arg.values:
                        if (isinstance(part, ast.FormattedValue) and isinstance(part.value, ast.Name)
                                and part.value.id == write.args[0].id):
                            output.add(part.value)

    imports = bindings["arcpy"]
    arcpy = (len(imports) == 1 and isinstance(imports[0], ast.alias)
             and imports[0].name == "arcpy" and isinstance(parents[imports[0]], ast.Import))
    return docs, output, display, arithmetic, arcpy


def message_fields(parts):
    # Only separate whole fields. A suffix or a path separator adjoining a
    # placeholder belongs to the same constructed string.
    for i, part in enumerate(parts):
        if isinstance(part, ast.Constant):
            if re.search(r"(?:\bdata[/\\]|\b(?:from|join|read_\w+)\b)", part.value, re.I):
                return False
        else:
            if i and not (isinstance(parts[i - 1], ast.Constant) and parts[i - 1].value.endswith((" ", "("))):
                return False
            if i + 1 < len(parts) and not (isinstance(parts[i + 1], ast.Constant)
                                           and parts[i + 1].value.startswith((" ", ")"))):
                return False
    return True


def python_tree(lines):
    text = "\n".join(lines)
    module = ast.parse(text)
    docs, output, display, arithmetic, arcpy = python_context(module)

    def column(line, offset):
        if not offset or not 0 < line <= len(lines) or lines[line - 1].isascii():
            return offset
        return len(lines[line - 1].encode("utf-8")[:offset].decode("utf-8"))

    def convert(item):
        line = getattr(item, "lineno", 1)
        end = getattr(item, "end_lineno", 1) or 1
        try:
            col = column(line, getattr(item, "col_offset", 0)) + 1
            last = column(end, getattr(item, "end_col_offset", 0))
        except UnicodeDecodeError:
            # CPython 3.9 can put a nested f-string offset inside a UTF-8
            # character. Keep the whole source line for an invalid span.
            col, last = 1, 0
        node = Node("expr", line, end, col=col, last=last, write_target=item in output,
                    arithmetic=item in arithmetic)
        if item in docs:
            node.op, node.text = "COMMENT", item.value.value
            return node
        children = list(ast.iter_child_nodes(item))
        if isinstance(item, ast.Constant):
            node.op = "str" if isinstance(item.value, str) else "number"
            node.text = str(item.value)
        elif isinstance(item, ast.Name):
            node.op, node.text = "id", item.id
        elif isinstance(item, ast.Attribute):
            node.op = "member"
            node.args = (convert(item.value), Node("id", node.line, node.end, item.attr))
            return node
        elif isinstance(item, (ast.Assign, ast.AnnAssign)) and item.value:
            node.op = "assign"
            children = [item.targets[0] if isinstance(item, ast.Assign) else item.target, item.value]
        elif isinstance(item, (ast.With, ast.AsyncWith)):
            node.op = "block"
            bindings = []
            for ctx in item.items:
                value = convert(ctx.context_expr)
                if ctx.optional_vars:
                    value = Node("assign", value.line, value.end,
                                 args=(convert(ctx.optional_vars), value))
                bindings.append(value)
            node.args = tuple(bindings + [convert(part) for part in item.body])
            return node
        elif isinstance(item, ast.Call):
            node.op = getattr(item.func, "id", getattr(item.func, "attr", "call"))
            children = list(item.args)
            if arcpy and isinstance(item.func, ast.Attribute):
                receiver = item.func.value
                while isinstance(receiver, ast.Attribute):
                    receiver = receiver.value
                node.arcpy = isinstance(receiver, ast.Name) and receiver.id == "arcpy"
            if node.op == "exists":
                node.op = "path_exists"
            if isinstance(item.func, ast.Attribute) and node.op in {
                "joinpath", "path_exists", "is_file", "is_dir", "glob", "rglob", "resolve",
                "with_name", "with_suffix", "open", "read_text", "write_text", "format", "mkdir",
                "read_bytes", "write_bytes", "stat", "lstat", "unlink", "touch"
            }:
                owner = item.func.value
                if not (isinstance(owner, ast.Attribute) and owner.attr == "path" and
                        isinstance(owner.value, ast.Name) and owner.value.id == "os"):
                    children.insert(0, owner)
            elif isinstance(item.func, ast.Attribute):
                node.receiver = convert(item.func.value)
            node.names = ("",) * len(children) + tuple(k.arg or "" for k in item.keywords)
            children.extend(k.value for k in item.keywords)
        elif isinstance(item, (ast.List, ast.Tuple)):
            node.op = "sequence"
        elif isinstance(item, ast.Starred):
            node.op = "spread"
        elif isinstance(item, ast.BinOp):
            node.op = {ast.Div: "path_div", ast.Add: "paste0", ast.Mod: "sprintf"}.get(type(item.op), "expr")
            children = [item.left, item.right]
        elif isinstance(item, ast.JoinedStr):
            if item in display and message_fields(item.values):
                node.op = "message"
                display.update(item.values)
            else:
                node.op = "paste0"
        elif isinstance(item, ast.FormattedValue):
            node.op = "message" if item in display else "group"
        elif isinstance(item, ast.Subscript):
            node.op = "index"
        elif isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
            formals = list(item.args.posonlyargs) + list(item.args.args)
            defaults = list(zip(formals[len(formals) - len(item.args.defaults):], item.args.defaults))
            defaults += [(key, value) for key, value in zip(item.args.kwonlyargs, item.args.kw_defaults)
                         if value is not None]
            params = tuple(a.arg for a in formals + list(item.args.kwonlyargs))
            if params and params[0] in ("self", "cls"):
                params = params[1:]
            body = Node("block", node.line, node.end, args=tuple(convert(n) for n in item.body))
            function = Node("function", node.line, node.end, params=params,
                            args=tuple(convert(v) for _, v in defaults) + (body,),
                            names=tuple(k.arg for k, _ in defaults) + ("",))
            node.op = "assign"
            node.args = (Node("id", node.line, node.line, item.name), function)
            return node
        elif isinstance(item, ast.Dict) and all(isinstance(k, ast.Constant) for k in item.keys):
            node.op = "list"
            node.names = tuple(str(k.value) for k in item.keys)
            children = item.values
        node.args = tuple(convert(c) for c in children if not isinstance(c, ast.expr_context))
        return node

    tree = [convert(n) for n in module.body]
    for token in tokenize.generate_tokens(io.StringIO(text).readline):
        if token.type == tokenize.COMMENT:
            tree.append(Node("COMMENT", token.start[0], token.end[0], token.string))
    return tree


def chunks(lines):
    """Keep original line numbers in executable Markdown chunks."""
    fence, language = "", ""
    sections = defaultdict(lambda: [""] * len(lines))
    for i, line in enumerate(lines):
        match = re.match(r"^\s*([~\x60]{3,})(.*)", line)
        if match:
            if not fence:
                fence = match[1]
                label = re.match(r"\s*\{(r|python|sql|bash|sh|stata)\b", match[2], re.I)
                language = label[1].lower() if label else ""
            elif match[1].startswith(fence) and not match[2].strip():
                fence, language = "", ""
            continue
        if language:
            sections[language][i] = line
        elif not fence:
            inline = re.findall(r"\x60(?:r|\{r\})\s+([^\x60]+)\x60", line)
            if inline:
                sections["r"][i] = "\n".join(inline).replace("\n", " ; ")
    if language:
        raise ValueError("Unclosed executable code fence")
    return sections


def source_files(root):
    for folder in ("scripts", "tests", "book", "docs/reports"):
        start = root / folder
        if start.is_symlink() or start.parent.is_symlink():
            raise ValueError("Symlinked source directory: " + folder)
        if not start.exists():
            continue
        for base, dirs, files in os.walk(start, followlinks=False, onerror=raise_error):
            dirs[:] = sorted(d for d in dirs if d not in {
                ".git", "__pycache__", ".quarto", "_freeze", "_site", "site_libs", "data", "output"
            } and Path(base, d) != root / "scripts/data_paths" and not Path(base, d).is_symlink())
            for name in sorted(files):
                path = Path(base, name)
                lang = path.suffix.lower()[1:]
                if lang not in {"r", "rmd", "qmd", "py", "do", "ado", "m", "sql", "sh"} and (
                    name != "lexis_nexis_geographic_sources.csv"
                ):
                    continue
                if path.is_symlink():
                    raise ValueError("Symlinked source: " + str(path))
                yield path.relative_to(root).as_posix(), lang, path.read_bytes()


def raise_error(error):
    raise error
