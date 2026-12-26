"""Find references from source alone, without consulting the expected map or the inventory."""

from __future__ import annotations

import csv
import hashlib
import re
from collections import defaultdict
from dataclasses import dataclass, replace
from pathlib import PurePosixPath

from path_syntax import Node, chunks, parse_r, python_tree, source_files

JOIN = {"file.path", "here", "root_path", "path", "Path", "join", "joinpath", "path_div"}
BUILD = JOIN | {"paste", "paste0", "sprintf", "format", "glue", "with_name", "with_suffix"}
PASS = {"normalizePath", "path.expand", "path_abs", "as.character", "resolve", "group",
        "dbQuoteString", "shQuote", "normalize_path", "I"}
PROBE = {"file.exists", "dir.exists", "file_exists", "dir_exists", "path_exists", "is_file", "is_dir"}
READ = re.compile(r"^(?:read|load|open|import|fread|st_read|dataset|scan_|list\.files|list\.dirs|"
                  r"dir_ls|glob|rglob|Sys\.glob|file\.info|file\.size|file\.mtime|listdir|l?stat$)", re.I)
WRITE = re.compile(r"^(?:write|to_|save|export|fwrite|st_write|dir\.create|dir_create|mkdir|"
                   r"file\.create|file\.remove|unlink|sink$|download\.file|touch$)", re.I)
OUT = re.compile(r"(?:^|_)(?:out|output|save|export|candidate|sink|dest|destination|write)(?:_|$)", re.I)
SQL = re.compile(r"""(?ix)
    (?P<op>\b(?:read_(?:parquet|csv(?:_auto)?|json(?:_auto)?)|parquet_scan|csv_scan)\s*\(
       |\b(?:FROM|JOIN|TO|INFILE|OUTFILE)\s+(?!\s*\w+\s*\())
    \s*(?P<quote>['"]?)(?P<path>[^'"\s,)]+|[^'"]+)(?P=quote)""")
DATA_TEXT = re.compile(r"""(?<![\w.-])data[\\/](?:[\w.-]+[\\/])*[\w.*?{}=-]+""", re.I)
UNKNOWN = "\uFFFD"
TEMP = "\u241ctemporary"
OPTION = "\u241d"
NON_DATA = ("output", "temp", "scripts", "book", "tests", "docs", "~/Library/Fonts", TEMP)
DYNAMIC = re.compile(r"[\uFFFD*?{}\x60]|\$\w|%[\d$.]*[sdfi]|\[[^\]]+\]")
RELATIVE_DATA = re.compile(r"^(?:data|raw|processed|scratch|final|temp)(?:/|$)")
FILE_HINT = re.compile(r"\.(?:parquet|rds|rdata|gpkg|dta|feather|duckdb|shp|nc|csv|xlsx)$", re.I)


@dataclass(frozen=True)
class Ref:
    file: str
    line: int
    end: int
    role: str
    path: str
    operation: str
    computed: bool
    logic: bool
    fallback: bool
    expression: str
    fingerprint: str
    review: str = ""
    disposition: str = ""

    @property
    def key(self):
        return self.file, self.line, self.fingerprint


def reference(name, lines, node, role, path, op, computed=False, logic=False, fallback=False):
    text = lines[node.line - 1]
    return Ref(name, node.line, node.end, role, path, op, computed, logic, fallback,
               node.source(lines), hashlib.sha256(text.encode()).hexdigest())


def data_path(value):
    value = value.replace("\\", "/").strip()
    match = re.search(r"(?:^|/)data(?:/|$)", value)
    if not match or "\n" in value or "\t" in value:
        return None
    return value[match.end():].rstrip("/") or "."


def member(node):
    if node.op == "id":
        return node.text
    if node.op in {"member", "index"} and len(node.args) == 2:
        field = node.args[1]
        if node.op == "member" or field.op == "str":
            return member(node.args[0]) + "$" + field.text
    return ""


def outside(value):
    if ".." in value.replace("\\", "/").split("/"):
        return False
    return any(value == p or value.startswith(p + "/") for p in NON_DATA)


def temporary(value):
    return value.startswith(TEMP) and outside(value)


def as_path(node, env, wrappers):
    op, args = node.op, node.args
    if op in {"str", "number"}:
        return node.text
    if op in {"id", "member", "index"}:
        key = member(node)
        if op == "member" and args[-1].text == "parent" and key not in env:
            base = as_path(args[0], env, wrappers)
            return str(PurePosixPath(base).parent) if UNKNOWN not in base else UNKNOWN
        return env.get(key, UNKNOWN)
    if op in {"tempdir", "gettempdir"}:
        return TEMP
    if op in {"tempfile", "TemporaryDirectory", "mkdtemp", "NamedTemporaryFile"}:
        directory = "tmpdir" if op == "tempfile" else "dir"
        if directory in node.names:
            base = as_path(args[node.names.index(directory)], env, wrappers)
        elif op == "tempfile" and len(args) > 1 and (len(node.names) < 2 or not node.names[1]):
            base = as_path(args[1], env, wrappers)
        elif op != "tempfile" and len(args) > 2 and (len(node.names) < 3 or not node.names[2]):
            base = as_path(args[2], env, wrappers)
        else:
            base = TEMP
        return TEMP if base in (TEMP, "/tmp", "/private/tmp") else base + "/" + UNKNOWN
    if op in {"dirname", "path_dir"} and args:
        base = as_path(args[0], env, wrappers)
        return base.rsplit("/", 1)[0] if "/" in base else UNKNOWN
    if op == "sub" and len(args) == 3 and not any(node.names):
        pattern, replacement, source = (as_path(a, env, wrappers) for a in args)
        if re.fullmatch(r"\\\.[a-zA-Z0-9]+\$", pattern) and re.fullmatch(r"[\w.-]+", replacement):
            suffix = pattern[1:-1]
            if source.endswith(suffix):
                return source[:-len(suffix)] + replacement
            if outside(source) and not data_path(source):
                return source
    if op == "if" and len(args) == 3:
        left, right = (as_path(a, env, wrappers) for a in args[1:])
        if left == right:
            return left
        if outside(left) and outside(right):
            return TEMP if left.startswith(TEMP) and right.startswith(TEMP) else "output/" + UNKNOWN
    if op in PASS and args:
        return as_path(args[0], env, wrappers)
    if op not in BUILD and op not in wrappers:
        return UNKNOWN
    values = [as_path(n, env, wrappers) for n in args]
    if op in wrappers:
        return "/".join([wrappers[op], *values])
    if op in JOIN:
        if op == "path_div" and any(a.op == "number" for a in args) and not any(data_path(v) for v in values):
            return ""
        return "/".join(values)
    if op in {"paste", "paste0"}:
        sep = " " if op == "paste" else ""
        if "sep" in node.names:
            sep = values.pop(node.names.index("sep"))
        return sep.join(values)
    if op in {"glue", "format", "sprintf"} and values:
        seq = iter(values[1:])

        def substitute(m):
            if m[1]:
                return env.get(m[1].strip(), UNKNOWN)
            if m[2]:
                i = int(m[2])
                return values[i] if 0 < i < len(values) else UNKNOWN
            return next(seq, UNKNOWN)

        return re.sub(r"\{([^{}]*)\}|%(?:(\d+)\$)?[\d.]*[sdfi]", substitute, values[0])
    if op in {"with_name", "with_suffix"} and values:
        return values[0].rsplit("/", 1)[0] + "/" + UNKNOWN
    return UNKNOWN


def local_nodes(node):
    if node.op != "function":
        yield node
        for child in node.args:
            yield from local_nodes(child)


def wrapper_prefix(body, env, wrappers):
    def variadic(n):
        return n.op in JOIN | wrappers.keys() and n.args and n.args[-1].text == "..."

    if not any(variadic(n) for n in local_nodes(body)):
        return None

    # Straight-line bindings in a wrapper can shadow outer folder names.
    if body.op == "block" and body.args:
        env, wrappers = env.copy(), wrappers.copy()
        before = body.args[:-1]
        for stmt in before:
            if stmt.op == "assign" and len(stmt.args) == 2 and stmt.args[1].op != "function":
                bind(member(stmt.args[0]), stmt.args[1], env, wrappers)
            elif any(n.op == "assign" for n in local_nodes(stmt)):
                return UNKNOWN
        if any(n.op == "return" for stmt in before for n in local_nodes(stmt)) and any(
                stmt.op == "assign" for stmt in before):
            return UNKNOWN

    def returned(n):
        if variadic(n):
            prefix = as_path(n, env, wrappers).removesuffix("/" + UNKNOWN)
            return {prefix if prefix and UNKNOWN not in prefix else UNKNOWN}
        if n.op == "block" and n.args:
            return returned(n.args[-1])
        if n.op == "if" and len(n.args) == 3:
            return returned(n.args[1]) | returned(n.args[2])
        if n.args and (n.op in PASS | {"return", "as.data.table", "as.data.frame", "identity",
                                       "invisible"} or READ.match(n.op)):
            return returned(n.args[0])
        return {UNKNOWN}

    # Include early returns and the final value. A logging call can also
    # contain a join but does not determine what the wrapper returns.
    choices = returned(body)
    for call in local_nodes(body):
        if call.op == "return":
            choices.update(returned(call))
    return choices.pop() if len(choices) == 1 else UNKNOWN


def bind(key, node, env, wrappers):
    if not key:
        return
    alias = member(node)
    if alias and alias != key:
        for subkey, value in tuple(env.items()):
            if subkey.startswith(alias + "$") or subkey == alias + "[]":
                env[key + subkey[len(alias):]] = value
    if node.op == "c":
        env[key] = UNKNOWN
        env[key + "[]"] = tuple(as_path(a, env, wrappers) for a in node.args)
    elif node.op in {"list", "data.frame", "tibble"}:
        for name, child in zip(node.names, node.args):
            if name:
                bind(key + "$" + name, child, env, wrappers)
    elif node.op == "function" and node.args:
        prefix = wrapper_prefix(node.args[-1], env, wrappers)
        if prefix is not None:
            wrappers[key] = prefix
        else:
            wrappers.pop(key, None)
    else:
        # A configuration transformed by a function can still supply its
        # original defaults, but a caller may have replaced those fields.
        if not alias and any(member(a) == key for a in node.args):
            for subkey, value in tuple(env.items()):
                if subkey.startswith(key + "$") and isinstance(value, str):
                    env[subkey] = OPTION + value.lstrip(OPTION) if value else UNKNOWN
        env[key] = as_path(node, env, wrappers)


def function_scope(node, outer, wrappers, supplied):
    scope = outer.copy()
    for field in tuple(scope):
        if field.split("$")[0].removesuffix("[]") in node.params:
            del scope[field]
    for label, arg in zip(node.names, node.args):
        if label:
            if arg.op == "str" and not data_path(arg.text):
                scope[label] = UNKNOWN
            else:
                bind(label, arg, scope, wrappers)
    scope.update(supplied.get(node, {}))
    return scope


def parameter_values(nodes):
    """Propagate arguments across local call sites without executing the functions."""
    definitions = {}
    ambiguous = set()
    for top in nodes:
        for n in top.walk():
            if n.op == "assign" and len(n.args) == 2 and n.args[-1].op == "function":
                key = member(n.args[0])
                if key in definitions:
                    ambiguous.add(key)
                if key and "$" not in key:
                    definitions[key] = n.args[-1]
    for name in ambiguous:
        definitions.pop(name, None)
    if not definitions:
        return {}

    supplied = {}

    def collect(n, env, wrappers):
        if n.op == "assign" and len(n.args) == 2:
            key = member(n.args[0])
            collect(n.args[1], env, wrappers)
            bind(key, n.args[1], env, wrappers)
            return
        if n.op == "function":
            wrappers = wrappers.copy()
            env = function_scope(n, env, wrappers, supplied)
        if n.op in definitions:
            fn = definitions[n.op]
            actual = dict((k, a) for k, a in zip(n.names, n.args) if k)
            positional = iter(p for p in fn.params if p not in actual and p != "...")
            for i, arg in enumerate(n.args):
                if i >= len(n.names) or not n.names[i]:
                    key = next(positional, None)
                    if key:
                        actual[key] = arg
            mapped = {}
            for key, value in actual.items():
                if key not in fn.params:
                    continue
                alias = member(value)
                if alias:
                    for field, path in env.items():
                        if field.startswith(alias + "$") or field == alias + "[]":
                            mapped[key + field[len(alias):]] = path
                mapped[key] = as_path(value, env, wrappers)
            calls[fn].append(mapped)
        for child in n.args:
            collect(child, env, wrappers)

    # Only unanimous bindings are safe to substitute. Polymorphic utilities
    # keep an unknown root for review, even if one caller is a test.
    for _ in range(4):
        env, wrappers, calls = {}, {}, defaultdict(list)
        for top in nodes:
            collect(top, env, wrappers)
        merged = {}
        for fn, sites in calls.items():
            binding = {}
            for key in set().union(*(site.keys() for site in sites)):
                options = {site.get(key, UNKNOWN) for site in sites}
                if len(options) == 1:
                    binding[key] = options.pop()
                elif all(isinstance(v, str) and temporary(v) for v in options):
                    binding[key] = TEMP
                elif all(isinstance(v, str) and outside(v) for v in options):
                    binding[key] = "output/" + UNKNOWN
                else:
                    binding[key] = UNKNOWN
            merged[fn] = binding
        if merged == supplied:
            break
        supplied = merged
    return supplied


def source_name(node, env, wrappers, name, files):
    if node.args:
        path = as_path(node.args[0], env, wrappers)
        for candidate in (path, str(PurePosixPath(name).parent / path)):
            if candidate in files:
                return candidate
    return None


def usage(op, key, index):
    if op == "write_market_stage":
        return "output" if key == "stage_path" or (not key and index == 0) else "input"
    if op == "ggsave":
        return "output" if key == "filename" or (not key and index == 0) else ""
    if op in {"file.copy", "file.rename", "copy", "move"}:
        return "output" if key in {"to", "dst"} or (not key and index == 1) else "input"
    if op in PROBE or READ.match(op):
        return "input"
    if WRITE.match(op):
        return "output"
    return ""


def direct_sql(text):
    for m in SQL.finditer(text):
        value = m["path"]
        path = data_path(value)
        if value.lower() == "data" and not m["quote"] and "(" not in m["op"]:
            continue
        if path is None and not (DYNAMIC.search(value) and ("(" in m["op"] or m["quote"])):
            continue
        role = "output" if m["op"].strip().upper() in ("TO", "OUTFILE") else "input"
        yield role, path or UNKNOWN, text.count("\n", 0, m.start("path"))


def temp_command(node, scope, funcs):
    if (node.op in {"run", "check_call", "check_output", "Popen"} and node.receiver and
            member(node.receiver) == "subprocess" and "cwd" in node.names):
        cwd = node.args[node.names.index("cwd")]
        if temporary(as_path(cwd, scope, funcs)):
            return node.args[node.names.index("args") if "args" in node.names else 0]
    return None


def payload_nodes(argv):
    if argv is not None and argv.op == "sequence":
        for flag, value in zip(argv.args, argv.args[1:]):
            if flag.op == "str" and flag.text in {"-e", "-c"} and value.op in {"str", "paste0"}:
                yield value


def temporary_option(value):
    option = re.fullmatch(r"--[\w-]+=(\S+)", value)
    if not option:
        return False
    path = option[1].replace("\\", "/")
    return (temporary(path) and path.count("/data/") == 1 and "//" not in path
            and not DYNAMIC.search(path) and not re.search(r"/[A-Za-z]:/", path))


def relative_payload(value):
    return not re.search(r"(?:/data/|\.\./|\b(?:setwd|chdir)\s*\()", value.replace("\\", "/"))


def payload_bindings(nodes, payloads, lines):
    """A relative constant is local to a child only if every use is inside that child."""
    uses = defaultdict(set)
    assignments = defaultdict(list)
    quoted = set()
    for top in nodes:
        for part in top.walk():
            if part.op == "id":
                uses[part.text].add(part)
            if part.op == "assign" and len(part.args) == 2 and part.args[0].op == "id":
                assignments[part.args[0].text].append(part.args)
    for payload in payloads:
        if payload.op != "paste0" or not relative_payload(payload.source(lines)):
            continue
        args = payload.args
        for left, field, right in zip(args, args[1:], args[2:]):
            if (field.op == "group" and len(field.args) == 1 and field.args[0].op == "id"
                    and left.op == right.op == "str" and left.text.endswith(("'", '"'))
                    and right.text.startswith(left.text[-1])):
                quoted.add(field.args[0])
    for key, sites in assignments.items():
        if len(sites) == 1:
            lhs, rhs = sites[0]
            if (rhs.op == "str" and rhs.text.startswith("data/") and relative_payload(rhs.text)
                    and not DYNAMIC.search(rhs.text) and uses[key] - quoted == {lhs}
                    and len(uses[key]) > 1):
                yield rhs.line, rhs.source(lines)


ARCGIS_OUTPUT = {
    "CreateSQLiteDatabase": 0, "Merge": 1, "ExportFeatures": 1, "ExportTable": 1,
    "Project": 1, "FeatureToPoint": 1, "XYTableToPoint": 1, "Append": 1,
}
ARCGIS_DATASET = set(ARCGIS_OUTPUT) | {
    "UpdateCursor", "SearchCursor", "AddFields", "AddField", "CalculateField", "GetCount",
    "CreateFeatureclass", "GetTravelModes", "OriginDestinationCostMatrix", "ListFields",
}


def layer_container(ref):
    return re.fullmatch(r"(.+\.(?:gpkg|gdb))/(?:main\.)?[A-Za-z_][\w ]*(?:/[A-Za-z_]\w*)?",
                        ref.path, re.I)


def database_reference(ref):
    return replace(ref, path=layer_container(ref)[1], review="ArcGIS layer " + ref.path)


def embedded(name, lines, node, text, historical=False, payload=False):
    for i, part in enumerate(text.splitlines() or [""]):
        line = min(node.line + i, len(lines))
        at = Node("", line, line)
        for m in DATA_TEXT.finditer(part.replace("\\n", "\n")):
            value = m[0]
            before = m.string[:m.start()]
            after = m.string[m.end():]
            if value.endswith(".") and before.endswith(" ") and after.startswith(("'", '"')):
                value = value[:-1]
            path = data_path(value)
            if path:
                fixture = payload and before.endswith(("'", '"')) and after.startswith(before[-1])
                role = "historical" if historical else "fixture" if fixture else "input"
                yield reference(name, lines, at, role, path, "comment" if historical else "text",
                                logic=not historical)


class Extraction:
    def __init__(self):
        self.refs = []
        self.digests = {}
        self.errors = []
        self.sources = defaultdict(set)
        self.units = {}
        self.block_comments = {}
        self.exports = {}
        self.globals = {}
        self.ambient = defaultdict(dict)
        self.called = {}

    def scan(self, root):
        r_files, extra = {}, []
        for name, lang, payload in source_files(root):
            self.digests[name] = hashlib.sha256(payload).hexdigest()
            lines = payload.decode("utf-8").splitlines()
            try:
                languages = chunks(lines) if lang in {"qmd", "rmd"} else {lang: lines}
                if lang in {"qmd", "rmd"}:
                    for i, text in enumerate(lines, 1):
                        if text and not any(body[i - 1] for body in languages.values()) and (
                            "data/" in text or re.search(r"(?:here|root_path|file\.path)\(", text)
                        ):
                            self.comment(name, lines, Node("COMMENT", i, i, text), {})
                for lang, body in languages.items():
                    if lang == "r":
                        r_files[name] = body
                    elif lang in ("py", "python"):
                        self.add(name, body, python_tree(body))
                    else:
                        extra.append((name, lang, body))
            except (SyntaxError, ValueError, IndentationError) as e:
                self.errors.append((name, 0, "parse", str(e)))
        for name, nodes, error in parse_r(r_files):
            if error:
                self.errors.append((name, 0, "parse", error))
            self.add(name, r_files[name], nodes)
        for name in self.units:
            self.analyze(name, set())
        for name, lang, lines in sorted(extra, key=lambda x: (not x[0].endswith("00_stata_setup.do"), x[0])):
            self.patterns(name, lang, lines)
        self.refs = list(dict.fromkeys(self.refs))
        return self

    def add(self, name, lines, nodes):
        if name in self.units:
            body, prior = self.units[name]
            lines = [a or b for a, b in zip(body, lines)]
            nodes = sorted(prior + nodes, key=lambda n: n.line)
        self.units[name] = lines, nodes
        self.called[name] = {n.op for top in nodes for n in top.walk()}

    def analyze(self, name, stack, inherited=None):
        if name in stack:
            return {}, {}
        inherited = {k: v for k, v in (inherited or {}).items() if k in self.called[name]}
        if name in self.exports and all(self.ambient[name].get(k) == v for k, v in inherited.items()):
            return self.exports[name]
        for key, value in inherited.items():
            if key in self.ambient[name] and self.ambient[name][key] != value:
                self.errors.append((name, 0, "ambiguous_source_wrapper", key))
            self.ambient[name][key] = value
        lines, nodes = self.units[name]
        env, wrappers = {}, self.ambient[name].copy()
        supplied = parameter_values(nodes)
        fixture_calls = defaultdict(set)
        payloads = set()
        layers = set()
        first = len(self.refs)
        python_test = name.startswith("tests/") and name.endswith(".py")

        def visit(node, scope, funcs, parent="", key="", index=0, nested=False, arcgis=False):
            op = node.op
            if op == "COMMENT":
                self.comment(name, lines, node, scope)
                return
            if op == "assign" and len(node.args) == 2:
                lhs, rhs = node.args
                label = member(lhs)
                start = len(self.refs)
                visit(rhs, scope, funcs, op, label)
                bind(label, rhs, scope, funcs)
                if rhs.op == "function" and funcs.get(label) == UNKNOWN:
                    body = rhs.args[-1]
                    if body.op == "block" and len(body.args) == 1:
                        body = body.args[0]
                    # A single unresolved join already identifies the unknown
                    # root. Competing return paths require a separate review.
                    single = (body.op in JOIN and body.args and body.args[-1].text == "..."
                              and not any(n.op == "return" for n in local_nodes(body)))
                    if not (single and any(r.line == body.line and r.expression == body.source(lines)
                                           and UNKNOWN in r.path for r in self.refs[start:])):
                        self.refs.append(reference(name, lines, rhs, "input", UNKNOWN,
                                                   "ambiguous_wrapper", True))
                return
            if op == "function":
                funcs = funcs.copy()
                scope = function_scope(node, scope, funcs, supplied)
                if key and name.endswith(".py"):
                    body = node.args[-1]
                    forwarded = set()
                    for proc in local_nodes(body):
                        argv = temp_command(proc, scope, funcs)
                        if argv:
                            forwarded.add(argv)
                            for arg in argv.args:
                                if arg.op == "spread" and arg.args:
                                    forwarded.add(arg.args[0])
                    for i, param in enumerate(node.params):
                        uses = {n for n in body.walk() if n.op == "id" and n.text == param}
                        if uses and uses <= forwarded:
                            fixture_calls[key].add((i, param))
            if op in {"source", "sys.source"}:
                source = source_name(node, scope, funcs, name, self.units)
                if source:
                    self.sources[name].add(source)
                    variables, imported = self.analyze(source, stack | {name}, funcs)
                    scope.update(variables)
                    funcs.update(imported)
                elif node.args and re.search("config", node.args[0].source(lines), re.I):
                    self.errors.append((name, node.line, "unresolved_source", node.source(lines)))

            build = op in BUILD or op in funcs
            if python_test:
                payloads.update(payload_nodes(temp_command(node, scope, funcs)))
                for i, param in (fixture_calls.get(op, ()) if not node.receiver else ()):
                    position = node.names.index(param) if param in node.names else i
                    if position < len(node.args):
                        payloads.update(payload_nodes(node.args[position]))
            if node.receiver:
                visit(node.receiver, scope, funcs, op, index=-1)
            if parent in PROBE and op in {"id", "member"} and scope.get(member(node) + "[]"):
                for value in scope[member(node) + "[]"]:
                    path = data_path(value)
                    if path is not None or (UNKNOWN in value and not outside(value)):
                        self.refs.append(reference(name, lines, node, "input", path or UNKNOWN,
                                                   parent, True, True, True))
                return
            if not nested and (build or op in {"id", "member", "index", "str"}):
                value = as_path(node, scope, funcs)
                direct = "output" if node.write_target else usage(parent, key, index)
                if arcgis and parent in ARCGIS_OUTPUT and not key:
                    direct = "output" if index == ARCGIS_OUTPUT[parent] else "input"
                if OPTION in value:
                    value = value.replace(OPTION, "")
                    if direct or build:
                        self.refs.append(reference(name, lines, node, direct or "input", UNKNOWN,
                                                   "override", True, True, parent in PROBE))
                path = data_path(value)
                role = direct or ("output" if OUT.search(key) else "input")
                computed = build and (op not in ("here", "root_path") or
                                      any(n.op != "str" for n in node.args))
                fallback = parent in PROBE
                logic = fallback or parent == "message" or (not direct and parent not in {
                    "assign", "list", "function", "block", "group", "c", ""
                })
                if op == "str" or build:
                    sql = list(direct_sql(value))
                    if sql:
                        for kind, target, offset in sql:
                            at = node
                            if node.op == "str" and offset and node.line + offset <= node.end:
                                at = Node("str", node.line + offset, node.line + offset)
                            if node in payloads and "data/" in value and relative_payload(value):
                                kind = "fixture"
                            self.refs.append(reference(name, lines, at, kind, target, "sql", build))
                        return
                if path is not None and (op != "str" or value != "data"):
                    if value.endswith("/" + UNKNOWN) and node.args and node.args[-1].text == "...":
                        path = path.removesuffix("/" + UNKNOWN)
                        role, parent = "input", "wrapper"
                    if value.startswith(TEMP) and not temporary(value):
                        self.refs.append(reference(name, lines, node, role, UNKNOWN, "path_escape", True))
                    if (temporary(value) or (python_test and temporary_option(value))
                            or (node in payloads and value.startswith("data/") and relative_payload(value))):
                        role = "fixture"
                    if build or op == "str" or direct or logic:
                        operation = "path_div" if parent == "assign" and op == "path_div" else parent or op
                        ref = reference(name, lines, node, role, path, operation,
                                        computed or bool(DYNAMIC.search(path)), logic, fallback)
                        if (arcgis and parent in ARCGIS_DATASET and layer_container(ref)
                                and not DYNAMIC.search(path) and ".." not in path.split("/")):
                            layers.add(path)
                            ref = database_reference(ref)
                        self.refs.append(ref)
                elif op == "str":
                    payload = node in payloads and relative_payload(value)
                    self.refs.extend(embedded(name, lines, node, node.source(lines), payload=payload))
                elif parent == "ggsave" and direct and UNKNOWN in value and not outside(value):
                    self.refs.append(reference(name, lines, node, role, value, parent, True))
                elif build and value == UNKNOWN and (direct or op in {"here", "root_path", "file.path"}):
                    self.refs.append(reference(name, lines, node, role, value, parent or op, True,
                                               logic, fallback))
                elif build and value.startswith(UNKNOWN + "/") and (
                        op in funcs or RELATIVE_DATA.match(value[2:]) or FILE_HINT.search(value) or direct or
                        (op in JOIN and UNKNOWN in value[2:] and not node.arithmetic) or
                        re.search(r"(?i)(?:data|input|output|lookup|root|sas|processed)_?(?:dir|path)?$",
                                  member(node.args[0]) if node.args else "")):

                    self.refs.append(reference(name, lines, node, role, value, parent or op, True,
                                               logic, fallback))
                elif direct and op in {"id", "member", "index"} and not outside(value) and UNKNOWN in value and (
                        node.write_target or fallback or
                        re.search(r"(?i)(?:_paths?|_files?|_dirs?|^path$|^file$)$", member(node)) or
                        (index == 0 and parent in {"save_as", "read_parquet", "open_dataset", "read.csv", "readRDS",
                                                   "read_csv", "readLines", "fread", "import", "read_excel"}) or
                        (index == 1 and parent in {"write_parquet", "saveRDS", "write_csv", "fwrite"})):
                    self.refs.append(reference(name, lines, node, role, UNKNOWN, parent, True,
                                               logic, fallback))

            if op in {"file.copy", "file.rename"}:
                positional = (key for key in ("from", "to") if key not in node.names)
            for i, arg in enumerate(node.args):
                label = node.names[i] if i < len(node.names) else ""
                if op == "ggsave" and i == 0 and not label and "filename" in node.names:
                    label = "plot"
                if op in {"file.copy", "file.rename"} and not label:
                    label = next(positional, "")
                hidden = nested or build or op in {"member", "index"}
                if arg.write_target or usage(op, label, i):
                    hidden = False
                if arg.op not in BUILD | funcs.keys() | {"member", "index", "id", "str"}:
                    if op in PROBE and not outside(as_path(arg, scope, funcs)):
                        self.refs.append(reference(name, lines, arg, "input", UNKNOWN, op, True, True, True))
                    elif op == "ggsave" and usage(op, label, i) and not outside(as_path(arg, scope, funcs)):
                        self.refs.append(reference(name, lines, arg, "output", UNKNOWN, op, True))
                visit(arg, scope, funcs, op, label, i, hidden, node.arcpy)

        for node in nodes:
            visit(node, env, wrappers)
        aliases = set(payload_bindings(nodes, payloads, lines)) if payloads else set()
        if aliases or layers:
            for i in range(first, len(self.refs)):
                ref = self.refs[i]
                if ref.file != name:
                    continue
                if ref.operation == "assign" and (ref.line, ref.expression) in aliases:
                    self.refs[i] = replace(ref, role="fixture")
                elif ref.operation in {"assign", "path_div"} and ref.path in layers:
                    self.refs[i] = database_reference(ref)
        self.exports[name] = env, wrappers
        return env, wrappers

    def comment(self, name, lines, node, env):
        self.refs.extend(embedded(name, lines, node, node.text, historical=True))
        matches = re.finditer(r"(?:here|file\.path|root_path|join)\s*\(([^)]*)", node.text)
        for match in matches:
            values = [v.strip().strip("'\"") for v in match[1].split(",")]
            if not values:
                continue
            values[0] = env.get(values[0], values[0])
            path = data_path("/".join(values))
            if path:
                self.refs.append(reference(name, lines, node, "historical", path, "comment"))

    def patterns(self, name, lang, lines):
        if lang == "do":
            inside = False
            self.block_comments[name] = set()
            for number, line in enumerate(lines, 1):
                if inside and "*/" not in line:
                    self.block_comments[name].add(number)
                if line.strip().startswith("/*"):
                    inside = True
                if "*/" in line:
                    inside = False
        if lang == "csv":
            reader = csv.DictReader(lines)
            for row in reader:
                n = reader.line_num
                path = data_path(row.get("path", ""))
                if path is None:
                    self.errors.append((name, n, "catalog_path", row.get("path", "")))
                else:
                    self.refs.append(reference(name, lines, Node("", n, n), "input", path, "catalog"))
            return
        local = {}
        for n, text in enumerate(lines, 1):
            at = Node("", n, n)
            if lang == "sql":
                for role, path, _ in direct_sql(text):
                    self.refs.append(reference(name, lines, at, role, path, "sql"))
                continue
            if text.lstrip().startswith(("*", "//", "#", "%")):
                self.refs.extend(embedded(name, lines, at, text, historical=True))
                continue
            write = re.search(r"\b(?:export|save(?:old)?|write(?:table|matrix)?|mkdir|copy|outfile)\b",
                              text.split("%")[0], re.I)
            role = "output" if write else "input"
            command = re.match(r"\s*(global|local)\s+(\w+)\s+", text)
            for item in re.finditer(r"""(["'])(.*?)\1""", text):
                value = item[2]
                value = re.sub(r"\$\{?(\w+)\}?", lambda m: self.globals.get(m[1], UNKNOWN), value)
                value = re.sub(r"\x60(\w+)'", lambda m: local.get(m[1], UNKNOWN), value)
                if command:
                    store = self.globals if command[1] == "global" else local
                    store[command[2]] = value
                path = data_path(value)
                if path is None and UNKNOWN in value and re.search(r"data\b", item[2], re.I):
                    path = value
                if path is None:
                    continue
                self.refs.append(reference(name, lines, at, role, path, "assign" if command else lang,
                                           value != item[2], bool(re.search(r"\b(?:if|confirm)\b", text))))
