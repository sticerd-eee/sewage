"""Synthetic old checks for the local path editor and its replay safeguards."""

import csv
import hashlib
import io
import os
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from update_paths import CATALOG, RETIRED, Translation, constant, main, source


HEADER = "file line end role path operation expression fingerprint disposition".split()
OLD = "processed/a.csv"
NEW = "processed/topic/b.csv"
MAPPING = ("old_path\tnew_path\tunit\n" + OLD + "\t" + NEW + "\tfile\n"
           "raw/source\traw/group/source\tfolder\n")
FILE = "scripts/R/example.R"
EXPR = 'here::here("data", "processed", "a.csv")'


class TestUpdate(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name).resolve()
        self.refs = []
        self.mapping = self.put("mapping.tsv", MAPPING)
        self.evidence = self.root / "preview"
        self.args = ["--root", str(self.root), "--mapping", "mapping.tsv",
                     "--references", "references.tsv", "--evidence", "preview"]

    def put(self, file, text):
        path = self.root / file
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(text.encode())
        return path

    def ref(self, file=FILE, expr=EXPR, path=OLD, line=1, role="input", op="assign", rule=""):
        text = (self.root / file).read_bytes().decode().splitlines()[line-1]
        fingerprint = hashlib.sha256(text.encode()).hexdigest()
        self.refs.append([file, line, line + expr.count("\n"), role, path, op, expr, fingerprint, rule])

    def save(self):
        with (self.root / "references.tsv").open("w", newline="", encoding="utf-8") as handle:
            writer = csv.writer(handle, delimiter="\t")
            writer.writerow(HEADER)
            writer.writerows(self.refs)

    def invoke(self, apply=False, expected=0):
        log = io.StringIO()
        with redirect_stdout(log), redirect_stderr(log):
            result = main(self.args + (["--apply"] if apply else []))
        self.assertEqual(result, expected, log.getvalue())

    def report(self, name):
        with (self.evidence / (name + ".tsv")).open(encoding="utf-8", newline="") as handle:
            return list(csv.DictReader(handle, delimiter="\t"))

    def test_exact_edits_replay_and_newlines(self):
        nested = 'file.path(\n  here::here("data", "raw"), "source", "year=2020")'
        comment = "# data/processed/a.csv"
        text = 'label <- "a.csv"; p <- ' + EXPR + "\n" + nested + "\n" + comment
        path = self.put(FILE, text.replace("\n", "\r\n", 2))
        path.chmod(0o755)
        self.ref()
        self.ref()
        self.ref(expr=nested, path="raw/source/year=2020", line=2)
        self.ref(expr=comment, line=4, role="historical", op="comment")
        self.save()
        self.invoke()
        self.assertEqual(len(self.report("operations")), 3)
        self.assertEqual(path.read_bytes(), text.replace("\n", "\r\n", 2).encode())
        self.invoke(expected=2)
        self.invoke(apply=True)
        result = path.read_bytes()
        self.assertEqual(result.count(b"\r\n"), 2)
        self.assertIn(b'"year=2020")\n# data/', result)
        self.assertFalse(result.endswith(b"\n"))
        self.assertIn(b'label <- "a.csv"', result)
        self.assertIn(b'"topic", "b.csv"', result)
        self.assertIn(b'"group", "source", "year=2020"', result)
        self.assertTrue(result.endswith(b"# data/processed/topic/b.csv"))
        self.assertTrue(path.stat().st_mode & 0o100)
        self.invoke(apply=True, expected=2)

    def test_dated_source_comment_preserves_original_location(self):
        file = "docs/reports/example/report_objects.R"
        text = "# Source: data/processed/a.csv (read 2026-10-10)."
        self.put(file, text)
        self.ref(file=file, expr=text, role="historical", op="comment")
        self.save()
        self.invoke()
        self.assertEqual(self.report("operations"), [])
        self.assertEqual(self.report("excluded")[0]["reason"], "dated source record")

    def test_constant_forms_and_indirect_uses(self):
        layout = Translation(self.mapping)
        for expr, wanted in [
            ('"data/processed/a.csv"', '"data/processed/topic/b.csv"'),
            ("root_path('data/processed/a.csv')", "root_path('data/processed/topic/b.csv')"),
            ('file.path(CONFIG$processed_dir, "a.csv")',
             'file.path(CONFIG$processed_dir, "topic", "b.csv")'),
            ('file.path("data", file.path("processed", "a.csv"))',
             'file.path("data", file.path("processed", "topic", "b.csv"))'),
            ('file.path(dir, x)', None),
            ('paste0("data/processed/", "a.csv")', None),
            ('"processed/a.csv"', None),
            ('"other/data/processed/a.csv"', None),
            ('"data/processed/a.csv.bak"', None),
            ('"data/processed/a.csv" + suffix', None),
        ]:
            with self.subTest(expr=expr):
                self.assertEqual(constant(expr, OLD, NEW, layout), wanted)
        self.assertEqual(layout.translated(OLD + ".prev"), NEW + ".prev")

    def test_catalog_documents_and_dated_prose(self):
        catalog = "x,data/processed/a.csv,description a.csv"
        self.put(CATALOG, "source_id,path,note\n" + catalog)
        self.ref(CATALOG, catalog, line=2, op="catalog")
        report = "docs/reports/old.qmd"
        prose = "# data/processed/a.csv"
        self.put(report, prose + "\n\x60\x60\x60{r}\n" + EXPR + "\n\x60\x60\x60\n")
        self.ref(report, prose, role="historical", op="comment")
        self.ref(report, line=3)
        self.put("README.md", "\x60data/processed/a.csv\x60 and \x60a.csv\x60")
        self.save()
        self.invoke()
        self.assertEqual(len(self.report("excluded")), 1)
        self.invoke(apply=True)
        self.assertTrue((self.root / report).read_text().startswith(prose))
        self.assertIn("b.csv", (self.root / report).read_text())
        self.assertIn("data/" + NEW + ",description a.csv", (self.root / CATALOG).read_text())
        self.assertEqual((self.root / "README.md").read_text(),
                         "\x60data/processed/topic/b.csv\x60 and \x60a.csv\x60")

    def test_manual_uses_and_retired_sources(self):
        self.put(FILE, EXPR + " + " + EXPR + "\nx\n" + EXPR + "\n" + EXPR)
        self.ref()
        self.ref(expr="x", line=2)
        self.ref(line=3, rule="runtime:review")
        self.ref(line=4)
        self.refs[-1][-2] = "stale"
        self.refs.append([next(iter(RETIRED)), 1, 1, "input", OLD, "assign", EXPR, "old", ""])
        for name in ("book/hedonic_regs.qmd", "scripts/R/_archive/example.R"):
            self.put(name, EXPR)
            self.ref(name)
        self.save()
        self.invoke()
        self.assertEqual(len(self.report("excluded")), 2)
        self.assertEqual(len(self.report("manual")), 5)
        self.assertEqual(self.report("operations"), [])

    def test_replay_checks_every_input_before_writing(self):
        for file in (FILE, "tests/later.R"):
            self.put(file, EXPR)
            self.ref(file)
        self.save()
        self.invoke()
        for file in ("tests/later.R", "mapping.tsv", "references.tsv",
                     "preview/operations.tsv", "preview/manual.tsv"):
            path = self.root / file
            before = path.read_bytes()
            path.write_bytes(before + b"\n")
            self.invoke(apply=True, expected=2)
            self.assertEqual((self.root / FILE).read_text(), EXPR)
            path.write_bytes(before)

    def test_reject_escapes_generated_pages_and_links(self):
        for name in ("scripts/../outside.R", "data/script.R", "scripts/data/test.R",
                     "docs/plan.R", "book/_site/script.py", "book/index.html",
                     "scripts/data_paths/path_rules.py", "/scripts/test.R", "book/file.csv"):
            with self.subTest(name=name), self.assertRaises(ValueError):
                source(self.root, name)
        path = self.put(FILE, EXPR)
        self.ref()
        self.save()
        (self.root / "book").symlink_to(path.parent, target_is_directory=True)
        with self.assertRaises(ValueError):
            source(self.root, "book/example.R")
        self.invoke()
        os.link(path, self.root / "alias")
        self.invoke(apply=True, expected=2)
        self.assertEqual(path.read_text(), EXPR)

    def test_mapping_conflicts_and_protected_paths(self):
        for row in ("processed/other\tprocessed/topic/B.csv", "processed/a.csv\tprocessed/other",
                    "raw/lexis_nexis/x\traw/other", "processed/x\tprocessed/../outside",
                    "processed/x\tprocessed/a.csv", 'processed/x\tprocessed/quote"'):
            self.put("mapping.tsv", MAPPING + row + "\tfile\n")
            with self.assertRaises(ValueError):
                Translation(self.mapping)


if __name__ == "__main__":
    unittest.main()
