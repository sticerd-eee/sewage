"""Runtime rules only cover reviewed writers and their exact mapped targets."""

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
import csv
import re
import tempfile
import unittest

from path_extractor import Ref, UNKNOWN
from path_rules import Layout, compare_sets, is_dynamic
from runtime_paths import check_inventory, check_writer, constructor, runtime_name, runtime_reviews
from test_check_paths import make


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        folder = Path(tempfile.mkdtemp(prefix="delivery_review_"))
        self.file = "scripts/python/01_data_ingestion/download_lexis_nexis_candidate_articles.py"
        self.root = "raw/lexis_nexis/candidate_articles"
        self.logs = [self.root + "/deliveries_" + name + ".csv" for name in ("one", "two")]
        self.block = self.root + "/blocks.csv"
        self.code = [
            'ROOT = here("data/raw/lexis_nexis/candidate_articles")',
            'for path in ROOT.glob("deliveries_*.csv"): read_rows(path)',
            'blocks = read_rows(ROOT / "blocks.csv")',
            'confirm(page, block["source"], start, end, count)',
            'name = f"{block[\'source\']}/{start}_{end}.zip"',
            'downloads[0].save_as(target)',
            'article_files(ROOT / name)']
        self.scan = SimpleNamespace(sources={}, units={self.file: (self.code, [])},
                                    digests={self.file: "source"})
        self.layout = Layout.__new__(Layout)
        self.layout.files = {self.block, *self.logs, self.root + "/sub/deliveries_nested.csv",
                             self.root + "/failed_articles_one.csv"}
        self.layout.old, self.layout.live = True, False
        self.layout.folders = {"raw/lexis_nexis"}
        self.layout.dirs = {self.root}
        self.layout.mapping, self.layout.units = {}, {}
        self.layout.roots, self.layout.allowed = set(), set()
        self.layout.manifest = {"raw/lexis_nexis": {"producing_script": "none"}}
        root = Ref(self.file, 1, 1, "input", self.root, "assign", True, False, False,
                   "ROOT", "key", "Root")
        glob = replace(root, line=2, operation="glob")
        log = replace(glob, operation="read_rows", expression="path", review="Reviewed log")
        self.refs = [root, glob, replace(log, path=self.logs[0]), replace(log, path=self.logs[1]),
                     replace(log, line=3, path=self.block, expression='ROOT / "blocks.csv"')]
        self.table = folder / "runtime.tsv"
        with self.table.open("x", newline="") as stream:
            for n, op, role, expr in [(6, "save_as", "output", "target"),
                                      (7, "article_files", "input", "ROOT / name")]:
                ref = replace(root, line=n, operation=op, role=role, expression=expr,
                              path=self.root + "/\uFFFD/\uFFFD_\uFFFD.zip", review="")
                self.refs.append(ref)
                row = dict(file=self.file, line=n, fingerprint="key", operation=op, role=role,
                           path=ref.path, expression=expr, source_sha256="source", anchor=self.root,
                           producer=self.file, producer_sha256="source", binding=1,
                           constructor=self.file, constructor_sha256="source", start=4, end=5,
                           writer=self.file, writer_sha256="source", write_line=6, kind="delivery",
                           member="root", reason="A fresh delivery.", binding_count=1, config_sha256="")
                if n == 6:
                    writer = csv.DictWriter(stream, fieldnames=list(row), delimiter="\t")
                    writer.writeheader()
                writer.writerow(row)

    def check(self):
        issues = []
        refs = runtime_reviews(self.scan, self.refs, self.table, self.layout, issues)
        self.layout.validate(refs, {}, issues)
        return [(line, code) for _, line, code, _ in issues]

    def test_only_direct_delivery_logs_count(self):
        self.assertEqual(self.check(), [])
        self.layout.files.add(self.root + "/deliveries_extra.csv")
        self.assertEqual(self.check(), [(2, "delivery_glob_changed")])

    def test_block_list_remains_required(self):
        self.layout.files.remove(self.block)
        self.assertEqual(self.check(), [(3, "missing_input")])

    def test_wrong_call_cannot_cover_a_missing_binding(self):
        self.refs[2] = replace(self.refs[2], line=3)
        self.assertEqual(self.check(), [(2, "delivery_glob_changed")])

    def test_unrelated_argument_on_listing_line(self):
        self.refs[2] = replace(self.refs[2], expression="other_path")
        self.assertEqual(self.check(), [(2, "delivery_glob_changed")])

    def test_missing_log_fails_inventory_and_listing(self):
        self.layout.files.remove(self.logs[1])
        self.assertCountEqual(self.check(), [(2, "missing_input"), (2, "delivery_glob_changed")])

    def test_changed_glob_needs_review(self):
        self.code[1] = self.code[1].replace("deliveries_", "other_")
        self.assertIn("unverified_delivery_glob", {code for _, code in self.check()})


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        self.base = Path(tempfile.mkdtemp(prefix="runtime_rules_"))
        self.file = "scripts/R/02_clean/clean.R"
        self.path = "processed/sales.parquet"
        self.layout = SimpleNamespace(old=True, files={self.path}, dirs=set(), folders=set(),
                                      units={self.path: "file"},
                                      manifest={self.path: {"producing_script": self.file}})
        self.code = [
            'out = here("data","processed","sales_candidate.parquet")',
            'stage_path <- tempfile(pattern=paste0(".",basename(path),"-"),',
            'tmpdir=dirname(path), fileext=".parquet")',
            'arrow::write_parquet(table, stage_path)',
            'if (!file.rename(stage_path, path)) stop()']
        self.scan = SimpleNamespace(sources={}, units={self.file: (self.code, [])},
                                    digests={self.file: "source"})
        self.ref = Ref(self.file, 4, 4, "output", UNKNOWN, "write_parquet",
                       True, False, False, "stage_path", "fingerprint")
        self.target = replace(self.ref, line=1, operation="list",
                              path="processed/sales_candidate.parquet")

    def reviewed(self, name, **updates):
        row = dict(file=self.file, line=4, fingerprint="fingerprint", operation="write_parquet",
                   role="output", path=UNKNOWN, expression="stage_path", source_sha256="source",
                   anchor=self.path, producer=self.file, producer_sha256="source", binding=1,
                   constructor=self.file, constructor_sha256="source", start=2, end=3,
                   writer=self.file, writer_sha256="source", write_line=4, kind="candidate",
                   member="root", reason="The candidate is promoted after the write.",
                   binding_count=1, config_sha256="")
        row.update(updates)
        table = self.base / name
        with table.open("x", newline="") as stream:
            out = csv.DictWriter(stream, fieldnames=list(row), delimiter="\t")
            out.writeheader()
            out.writerow(row)
        issues = []
        refs = runtime_reviews(self.scan, [self.ref, self.target], table, self.layout, issues)
        return refs[0], {issue[2] for issue in issues}

    def test_signed_chain(self):
        ref, errors = self.reviewed("valid")
        self.assertFalse(errors)
        self.assertEqual(ref.path, self.path)
        self.assertEqual(ref.disposition, "runtime:candidate:root")
        self.assertFalse(is_dynamic(ref))
        for name, changes in (("bad_parent", dict(anchor="other/sales.parquet")),
                              ("stale", dict(writer_sha256="old")),
                              ("wrong_use", dict(operation="read_parquet")),
                              ("missing", dict(binding_count=2))):
            ref, errors = self.reviewed(name, **changes)
            self.assertTrue(errors)
            self.assertTrue(is_dynamic(ref))
        self.layout.files.clear()
        self.assertIn("invalid_runtime_inventory", self.reviewed("absent")[1])

    def test_unrelated_write_and_wrong_directory(self):
        self.code[3] = "arrow::write_parquet(table, final_path)"
        self.assertIn("invalid_runtime_proof", self.reviewed("unrelated")[1])
        self.code[3] = "arrow::write_parquet(table, stage_path)"
        self.code[2] = 'tmpdir=dirname(other),fileext=".parquet")'
        self.assertIn("invalid_runtime_proof", self.reviewed("wrong")[1])
        code = ('parent_dir <- dirname(output_path)\n'
                'tempfile(pattern = paste0(".", basename(output_path), ".stage-"), tmpdir = parent_dir)')
        self.assertTrue(constructor("prior", code, "processed/market"))
        self.assertFalse(constructor("prior", code.replace("dirname(output_path)", "dirname(other)"),
                                     "processed/market"))

    def test_patterns_are_local(self):
        rule = runtime_name(self.path, "candidate")
        self.assertTrue(re.fullmatch(rule, "processed/.sales_candidate.parquet-1cD3.parquet"))
        for bad in ["elsewhere/.sales_candidate.parquet-1cD3.parquet",
                    "processed/.sales_candidate.parquet-../x.parquet",
                    "processed/.sales_candidate.parquet-.parquet", "processed/sales.parquet"]:
            self.assertFalse(re.fullmatch(rule, bad))
        rule = runtime_name("processed/sales", "characteristics", "fragment")
        self.assertTrue(re.fullmatch(rule, "processed/.sales.stage-818/radius=500/part-0.parquet"))
        self.assertFalse(re.fullmatch(rule, "processed/.sales.stage-818/radius=200/part-0.parquet"))
        self.assertFalse(re.fullmatch(rule, "processed/.sales.stage-abc/radius=250/part-0.parquet"))

    def test_runtime_counts(self):
        ref, errors = self.reviewed("valid")
        self.assertFalse(errors)
        body = f"{self.file}\toutput\t{self.path}\twrite_parquet\t{ref.disposition}\n"
        table = make(self.base, "before", "file\trole\tpath\toperation\tdisposition\n" + body * 2)
        issues = []
        compare_sets(table, [ref], SimpleNamespace(translated=lambda p: p), issues)
        self.assertEqual([x[2] for x in issues], ["runtime_count_changed"])

    def test_partition_members(self):
        a = "processed/sales"
        self.layout.dirs = self.layout.folders = {a}
        self.layout.units[a] = "folder"
        self.layout.manifest[a] = {}
        self.layout.files = {f"{a}/radius={r}/part-0000000001-0.parquet" for r in (250, 500, 1000)}
        self.assertTrue(check_inventory(self.layout, a, "study"))
        self.layout.files.add(a + "/radius=250/extra.parquet")
        self.assertFalse(check_inventory(self.layout, a, "study"))
        self.assertFalse(check_writer("study", ["wrong", "arrow::write_dataset("], 2))

    def test_acquisition(self):
        parent = "raw/edm"
        anchor = parent + "/raw_api_responses/abc"
        self.layout.dirs = {anchor}
        self.layout.folders = {parent}
        self.layout.manifest[parent] = {}
        self.layout.files = {anchor + "/processed/250821_1700_abc.json.gz"}
        self.assertTrue(check_inventory(self.layout, anchor, "response"))
        for name in ("250821_1700_wrong.json.gz", "260231_2430_abc.json.gz",
                     "prefix_250821_1700_abc.json.gz"):
            self.layout.files = {anchor + "/" + name}
            self.assertFalse(check_inventory(self.layout, anchor, "response"))
        root = "raw/lexis_nexis/candidate_articles"
        self.layout.dirs = {root}
        self.layout.manifest["raw/lexis_nexis"] = {}
        self.layout.changed = lambda path: False
        self.layout.files = {root + "/web/2024-02-29_2024-03-01.zip"}
        self.assertTrue(check_inventory(self.layout, root, "delivery"))
        for name in ("web/2024-03-02_2024-03-01.zip", "web/2024-02-30_2024-03-01.zip",
                     "other/2024-02-29_2024-03-01.zip"):
            self.layout.files = {root + "/" + name}
            self.assertFalse(check_inventory(self.layout, root, "delivery"))
