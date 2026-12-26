"""Check before-run requirements separately from temporary publication state."""

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

from path_extractor import Ref
from path_rules import Layout, lifecycle_reviews
from test_check_paths import make


class TestLifecycle(unittest.TestCase):
    def setUp(self):
        self.root = Path(tempfile.mkdtemp(prefix="audit_use_"))
        self.file = "scripts/R/06_build/example.R"
        self.ref = Ref(self.file, 1, 1, "input", "processed/.a.csv.candidate", "read.csv",
                       True, False, False, "target", "key")
        self.scan = SimpleNamespace(digests={self.file: "digest"}, units={})
        self.layout = Layout.__new__(Layout)
        self.layout.old = True
        self.layout.live = False
        self.layout.files = {"processed/a.csv"}
        self.layout.dirs = {"processed"}
        self.layout.mapping = {"processed/a.csv": "processed/b/a2.csv"}
        self.layout.units = {"processed/a.csv": "file"}
        self.layout.manifest = {"processed/a.csv": {"producing_script": self.file}}
        self.layout.roots = {"processed"}
        self.layout.folders = set()

    def review(self, ref, kind, code, name="example", proof_digest="digest"):
        self.scan.units[self.file] = ([code], [])
        head = ("file line fingerprint expression operations path role source_sha256 kind anchor "
                "proof_file proof_line proof_sha256 proof_reason reviewer")
        entry = [self.file, "1", "key", "target", ref.operation, ref.path, "input", "digest",
                 kind, "processed/a.csv", self.file, "1", proof_digest, "Producer verified", "peer"]
        data = make(self.root, name + ".tsv", head.replace(" ", "\t") + "\n" + "\t".join(entry) + "\n")
        issues = []
        matched = lifecycle_reviews(self.scan, [ref], data, issues)
        self.layout.validate([ref], {}, issues, matched)
        return {issue[2] for issue in issues}

    def test_candidate_and_startup(self):
        ref = self.ref
        write = "arrow::write_parquet(table, candidate)"
        self.assertFalse(self.review(ref, "candidate", write))
        self.assertEqual(self.layout.translated(ref.path), "processed/b/.a2.csv.candidate")
        self.assertIn("missing_input", self.review(ref, "required", write, "startup"))
        self.assertIn("missing_input", self.review(ref, "candidate", "read.csv(target)", "reader"))
        self.assertIn("stale_lifecycle", self.review(ref, "candidate", write, "changed", "bad"))
        wrong = replace(ref, path="processed/.b.csv.candidate")
        self.assertIn("invalid_lifecycle_proof", self.review(wrong, "candidate", write, "wrong"))
        self.layout.units.clear()
        self.assertIn("unmapped_lifecycle_anchor", self.review(ref, "candidate", write, "unmapped"))

    def test_recovery(self):
        ref = replace(self.ref, path="processed/a.csv.prev", operation="file.exists", fallback=True)
        restore = "isTRUE(rename_path(previous_path, output_path))"
        self.assertFalse(self.review(ref, "backup", restore))
        self.assertEqual(self.layout.translated(ref.path), "processed/b/a2.csv.prev")
        self.assertIn("invalid_lifecycle_proof", self.review(ref, "backup", "unlink(previous_path)", "bad"))
        self.layout.files.add(ref.path)
        self.assertIn("pending_recovery", self.review(ref, "backup", restore, "present"))

    def test_expected_absence(self):
        ref = replace(self.ref, path="processed/audit.csv", operation="file.exists", fallback=True)
        code = "!any(file.exists(diags))"
        self.assertFalse(self.review(ref, "absence", code))
        self.assertIn("missing_input", self.review(ref, "absence", "file.exists(path)", "positive"))
        self.layout.files.add(ref.path)
        self.assertIn("unexpected_presence", self.review(ref, "absence", code, "present"))
