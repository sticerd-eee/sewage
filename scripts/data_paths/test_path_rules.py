"""Source reviews cannot create coverage or suppress unresolved data references."""

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

from path_extractor import Ref, UNKNOWN
from check_paths import retired_sources
from path_rules import apply_reviews, coverage, fits, is_dynamic
from test_check_paths import make


class TestReview(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="review_paths_"))
        self.ref = Ref("scripts/path.py", 1, 1, "input", "processed/a", "assign",
                       True, False, False, "path", "key")
        self.scan = SimpleNamespace(refs=[self.ref], digests={self.ref.file: "digest"}, units={})
        self.issues = []

    def mapping(self, path, role="read", style="local_wrapper"):
        return make(self.tmp, "map.csv", "data_path,role,file,line,branch_or_worktree,"
                    f"dynamic_suffix,style\ndata/{path},{role},{self.ref.file},1,main,0,{style}\n")

    def review(self):
        return make(self.tmp, "roles.tsv", "file\tline\tdata_path\texpected_role\tsource_role\t"
                    "reviewer\treason\tsource_sha256\n"
                    f"{self.ref.file}\t1\tdata/processed/a\twrite\toutput\tpeer\tWriter\tdigest\n")

    def test_retirement_only_applies_to_absent_reviewed_main_source(self):
        file = "scripts/R/testing/old.R"
        table = make(self.tmp, "retired.tsv", "file\tsource_sha256\treason\n"
                     f"{file}\tdigest\tOwner retired the comparison.\n")
        self.scan.refs = [replace(self.ref, path=UNKNOWN, file=file),
                          replace(self.ref, path=UNKNOWN)]
        retired = retired_sources(self.tmp, {file: "digest"}, table)
        refs = apply_reviews(self.scan, [], "main", self.issues, retired=retired)
        self.assertEqual([r.role for r in refs], ["historical", "input"])
        self.assertEqual([e[0] for e in self.issues], [self.ref.file])
        errors = []
        apply_reviews(self.scan, [], "old", errors, retired=retired)
        self.assertEqual(len(errors), 2)
        with self.assertRaises(ValueError):
            retired_sources(self.tmp, {file: "other"}, table)
        make(self.tmp, file, "x <- 1")
        with self.assertRaises(ValueError):
            retired_sources(self.tmp, {file: "digest"}, table)

    def test_prefix_leaves_unresolved_filename(self):
        self.scan.refs = [replace(self.ref, path="processed/a/" + UNKNOWN)]
        coverage(self.scan, self.mapping("processed/a"), self.issues)
        self.assertFalse(self.issues)
        apply_reviews(self.scan, [], "old", self.issues)
        self.assertEqual(self.issues[0][2], "unresolved")
        self.assertFalse(fits("processed/" + UNKNOWN, "processed/"))
        self.assertTrue(fits("raw/rain" + UNKNOWN + "/a.nc", "raw/rain/a.nc"))

    def test_wrong_prefix(self):
        self.scan.refs = [replace(self.ref, path="processed/b/" + UNKNOWN)]
        coverage(self.scan, self.mapping("processed/a"), self.issues)
        self.assertEqual(self.issues[0][2], "coverage_missing")

    def test_python_separator(self):
        coverage(self.scan, self.mapping("processed/ / /a", style="var_dir_join"), self.issues)
        self.assertFalse(self.issues)

    def test_binding(self):
        mapping = self.mapping("processed/a", "write")
        review = self.review()
        result = coverage(self.scan, mapping, self.issues, review)
        self.assertEqual(result[0][5], "reviewed_binding")
        self.assertFalse(self.issues)
        self.scan.refs = [replace(self.ref, operation="read_csv")]
        coverage(self.scan, mapping, self.issues, review)
        self.assertEqual(self.issues[-1][2], "coverage_role_conflict")
        self.scan.refs = []
        coverage(self.scan, mapping, self.issues, review)
        self.assertEqual(self.issues[-1][2], "coverage_missing")

    def test_text_is_not_a_read(self):
        self.scan.refs = [replace(self.ref, operation="text")]
        mapping = self.mapping("processed/a")
        coverage(self.scan, mapping, self.issues)
        self.assertEqual(self.issues[0][2], "coverage_role_conflict")
        review = make(self.tmp, "labels.tsv", "file\tline\tdata_path\texpected_role\tsource_role\t"
                      "reviewer\treason\tsource_sha256\n"
                      f"{self.ref.file}\t1\tdata/processed/a\tread\tdocumentation\tpeer\tLabel\tdigest\n")
        errors = []
        result = coverage(self.scan, mapping, errors, review)
        self.assertEqual(result[0][5], "reviewed_label")
        self.assertFalse(errors)

    def test_directory_requires_two_uses(self):
        mapping = self.mapping("processed/a", "write")
        review = make(self.tmp, "dir.tsv", "file\tline\tdata_path\texpected_role\tsource_role\t"
                      "reviewer\treason\tsource_sha256\tinput_line\toutput_line\n"
                      f"{self.ref.file}\t1\tdata/processed/a\twrite\tboth\tpeer\tFolder\tdigest\t2\t3\n")
        self.scan.refs.append(replace(self.ref, line=2, operation="read_csv", path="processed/a/f"))
        coverage(self.scan, mapping, self.issues, review)
        self.assertEqual(self.issues[0][2], "unverified_directory_use")
        self.scan.refs.append(replace(self.ref, line=3, operation="write_csv", role="output",
                                      path="processed/a/g"))
        errors = []
        coverage(self.scan, mapping, errors, review)
        self.assertFalse(errors)

    def test_calls_sharing_an_argument(self):
        sales = replace(self.ref, operation="sales", path=UNKNOWN)
        rent = replace(self.ref, operation="rent", path=UNKNOWN)
        self.scan.refs = [sales, rent]
        header = "file\tline\tfingerprint\trole\tpath\treviewer\treason\texpression\tsource_sha256\toperations\n"
        item = self.ref.file + "\t1\tkey\tinput\tprocessed/{}\tpeer\tMarket\tpath\tdigest\t{}\n"
        table = make(self.tmp, "split.tsv", header + item.format("a", "sales") +
                     item.format("b", "rent"))
        result = apply_reviews(self.scan, [table], "old", self.issues)
        self.assertFalse(self.issues)
        self.assertEqual({r.operation: r.path for r in result},
                         {"sales": "processed/a", "rent": "processed/b"})
        common = make(self.tmp, "common.tsv", header + item.format("x", "sales,rent"))
        result = apply_reviews(self.scan, [common], "old", self.issues)
        self.assertFalse(self.issues)
        self.assertEqual([r.path for r in result], ["processed/x"] * 2)
        wrong = make(self.tmp, "wrong.tsv", header + item.format("x", "other"))
        result = apply_reviews(self.scan, [wrong], "old", self.issues)
        self.assertEqual(result, [sales, rent])
        self.assertEqual({i[2] for i in self.issues}, {"unmatched_operation", "unresolved"})
        self.scan.refs = [sales, replace(sales, end=2)]
        errors = []
        apply_reviews(self.scan, [table], "old", errors)
        self.assertIn("ambiguous_review", {i[2] for i in errors})

    def test_default_does_not_cover_override(self):
        default = replace(self.ref, operation="read_csv")
        override = replace(self.ref, operation="override", path=UNKNOWN)
        self.scan.refs = [default, override]
        header = "file\tline\tfingerprint\trole\tpath\treviewer\treason\texpression\tsource_sha256\toperations\n"
        item = self.ref.file + "\t1\tkey\tinput\tprocessed/a\tpeer\tDefault\tpath\tdigest\t"
        for op in ("", "read_csv"):
            table = make(self.tmp, "default" + op + ".tsv", header + item + op + "\n")
            errors = []
            result = apply_reviews(self.scan, [table], "old", errors)
            self.assertEqual(result, [default, override])
            self.assertIn("unresolved", {e[2] for e in errors})

    def test_override_preserves_direct_reads(self):
        override = replace(self.ref, operation="override", path=UNKNOWN)
        self.scan.refs = [override, replace(self.ref, operation="read_csv")]
        header = "file\tline\tfingerprint\trole\tpath\treviewer\treason\texpression\tsource_sha256\toperations\n"
        row = self.ref.file + "\t1\tkey\toutput\tprocessed/b\tpeer\tReviewed\tpath\tdigest\toverride\n"
        review = make(self.tmp, "override.tsv", header + row)
        apply_reviews(self.scan, [review], "old", self.issues)
        self.assertIn("unresolved", {e[2] for e in self.issues})
        self.scan.refs = [override, self.ref]
        errors = []
        refs = apply_reviews(self.scan, [review], "old", errors)
        self.assertFalse(errors)
        self.assertEqual({r.role for r in refs}, {"input", "output"})

    def test_alternatives_require_concrete_supported_calls(self):
        header = "file\tline\tfingerprint\texpression\trole\treviewer\treason\tsource_sha256\toperations\tconfiguration\n"
        scope = make(self.tmp, "options.tsv", header + self.ref.file +
                     "\t1\tkey\tpath\tunsupported\tpeer\tCustom root\tdigest\toverride\tDefault job\n")
        alt = replace(self.ref, operation="override", path=UNKNOWN)
        default = replace(self.ref, operation="read_csv")
        self.scan.refs = [alt, default]
        result = apply_reviews(self.scan, [], "old", self.issues, [scope])
        self.assertEqual(result[0].role, "unsupported")
        self.assertEqual(result[1], default)
        self.assertFalse(self.issues)
        for refs in [[alt], [alt, replace(default, role="output")],
                     [replace(alt, fallback=True), default], [replace(alt, operation="read_csv")]]:
            self.scan.refs = refs
            errors = []
            apply_reviews(self.scan, [], "old", errors, [scope])
            self.assertIn("unresolved", {e[2] for e in errors})

    def test_scope(self):
        scope = make(self.tmp, "scope.tsv", "file\tline\tfingerprint\texpression\trole\treviewer\t"
                     "reason\tsource_sha256\n"
                     f"{self.ref.file}\t1\tkey\tpath\tnon_data\tpeer\tLog\tdigest\n")
        ref = replace(self.ref, operation="open", path=UNKNOWN)
        self.scan.refs = [ref]
        reviewed, = apply_reviews(self.scan, [], "old", self.issues, [scope])
        self.assertFalse(is_dynamic(reviewed))
        self.assertFalse(self.issues)
        for invalid in [replace(ref, line=2), replace(ref, fingerprint="bad"),
                        replace(ref, expression="other"), replace(ref, path=UNKNOWN + "/processed/a"),
                        replace(ref, path="raw/" + UNKNOWN)]:
            self.scan.refs = [invalid]
            errors = []
            apply_reviews(self.scan, [], "old", errors, [scope])
            self.assertIn("unresolved", {e[2] for e in errors})
        self.scan.refs = [ref]
        self.scan.digests[ref.file] = "edited"
        apply_reviews(self.scan, [], "old", self.issues, [scope])
        self.assertEqual({e[2] for e in self.issues}, {"stale_scope_review", "unresolved"})
