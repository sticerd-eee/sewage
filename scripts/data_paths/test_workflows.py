"""Exercise the boundaries of source-specific workflow decisions."""

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

from migration_contract import destinations
from path_extractor import Ref, UNKNOWN
from path_rules import Layout, apply_reviews, publication_origins
from test_check_paths import make


class TestDecisions(unittest.TestCase):
    def setUp(self):
        self.folder = Path(tempfile.mkdtemp(prefix="workflow_review_"))
        self.ref = Ref("scripts/R/testing/reconcile_cleaning_rebuild.R", 1, 1, "input",
                       "processed/sale_candidate.parquet", "file.exists", True, True, True,
                       "candidate", "key")
        self.layout = Layout.__new__(Layout)
        self.layout.old = True
        self.layout.live = False
        self.layout.mapping = {"processed/sale.parquet": "processed/sales/price.parquet"}
        self.layout.units = {"processed/sale.parquet": "file"}
        self.layout.allowed = {"processed"}
        self.layout.manifest = {"processed/sale.parquet": {"producing_script": "clean.R"}}
        self.layout.files = set()
        self.layout.dirs = self.layout.roots = {"processed"}
        self.layout.folders = set()

    def decision(self, ref, decision, name, digest="digest", others=(), paths=""):
        fields = "file line fingerprint expression operation role path source_sha256 decision paths reason"
        row = [ref.file, str(ref.line), ref.fingerprint, ref.expression, ref.operation, ref.role,
               ref.path, digest, decision, ref.path if decision == "output" else paths, "Reviewed"]
        table = make(self.folder, name, fields.replace(" ", "\t") + "\n" + "\t".join(row) + "\n")
        scan = SimpleNamespace(refs=[ref, *others], digests={ref.file: "digest"})
        issues = []
        refs = apply_reviews(scan, [], "old", issues, decision_tables=[table])
        self.layout.validate(refs, {}, issues)
        return refs, {i[2] for i in issues}

    def test_folder_reader_loses_a_moved_child(self):
        layout = self.layout
        layout.old = False
        folder = "processed/sites"
        kept = folder + "/keep.parquet"
        moved = folder + "/move.parquet"
        layout.mapping = {kept: kept, moved: "processed/other/move.parquet"}
        layout.dirs.add(folder)
        layout.roots.add(folder)
        layout.files.add(kept)
        layout.manifest[kept] = {"producing_script": "none"}

        def errors(operation, path=folder):
            issues = []
            layout.validate([replace(self.ref, path=path, operation=operation)], {}, issues)
            return [issue[2] for issue in issues]

        for operation in ("list.files", "dir_ls", "glob", "open_dataset", "read_parquet"):
            self.assertEqual(errors(operation), ["folder_contents_moved"])
        self.assertFalse(errors("dir.exists"))
        self.assertFalse(errors("wrapper"))
        self.assertFalse(errors("read_parquet", kept))
        layout.mapping[moved] = folder + "/renamed.parquet"
        self.assertFalse(errors("list.files"))

    def test_missing_parent_mapping_names_the_dataset(self):
        row = dict(file="example.R", role="input", path="processed/edm_api_data")
        with self.assertRaisesRegex(ValueError, "processed/edm_api_data/anglian_water"):
            destinations(self.layout, row)

    def test_history_still_translates_and_never_covers_current_probe(self):
        refs, errors = self.decision(self.ref, "historical_rebuild", "approved")
        self.assertFalse(errors)
        self.assertEqual(refs[0].disposition, "historical_rebuild")
        self.assertIn("stale_decision", self.decision(self.ref, "historical_rebuild", "old", "bad")[1])
        current = replace(self.ref, file="scripts/R/03_build/current.R")
        self.assertIn("missing_input", self.decision(current, "historical_rebuild", "current")[1])
        self.assertIn("missing_input", self.decision(current, "output", "probe")[1])
        dynamic = replace(self.ref, path=UNKNOWN)
        self.assertIn("unresolved", self.decision(dynamic, "historical_rebuild", "unknown")[1])
        self.layout.old = False
        self.assertIn("stale_path", self.decision(self.ref, "historical_rebuild", "renamed")[1])

    def test_private_workflow_keeps_default_and_downloader(self):
        ref = replace(self.ref, file="scripts/R/09_analysis/lexis_nexis_article_funnel.R",
                      path="processed/lexis_nexis/products/study_a/a.parquet", operation="read_parquet")
        default = replace(ref, path="processed/lexis_nexis/current.parquet")
        refs, errors = self.decision(ref, "private_lexis", "study", others=[default])
        self.assertEqual([r.disposition for r in refs], ["private_lexis", ""])
        self.assertIn("missing_input", errors)
        self.assertIn("invalid_deferral", self.decision(default, "private_lexis", "default")[1])
        geo = replace(ref, file="scripts/R/utils/lexis_nexis_worker.R", path="raw/maps/a.shp")
        self.assertIn("missing_input", self.decision(geo, "private_lexis", "geo")[1])
        download = replace(ref, file="scripts/python/download_lexis_nexis.py", path=UNKNOWN)
        self.assertIn("unresolved", self.decision(download, "private_lexis", "live")[1])

    def test_known_paths_cannot_clear_a_mixed_reader(self):
        source = replace(self.ref, path=UNKNOWN, operation="read_parquet")
        known = "processed/sale.parquet"
        self.layout.files.add(known)
        refs, errors = self.decision(source, "partial_input", "mixed", paths=known)
        self.assertEqual(errors, {"unresolved"})
        self.assertIn(source, refs)
        self.assertEqual([r.path for r in refs if r.disposition == "partial_input"], [known])
        self.layout.files.clear()
        _, errors = self.decision(source, "partial_input", "missing", paths=known)
        self.assertEqual(errors, {"missing_input", "unresolved"})

    def test_partial_review_checks_exact_suffix(self):
        source = replace(self.ref, path=UNKNOWN + "/site.csv")
        refs, errors = self.decision(source, "partial_input", "wrong", paths="processed/other.csv")
        self.assertEqual(errors, {"invalid_partial_input", "unresolved"})
        self.assertEqual(refs, [source])

    def test_stata_indentation(self):
        ref = replace(self.ref, expression="    import file", operation="do", path="processed/" + UNKNOWN)
        scan = SimpleNamespace(refs=[ref], digests={ref.file: "digest"})
        fields = "file line fingerprint role path reviewer reason expression source_sha256 operations"
        data = [ref.file, "1", "key", "input", "processed/table.csv", "peer", "Block",
                ref.expression, "digest", "do"]
        table = make(self.folder, "stata", fields.replace(" ", "\t") + "\n" + "\t".join(data) + "\n")
        issues = []
        refs = apply_reviews(scan, [table], "old", issues)
        self.assertFalse(issues)
        self.assertEqual([r.path for r in refs], ["processed/table.csv"])

    def test_generated_read_requires_verified_export(self):
        path = "processed/part_01.csv"
        read = replace(self.ref, file="scripts/blocks.py", line=4, operation="read_csv",
                       role="input", disposition="generated_read", path=path)
        write = replace(read, role="output", line=1, disposition="", review="Bound")
        issues = []
        self.layout.validate([write, read], {}, issues)
        self.assertFalse(issues)
        self.layout.validate([replace(write, path="processed/part_02.csv"), read], {}, issues)
        self.assertIn("missing_generated_output", {i[2] for i in issues})

    def test_publication_is_caller_specific(self):
        early = "scripts/R/03_make/site.R"
        late = "scripts/R/06_make/sample.R"
        helper = "scripts/R/utils/dataset_publication_utils.R"
        a, b = "processed/site.parquet", "processed/sample"
        self.layout.manifest = {a: {"producing_script": early}, b: {"producing_script": late}}
        self.layout.files = {a, b}
        self.layout.units[b] = "folder"
        lines = ["output_path = here('data', 'processed', 'site.parquet')",
                 "publish_validated_file(candidate, CONFIG$output_path, validate_file)"]
        scan = SimpleNamespace(digests={early: "a", late: "b", helper: "h"},
                               sources={early: {helper}, late: {helper}}, units={early: (lines, [])})
        header = "helper helper_sha256 caller caller_sha256 line path reason"
        table = make(self.folder, "origins", header.replace(" ", "\t") + "\n" +
                     f"{helper}\th\t{early}\ta\t1\t{a}\tChecked\n" +
                     f"{helper}\th\t{late}\tb\t1\t{b}\tChecked\n")
        probe = replace(self.ref, file=helper, path=b, expression="output_path", review="Bound")
        refs = [probe, replace(probe, file=early, role="output", path=a),
                replace(probe, file=late, role="output", path=b)]

        def check():
            issues = []
            origins = publication_origins(scan, refs, self.layout.manifest, table, issues)
            self.layout.validate(refs, scan.sources, issues, late=origins)
            return {i[2] for i in issues}

        self.assertFalse(check())
        refs.append(replace(probe, file=early))
        self.assertIn("stage_06_dependency", check())
        refs.pop()
        scan.digests[helper] = "changed"
        self.assertIn("stage_06_dependency", check())
        scan.digests[helper] = "h"
        lines.append("publish_validated_file(candidate, unverified, validate)")
        self.assertIn("invalid_publication_origin", check())
        lines.pop()
        scan.sources["scripts/R/01_new/task.R"] = {helper}
        self.assertIn("stage_06_dependency", check())
