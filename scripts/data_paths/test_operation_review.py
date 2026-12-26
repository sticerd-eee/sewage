"""Verify operation boundaries before accepting old-layout decisions."""

import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace

from operation_review import apply_operations, archived_chapter, classify, retirement_targets
from path_extractor import Extraction, Ref
from test_check_paths import make


class OperationTests(unittest.TestCase):
    def setUp(self):
        self.scan = Extraction()
        self.layout = SimpleNamespace(old=True, files=set(), dirs=set(), units={}, file_facts={})
        self.ref = Ref("book/hedonic_regs.qmd", 288, 288, "input", "processed/a.parquet",
                       "import", True, False, False, "src", "hash")

    def decide(self, ref, name, extra=()):
        return classify(ref, name, self.scan, [ref, *extra], self.layout, set(), set())

    def test_historical_outputs_do_not_cover_readers(self):
        from migration_contract import archived_output, retired_export

        panel = "scripts/R/testing/test_house_panel.Rmd"
        old = "processed/panel_house_general"
        self.assertTrue(archived_output(panel, 276, "output", old))
        self.assertFalse(archived_output(panel, 276, "input", old))
        self.assertFalse(archived_output(panel, 277, "output", old))
        converter = "scripts/R/02_data_cleaning/convert_individ_raw_data_to_rdata.R"
        path = "processed/edm_spill_level/combined_edm_data_2024.parquet"
        self.assertTrue(retired_export(converter, "output", path))
        self.assertFalse(retired_export(converter, "input", path))
        self.assertFalse(retired_export(converter, "output", path.replace("2024", "2025")))

    def test_immutable_key_must_resolve_to_the_mapped_input(self):
        old = "processed/annual_return_lookup.parquet"
        new = "processed/sites/annual_return_lookup.parquet"
        self.layout.mapping = {old: new}
        key = replace(self.ref, file="scripts/R/testing/reconcile_merge_rebuild.R",
                      line=145, path=old, operation="switch", expression=f'"data/{old}"')
        value = replace(key, expression="CONFIG$lookup_path", path=new)
        self.assertEqual(self.decide(key, "recorded_key", [value]).role, "historical")
        for other in (replace(value, line=144), replace(value, path=old), replace(value, role="output")):
            with self.assertRaises(ValueError):
                self.decide(key, "recorded_key", [other])

    def test_annual_copy_needs_a_matching_writer(self):
        file = "scripts/R/03_data_enrichment/aggregate_rainfall_stats.R"
        self.scan.units[file] = ([""] * 441 + ['if (period == "yearly")'], [])
        row = replace(self.ref, file=file, operation="if", line=442,
                      path="processed/rainfall/spill_blocks_rainfall_yr.parquet")
        writer = replace(row, operation="write_parquet", role="output", line=456)
        self.assertEqual(self.decide(row, "annual_copy", [writer]).role, "output")
        with self.assertRaises(ValueError):
            self.decide(row, "annual_copy")
        with self.assertRaises(ValueError):
            self.decide(replace(row, path=row.path.replace("_yr", "_qt")), "annual_copy", [writer])

    def test_mat_extension_only_for_the_reviewed_save_and_load(self):
        for role, expr in [("input", "load('data/temp/parameters');"),
                           ("output", "save('data\\temp\\parameters') % file")]:
            ref = replace(self.ref, operation="m", role=role, expression=expr, path="temp/parameters")
            self.assertEqual(self.decide(ref, "matlab").path, "temp/parameters.mat")
            with self.assertRaises(ValueError):
                self.decide(replace(ref, expression=expr.replace("parameters", "other")), "matlab")

    def test_comment_must_cover_both_reads(self):
        file = "scripts/model/model_estimation/preliminary_processing.do"
        ref = replace(self.ref, file=file, operation="do", line=222)
        self.scan.patterns(file, "do", [""] * 220 + ["/*"] + ["local x = 1"] * 8 + ["*/"])
        self.assertEqual(self.decide(ref, "comment").role, "historical")
        self.scan.patterns(file, "do", [""] * 220 + ["/*", "local x = 1", "*/"])
        with self.assertRaises(ValueError):
            self.decide(ref, "comment")

    def test_external_requires_separate_local_input(self):
        path = "oprvrs_essh_gb/data/WatercourseLink.shp"
        ref = replace(self.ref, file="docs/reports/report.R", path=path,
                      expression='"/project/upstream_downstream/data/' + path + '"')
        with self.assertRaises(ValueError):
            self.decide(ref, "external")
        fallback = replace(ref, line=44, path="raw/rivers/OSRivers_shapefile/WatercourseLink.shp")
        self.assertEqual(self.decide(ref, "external", [fallback]).role, "unsupported")

    def test_pending_reader_requires_matching_inventory_and_proof(self):
        root = Path(tempfile.mkdtemp(prefix="reader_"))
        ref = self.ref
        self.scan.digests[ref.file] = "digest"
        fields = "file line fingerprint operation role path expression".split()
        table = make(root, "review.tsv", "\t".join(fields) + "\tsource_sha256\tcategory\treason\n"
                     + "\t".join(str(getattr(ref, f)) for f in fields) + "\tdigest\tchapter\tPending.\n")
        deletions = make(root, "delete.tsv", "path\tunit\tbytes\tinventory_date\towner_ruling\n"
                         f"{ref.path}\tfile\t1\tday\tdelete_at_approved_cutover\n")

        def check():
            return apply_operations(self.scan, [ref, replace(ref, line=289)], self.layout,
                                    table, deletions)

        with self.assertRaises(ValueError):
            check()
        self.layout.files.add(ref.path)
        self.layout.file_facts[ref.path] = (1, "day")
        refs, checked, targets = check()
        self.assertEqual(targets, {ref.path})
        self.assertEqual(checked, {refs[0]})
        self.assertEqual(refs[0].role, "input")
        self.assertFalse(refs[1].disposition)
        self.layout.file_facts[ref.path] = (2, "day")
        with self.assertRaises(ValueError):
            check()
        self.layout.file_facts[ref.path] = (1, "day")
        self.scan.digests[ref.file] = "changed"
        with self.assertRaises(ValueError):
            check()

    def test_static_chapter_preserves_article_and_excludes_live_render(self):
        import hashlib
        root = Path(tempfile.mkdtemp(prefix="static_chapter_"))
        html = "<main class='content'>Results</main>"
        digest = hashlib.sha256(html.encode()).hexdigest()
        self.scan.digests[self.ref.file] = "source"
        make(root, "book/hedonic_regs.html", html)
        make(root, "book/index.qmd", "[Results](hedonic_regs.html#sec-07-hedonics-regs)")
        config = make(root, "book/_quarto.yml", "project:\n  resources:\n    - hedonic_regs.html\n")
        proof = make(root, "proof.tsv", "source_sha256\thtml_sha256\tarticle_sha256\n"
                     f"source\t{digest}\t{digest}\n")
        other = replace(self.ref, file="book/live.qmd")
        refs = archived_chapter(root, self.scan, [self.ref, other], proof)
        self.assertEqual([r.role for r in refs], ["historical", "input"])
        config.write_text(config.read_text() + "  - hedonic_regs.qmd\n")
        with self.assertRaises(ValueError):
            archived_chapter(root, self.scan, [self.ref], proof)

    def test_retired_folder_has_exact_inventory(self):
        self.layout.dirs.add("final")
        files = {"final/a", "final/b", "final/c"}
        self.layout.files.update(files)
        self.assertEqual(retirement_targets(self.layout, files, "final"), files)
        self.layout.files.add("final/other")
        with self.assertRaises(ValueError):
            retirement_targets(self.layout, files, "final")

    def test_direction_does_not_cover_unrelated_inputs(self):
        ref = replace(self.ref, file="scripts/R/testing/spill_count_variation_share_prior.qmd",
                      operation="open_dataset", path="processed/cross_section/sales/prior_to_sale/house_site")
        self.assertEqual(self.decide(ref, "direction").role, "unsupported")
        with self.assertRaises(ValueError):
            self.decide(replace(ref, path="processed/cross_section/sales/current"), "direction")
