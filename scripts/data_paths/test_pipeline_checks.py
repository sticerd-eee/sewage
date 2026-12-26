"""Exercise the reviewed R call sites as source text, with synthetic inventories."""

from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
import unittest

from path_extractor import Ref
from pipeline_checks import (
    AUDIT, AUDIT_PREFIX, CANONICAL, CANDIDATES, DIAGNOSTICS, EDM, EDM_ROOT, LOOKUP,
    MERGE, MERGE_FILES, MERGE_USES, PUBLISHER, TEMP_USES, check_pipeline,
)


def ref(file, line, path, operation, expression):
    probe = operation in {"file.exists", "dir.exists", "dir_exists"}
    return Ref(file, line, line, "input", path, operation, True, False, probe, expression, "signed")


class PipelineChecks(unittest.TestCase):
    def setUp(self):
        root = Path(__file__).resolve().parents[2]
        sources = {EDM, MERGE, PUBLISHER, AUDIT, LOOKUP} | {file for file, _ in CANDIDATES}
        self.scan = SimpleNamespace(units={
            file: ((root / file).read_text(encoding="utf-8").splitlines(), []) for file in sources
        })
        self.live_sources = self.scan
        self.scan = SimpleNamespace(units={k: (list(v[0]), []) for k, v in self.live_sources.units.items()})
        self.scan.units[EDM][0][213] = 'data_path <- here::here("data", "raw", "edm_data")'
        self.scan.units[PUBLISHER][0][97] = 'output_dir = here::here("data", "processed", "matched_events_annual_data"),'
        for i, (key, name) in enumerate(MERGE_FILES.items(), 7):
            self.scan.units[MERGE][0][i - 1] = f'{key} = "{name}"' + ("," if i < 11 else "")
        audits = {AUDIT_PREFIX + name for name in (
            "conflict_summary.parquet", "conflict_records.parquet", "conflict_edges.parquet",
            "resolution_kept_edges.parquet", "resolution_dropped_edges.parquet", "conflicts.xlsx",
        )}
        self.outputs = {CANONICAL + "/" + name for name in MERGE_FILES.values()}
        files = self.outputs | set(CANDIDATES.values()) | audits
        units = {path: "file" for path in files}
        units[EDM_ROOT] = "folder"
        self.layout = SimpleNamespace(
            old=True, files=files, dirs={CANONICAL, EDM_ROOT}, units=units,
            mapping={p: p.replace(CANONICAL, "processed/spills/matched_events") for p in units},
            manifest=set(units),
        )
        self.stage = ref(MERGE, 624, CANONICAL + ".staging", "file.rename", "staging_dir")
        self.read = ref(EDM, 122, EDM_ROOT + "/temp_edm_extract", "dir_ls", "extract_path")

    def check(self, row, kind):
        return check_pipeline(row, kind, self.scan, self.layout)

    def test_current_layout_requires_real_targets_and_new_bindings(self):
        target = "processed/spills/matched_events"
        names = ("site_group_crosswalk.parquet", "spill_events_matched.parquet",
                 "spill_events_unmatched.parquet", "annual_returns_unmatched.parquet",
                 "near_miss_report.parquet")
        raw = "raw/edm/events_and_annual_returns"
        audit = "processed/sites/annual_return_lookup_audit/"
        mapping = {CANONICAL + "/" + old: target + "/" + new
                   for old, new in zip(MERGE_FILES.values(), names)}
        mapping.update({p: audit + p.split("/")[-1] for p in self.layout.files if p.startswith(AUDIT_PREFIX)})
        mapping[EDM_ROOT] = raw
        mapping.update(zip(CANDIDATES.values(), (
            "processed/sites/site_group_characteristics.parquet",
            "processed/proximity/coordinate_nearest_site_group_long_run.parquet",
            "processed/analysis_datasets/cross_section/prior_intensity_cutoffs.parquet")))
        units = {mapping[p]: kind for p, kind in self.layout.units.items()}
        self.layout = SimpleNamespace(old=False, mapping=mapping, units=units, manifest=set(units),
                                      files=set(units) - {raw}, dirs={target, raw})
        self.scan = self.live_sources
        stage = replace(self.stage, path=target + ".staging")
        self.assertTrue(self.check(stage, "staging"))
        self.assertFalse(self.check(self.stage, "staging"))
        self.assertTrue(self.check(replace(self.read, path=raw + "/temp_edm_extract"), "temporary"))
        for name in DIAGNOSTICS:
            path = audit + "annual_return_lookup_post_resolution_" + name
            self.assertTrue(self.check(ref(AUDIT, 484, path, "file.exists", "files"), "probe"))
        for (file, line), path in CANDIDATES.items():
            parent, name = mapping[path].rsplit("/", 1)
            row = ref(file, line, parent + "/." + name + ".candidate", "file.exists", "candidate")
            self.assertTrue(self.check(row, "probe"))
        self.layout.dirs.add(target + ".prev")
        with self.assertRaises(ValueError):
            self.check(stage, "staging")

    def test_missing_mapping_names_the_required_source(self):
        for old in (True, False):
            self.layout.old = old
            self.layout.mapping = {}
            with self.assertRaisesRegex(ValueError, EDM_ROOT):
                self.check(self.read, "temporary")
        with self.assertRaisesRegex(ValueError, CANONICAL + "/site_group_crosswalk"):
            self.check(self.stage, "staging")

    def test_temporary_extraction_keeps_archive_inputs(self):
        for line, (op, expr) in TEMP_USES.items():
            with self.subTest(line=line):
                self.assertTrue(self.check(ref(EDM, line, self.read.path, op, expr), "temporary"))
        for row in (
            ref(EDM, 195, EDM_ROOT, "extract_edm_archives", "data_path"),
            ref(EDM, 79, EDM_ROOT + "/EDM 2021.zip", "dir_ls", "data_path"),
            replace(self.read, role="output"), replace(self.read, operation="read_csv"),
            replace(self.read, expression="data_path"), replace(self.read, line=79),
            replace(self.read, path=self.read.path + "/external.csv"),
        ):
            self.assertFalse(self.check(row, "temporary"))
        self.layout.dirs.remove(EDM_ROOT)
        with self.assertRaises(ValueError):
            self.check(self.read, "temporary")

    def test_only_conditional_cleanup_probes(self):
        for (file, line), path in CANDIDATES.items():
            parent, name = path.rsplit("/", 1)
            row = ref(file, line, parent + "/." + name + ".candidate", "file.exists", "candidate")
            self.assertTrue(self.check(row, "probe"))
            self.assertFalse(self.check(replace(row, path=path), "probe"))
            self.assertFalse(self.check(replace(row, operation="unlink"), "probe"))
        for name in DIAGNOSTICS:
            row = ref(AUDIT, 484, AUDIT_PREFIX + "post_resolution_" + name, "file.exists", "files")
            self.assertTrue(self.check(row, "probe"))
            self.assertFalse(self.check(replace(row, fallback=False), "probe"))
            self.assertFalse(self.check(replace(row, line=1066), "probe"))
            self.assertFalse(self.check(replace(row, path=AUDIT_PREFIX + name), "probe"))

    def test_creation_and_validation_proofs(self):
        for file, line, row, kind in (
            (EDM, 88, self.read, "temporary"), (EDM, 96, self.read, "temporary"),
            (EDM, 195, self.read, "temporary"), (MERGE, 559, self.stage, "staging"),
            (MERGE, 639, self.stage, "staging"), (MERGE, 648, self.stage, "staging"),
        ):
            with self.subTest(file=file, line=line):
                lines = self.scan.units[file][0]
                original = lines[line - 1]
                lines[line - 1] = "# " + original
                with self.assertRaises(ValueError):
                    self.check(row, kind)
                lines[line - 1] = original

    def test_only_reviewed_merge_sites(self):
        for line, (kind, op, expr, suffix) in MERGE_USES.items():
            row = ref(MERGE, line, CANONICAL + suffix, op, expr)
            self.assertTrue(self.check(row, kind))
            self.assertFalse(self.check(replace(row, path=CANONICAL), kind))
            self.assertFalse(self.check(replace(row, operation="unlink"), kind))
        self.assertFalse(self.check(self.stage, "recovery"))
        self.layout.old = False
        self.assertFalse(self.check(self.stage, "staging"))

    def test_merge_requires_clean_state_and_all_five_anchors(self):
        recovery = ref(MERGE, 611, CANONICAL + ".prev", "dir.exists", "previous_dir")
        for path in (CANONICAL + ".prev", CANONICAL + ".staging"):
            self.layout.dirs.add(path)
            for row, kind in ((recovery, "recovery"), (self.stage, "staging")):
                with self.assertRaises(ValueError):
                    self.check(row, kind)
            self.layout.dirs.remove(path)
        self.assertEqual(len(self.outputs), 5)
        for path in self.outputs:
            for inventory in (self.layout.files, self.layout.manifest):
                inventory.remove(path)
                with self.assertRaises(ValueError):
                    self.check(self.stage, "staging")
                inventory.add(path)
        self.layout.dirs.remove(CANONICAL)
        with self.assertRaises(ValueError):
            self.check(recovery, "recovery")
