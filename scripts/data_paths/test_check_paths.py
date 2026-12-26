"""Integration tests use private synthetic trees and metadata only."""

from __future__ import annotations

import csv
import hashlib
import io
import shutil
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path

from check_paths import main
from path_extractor import Extraction, UNKNOWN
from path_rules import apply_reviews, coverage, is_dynamic


MAPPING = """old_path\tnew_path\tunit
processed/a.csv\tprocessed/topic/alpha.csv\tfile
processed/b.csv\tprocessed/topic/beta.csv\tfile
processed/panel\tprocessed/analysis/panel\tfolder
processed/frozen\tprocessed/frozen\tfolder
duckdb.duckdb\tscratch/duckdb.duckdb\tfile
"""
MANIFEST = """old_path\tdataset\tproducing_script
processed/a.csv\tprocessed/topic/alpha.csv\tscripts/R/02_clean/make.R
processed/b.csv\tprocessed/topic/beta.csv\tscripts/R/02_clean/make.R
processed/panel\tprocessed/analysis/panel\tscripts/R/06_build/panel.R
processed/frozen\tprocessed/frozen\tnone
processed/frozen/news.csv\tprocessed/frozen/news.csv\tscripts/R/06_build/news.R
duckdb.duckdb\tscratch/duckdb.duckdb\tnone
"""
MAP_HEADER = "data_path,role,file,line,branch_or_worktree,dynamic_suffix\n"
FILE = "scripts/R/09_analysis/example.R"
SOURCE = '''stop("repository code must never execute")
source(here::here("scripts", "config", "common.R"))
path <- file.path(cfg$dir, "a.csv")
x <- read.csv(path)
if (file.exists(path)) print(basename(path))
write.csv(x, here::here("data",
                        "processed", "b.csv"))
'''


def make(folder, name, text):
    file = folder / name
    file.parent.mkdir(exist_ok=True, parents=True)
    with file.open("x", encoding="utf-8") as stream:
        stream.write(text)
    return file


def table(path):
    with path.open(newline="", encoding="utf-8") as handle:
        return list(csv.DictReader(handle, delimiter="\t"))


class TestPaths(unittest.TestCase):
    def setUp(self):
        self.tmp = Path(tempfile.mkdtemp(prefix="synthetic_path_audit_")).resolve()
        self.base = self.tmp / "original"
        self.capture = self.tmp / "evidence"
        make(self.base, FILE, SOURCE)
        make(self.base, "scripts/config/common.R", 'cfg <- list(dir=here::here("data","processed"))')
        make(self.base, "scripts/R/09_analysis/run_tools/jobs_demo.tsv",
             "demo\t" + FILE + "\tmain\t1\t1\n")
        self.ref = make(self.tmp, "map.csv", MAP_HEADER +
                        f"data/processed/a.csv,read,{FILE},3,main,0\n" +
                        f"data/processed/b.csv,write,{FILE},6,main,0\n")
        self.mapping = make(self.tmp, "map.tsv", MAPPING)
        self.manifest = make(self.tmp, "manifest.tsv", MANIFEST)

    def audit(self, root, name, files, before=None, extra=()):
        destination = self.capture / name
        inventory = make(self.tmp, name + "_files", "".join(f"1\tdate\t./{p}\n" for p in files))
        dirs = {"processed", "processed/frozen"} | {str(Path(p).parent) for p in files}
        folders = make(self.tmp, name + "_dirs", "\n".join(sorted(dirs)))
        args = ["--root", root, "--main-root", self.base, "--layout", "new" if before else "old",
                "--mapping", self.mapping, "--manifest", self.manifest, "--reference", self.ref,
                "--inventory-files", inventory, "--inventory-dirs", folders,
                "--evidence", destination, *extra]
        if before:
            args.extend(["--before", before / "references.tsv"])
        output = io.StringIO()
        with redirect_stdout(output), redirect_stderr(output):
            code = main(list(map(str, args)))
        self.assertIn(code, {0, 1}, output.getvalue())
        issues = table(destination / "issues.tsv")
        self.assertEqual(code, int(bool(issues)), output.getvalue())
        self.assertEqual((destination / "rerun.tsv").exists(), not issues)
        self.assertEqual((destination / "provisional_rerun.tsv").exists(), bool(issues))
        return destination, issues

    def test_old_and_new_and_broken_clones(self):
        before, problems = self.audit(self.base, "old", ["processed/a.csv"])
        self.assertEqual(problems, [])
        self.assertIn("processed/a.csv", {r["path"] for r in table(before / "fallbacks.tsv")})
        self.assertIn("basename", {r["operation"] for r in table(before / "logic.tsv")})
        self.assertEqual(table(before / "rerun.tsv")[0]["job"], "demo")

        # Independent clones retain a pristine source for the map checks.
        correct = shutil.copytree(self.base, self.tmp / "correct")
        (correct / FILE).write_text(SOURCE.replace('"a.csv"', '"topic", "alpha.csv"').replace(
            '"processed", "b.csv"', '"processed", "topic", "beta.csv"'))
        files = ["processed/topic/alpha.csv", "processed/topic/beta.csv"]
        _, issues = self.audit(correct, "correct_result", files, before)
        self.assertEqual(issues, [])

        wrong = shutil.copytree(correct, self.tmp / "wrong")
        (wrong / FILE).write_text((correct / FILE).read_text().replace("alpha.csv", "beta.csv"))
        _, issues = self.audit(wrong, "wrong_result", files, before)
        self.assertIn("mapped_path_missing", {r["code"] for r in issues})
        self.assertIn("unexpected_path", {r["code"] for r in issues})

        broken = shutil.copytree(self.base, self.tmp / "broken")
        make(broken, "scripts/R/02_clean/early.R", '''
read.csv(here("data", "processed", "frozen", "news.csv"))
read.csv(here("data", "processed", "ghost.csv"))
read.csv(here("data", "processed", "panel", "radius=5", "unknown.csv"))
write.csv(x, here("data", "forbidden", "z.csv"))
''')
        _, issues = self.audit(broken, "broken_result", ["processed/a.csv", "processed/frozen/news.csv"])
        self.assertTrue({"missing_input", "missing_manifest", "output_outside_mapping",
                         "stage_06_dependency"} <= {r["code"] for r in issues}, issues)
        _, issues = self.audit(self.base, "stale_result", files, before)
        self.assertIn("stale_path", {r["code"] for r in issues})

    def test_ast_and_sinks(self):
        make(self.base, "scripts/R/09_analysis/nested.R", '''
arrow::open_dataset(here::here("data", category, file))
a <- read.csv(file.path(cfg$dir, "sales.csv"))
fread(here("data", "raw", "test.csv"))[year == 1]
sql <- "SELECT * FROM read_parquet('data/processed/a.parquet')"
sql <- sprintf("SELECT * FROM read_parquet('%s')", here::here("data", "processed", "c.parquet"))
sql <- "COPY t TO 'data/processed/out.parquet'"
paths <- c(here("data","processed","a.csv"),here("data","processed","b.csv"))
d[!file.exists(paths)]
d[!file.exists(manifest$path)]
if (!file.exists(lookup_path)) stop()
write_parquet(result, file.path(output_dir, FILE_NAMES[[name]]))
''')
        make(self.base, "scripts/load.py", '''
raise RuntimeError("an import would fail")
p = base / "data" / "processed" / "a.csv"
frame = pd.read_csv(p)
''')
        make(self.base, "scripts/stata/00_stata_setup.do", 'global finaldata "$root/data/final"\n')
        make(self.base, "scripts/stata/load.do", 'pq use "$finaldata/sample.parquet", clear')
        make(self.base, "book/example.qmd", "Prose.\n\x60\x60\x60{r}\n" +
             'read.csv(root_path("data","raw","sample.csv"))' + "\n\x60\x60\x60")
        scan = Extraction().scan(self.base)
        self.assertEqual(scan.errors, [])
        found = {(r.operation, r.path) for r in scan.refs}
        self.assertIn(("fread", "raw/test.csv"), found)
        self.assertIn(("sql", "processed/a.parquet"), found)
        self.assertIn(("sql", "processed/c.parquet"), found)
        self.assertIn(("sql", "processed/out.parquet"), found)
        self.assertIn(("read_csv", "processed/a.csv"), found)
        self.assertIn(("do", "final/sample.parquet"), found)
        self.assertIn(("read.csv", "raw/sample.csv"), found)
        self.assertIn(("file.exists", "processed/b.csv"), found)
        unresolved = {r.expression for r in scan.refs if is_dynamic(r)}
        self.assertTrue({"lookup_path", "manifest$path", "file.path(output_dir, FILE_NAMES[[name]])",
                         'here::here("data", category, file)'} <= unresolved, unresolved)
        self.assertIn(("file.exists", UNKNOWN), found)

    def test_reviews_and_coverage_are_independent(self):
        name = "scripts/R/09_analysis/paths.R"
        text = 'read.csv(here::here("data",\n "processed", paste0(key, ".csv")))\n'
        make(self.base, name, text)
        scan = Extraction().scan(self.base)
        item, = [r for r in scan.refs if r.file == name and is_dynamic(r)]
        digest = hashlib.sha256(text.encode()).hexdigest()
        header = "file\tline\tfingerprint\trole\tpath\treviewer\treason\tsource_sha256\n"
        row = f"{name}\t1\t{item.fingerprint}\tinput\tprocessed/a.csv\treviewer\tOnly key\t{digest}\n"
        issues = []
        reviewed = make(self.tmp, "ok.tsv", header + row)
        final = apply_reviews(scan, [reviewed], "old", issues)
        self.assertEqual(issues, [])
        self.assertEqual([r.path for r in final if r.file == name], ["processed/a.csv"])
        for i, problem in enumerate([row.replace("processed/a.csv", "raw/a.csv"),
                                     row.replace(item.fingerprint, "bad"), row.replace(digest, "bad")]):
            issues = []
            review = make(self.tmp, f"bad{i}.tsv", header + problem)
            apply_reviews(scan, [review], "old", issues)
            self.assertIn("unresolved", {entry[2] for entry in issues})
        bad_map = make(self.tmp, "unseen.csv", MAP_HEADER +
                       f"data/processed/a.csv,read,{name},1,main,0\n" +
                       f"data/processed/a.csv,write,{FILE},4,main,0\n")
        errors = []
        coverage(scan, bad_map, errors)
        self.assertEqual({entry[2] for entry in errors}, {"coverage_missing", "coverage_role_conflict"})

    def test_shared_scratch_database_requires_live_file_and_checks_other_reads(self):
        script = "scripts/R/04_feature_engineering/compute_spill_stats.R"
        entries = [line + "\tnone\tfile" for line in MANIFEST.splitlines()[1:-1]]
        entries.append(f"duckdb.duckdb\tscratch/duckdb.duckdb\t{script}; scripts/R/06_build/panel.R"
                       "\tnone\tDuckDB database file")
        self.manifest = make(self.tmp, "mixed.tsv", MANIFEST.splitlines()[0] + "\tstage\tformat\n"
                             + "\n".join(entries) + "\n")
        source = ('CONFIG <- list(db_path = here("data","duckdb.duckdb"))\n'
                  'dir.create(dirname(CONFIG$db_path))\n'
                  'dbConnect(driver, dbdir = CONFIG$db_path)\n')
        make(self.base, script, source)
        files = ["processed/a.csv", "duckdb.duckdb"]
        _, issues = self.audit(self.base, "mixed", files, extra=["--live"])
        self.assertEqual(issues, [])
        _, issues = self.audit(self.base, "missing_db", files[:1], extra=["--live"])
        self.assertIn("missing_input", {i["code"] for i in issues})
        (self.base / script).write_text(source + 'read.csv(here("data","processed","frozen","news.csv"))')
        _, issues = self.audit(self.base, "late", files + ["processed/frozen/news.csv"], extra=["--live"])
        self.assertIn("stage_06_dependency", {i["code"] for i in issues})

    def test_database_and_parse_errors(self):
        make(self.base, "scripts/db.R", 'read.csv(here("data","duckdb.duckdb"))')
        _, sandbox = self.audit(self.base, "sandbox", ["processed/a.csv"])
        self.assertEqual(sandbox, [])
        _, live = self.audit(self.base, "live", ["processed/a.csv"], extra=["--live"])
        self.assertIn("missing_input", {r["code"] for r in live})
        make(self.base, "scripts/incomplete.R", "x <- here(")
        make(self.base, "scripts/incomplete.py", "x = (")
        scan = Extraction().scan(self.base)
        self.assertEqual({r[0] for r in scan.errors}, {"scripts/incomplete.R", "scripts/incomplete.py"})


if __name__ == "__main__":
    unittest.main()
