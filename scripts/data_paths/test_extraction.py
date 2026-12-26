"""Statically inspect synthetic callers, sources, and embedded code."""

import tempfile
import unittest
from pathlib import Path

from path_extractor import Extraction, UNKNOWN


class ExtractionTests(unittest.TestCase):
    def inspect(self, sources):
        root = Path(tempfile.mkdtemp(prefix="source_scope_")).resolve()
        for file, text in sources.items():
            source = root / file
            source.parent.mkdir(parents=True, exist_ok=True)
            with source.open("x", encoding="utf-8") as handle:
                handle.write(text)
        scan = Extraction().scan(root)
        self.assertEqual(scan.errors, [])
        return scan.refs

    def test_market_writer_reads_the_site_lookup(self):
        refs = self.inspect({"scripts/example.R": """
write_market_stage(here("data", "processed", "stage"), spec, here("data", "processed", "sites"))
write_market_stage(site_path=here("data", "processed", "sites"), spec=spec,
                   stage_path=here("data", "processed", "stage"))
"""})
        roles = [(r.path, r.role) for r in refs if r.operation == "write_market_stage"]
        stage, lookup = ("processed/stage", "output"), ("processed/sites", "input")
        self.assertEqual(roles, [stage, lookup, lookup, stage])

    def test_literal_write_modes_preserve_readers(self):
        refs = self.inspect({"scripts/logs.py": '''
log = here("data/raw/log.csv")
log.open("a")
log.open(mode="wb")
open(log, "x")
log.open()
log.open("r+")
log.open(mode)
'''})
        calls = [(r.line, r.role) for r in refs if r.operation == "open" and r.path == "raw/log.csv"]
        self.assertEqual(calls, [(3, "output"), (4, "output"), (5, "output"),
                                 (6, "input"), (7, "input"), (8, "input")])

    def test_default_folder_and_unbounded_override(self):
        refs = self.inspect({"scripts/examples.R": '''
defaults <- list(base = here::here("data"))
consume <- function(x, folder) read.csv(file.path(folder, "raw", "day.csv"))
main <- function(args = commandArgs(), cfg = defaults) {
  cfg <- parse_options(args, cfg)
  consume(0L, cfg$base)
}
main()
'''})
        calls = {(r.line, r.operation, r.path) for r in refs}
        self.assertIn((3, "read.csv", "raw/day.csv"), calls)
        self.assertIn((3, "override", UNKNOWN), calls)

    def test_imported_wrapper_forwarded_to_sourced_file(self):
        refs = self.inspect({
            "scripts/config.R": 'input <- function(...) here::here("data", "processed", ...)',
            "scripts/entry.R": 'source("scripts/config.R")\nsource("scripts/child.R")',
            "scripts/child.R": 'read.csv(input("sales.csv"))',
            "book/example.qmd": 'Archival example \x60here::here("data", "raw", "old.csv")\x60',
        })
        self.assertIn(("scripts/child.R", "processed/sales.csv", "input"),
                      {(r.file, r.path, r.role) for r in refs})
        self.assertIn(("raw/old.csv", "historical"), {(r.path, r.role) for r in refs})

    def test_distinct_scopes_and_ambiguous_utility(self):
        refs = self.inspect({"tests/fixtures.R": '''
font <- path.expand(paste0("~/Library/Fonts/", c("Bold", "Italic"), ".ttf"))
file.exists(font)
write_test <- function(root) write.csv(x, file.path(root, "item.csv"))
write_test(tempfile())
figures <- here("output", "figures")
save_plot <- function(folder) dir.create(file.path(folder, plot_id))
save_plot(figures)
lookup <- function(folder) read.csv(file.path(folder, "check.csv"))
lookup(tempdir())
lookup(user_input)
read.csv(here("data", "raw", "active.csv"))
file.exists(file.path(here("data", "raw"), unknown_leaf))
'''})
        self.assertFalse([r for r in refs if 2 <= r.line <= 8], refs)
        self.assertTrue(any(r.line == 9 and UNKNOWN in r.path for r in refs))
        self.assertTrue(any(r.path == "raw/active.csv" and r.role == "input" for r in refs))
        self.assertTrue(any(r.fallback and r.path == "raw/" + UNKNOWN for r in refs))

    def test_path_method_receivers(self):
        refs = self.inspect({"scripts/read.py": '''
Path("data/raw/one.bin").read_bytes()
Path("data/raw/two.bin").stat()
Path("data/processed/three.bin").write_bytes(blob)
Path("data/processed/four.bin").custom_method()
cfg.path = Path("data/processed/five.bin")
cfg.path.write_bytes(blob)
'''})
        paths = {(r.path, r.role) for r in refs}
        self.assertIn(("raw/one.bin", "input"), paths)
        self.assertIn(("raw/two.bin", "input"), paths)
        self.assertIn(("processed/three.bin", "output"), paths)
        self.assertIn(("processed/four.bin", "input"), paths)
        self.assertIn(("processed/five.bin", "output"), paths)

    def test_variadic_returns_and_competing_paths(self):
        refs = self.inspect({"scripts/util.R": '''
location <- function(...) {
  message(file.path("output", ...))
  file.path("data", "processed", ...)
}
read.csv(location("live.csv"))
ambiguous <- function(...) {
  if (raw) return(file.path("data", "raw", ...))
  file.path("output", ...)
}
read.csv(ambiguous("conditional.csv"))
'''})
        self.assertIn((6, "processed/live.csv"), {(r.line, r.path) for r in refs})
        self.assertTrue(any(r.line == 11 and UNKNOWN in r.path for r in refs))
        self.assertFalse(any(r.operation == "ambiguous_wrapper" and r.line == 2 for r in refs))

    def test_direct_write_target_and_keyword(self):
        refs = self.inspect({"scripts/send.py": '''
ROOT = Path("data/raw/downloads")
def send(page, transfers, target):
    print(f"Saving {target.name}")
    target.parent.mkdir(parents=True, exist_ok=True)
    transfers[0].save_as(target)
send(page, transfers, ROOT / name)
send(page, target=ROOT / "known.zip", transfers=transfers)
read_rows(ROOT / "index.csv")
'''})
        uses = {(r.line, r.operation, r.role, r.path) for r in refs}
        self.assertIn((7, "send", "output", "raw/downloads/" + UNKNOWN), uses)
        self.assertIn((8, "send", "output", "raw/downloads/known.zip"), uses)
        self.assertIn((9, "read_rows", "input", "raw/downloads/index.csv"), uses)
        self.assertFalse(any(r.line == 7 and r.role == "input" for r in refs))
        self.assertTrue(any(r.line == 6 and r.role == "output" and UNKNOWN in r.path for r in refs))

    def test_rebound_parameter_and_other_sinks(self):
        refs = self.inspect({"scripts/sinks.py": '''
def discard(target):
    target = other
    stream.save_as(target)
discard(Path("data/raw/a.zip"))
def mixed(target):
    frame = pd.read_csv(target)
    stream.save_as(target)
mixed(Path("data/raw/b.zip"))
def publish(target):
    target.write_bytes(blob)
publish = replacement
publish(Path("data/raw/c.zip"))
'''})
        self.assertFalse(any(r.line in {5, 9, 13} and r.role == "output" for r in refs))
        self.assertIn((7, "raw/b.zip", "input"), {(r.line, r.path, r.role) for r in refs})

    def test_python_messages_and_documentation(self):
        refs = self.inspect({"scripts/report.py": '''
"""Input examples include data/raw/archive/*.csv."""
def note(msg):
    print(msg, flush=True)
out = Path("/workspace/data/processed/location with spaces.csv")
note(f"💾 Wrote {out}  (rows: {len(rows):,})")
print(f"Saving {out.parent / key}")
pd.read_csv(f"data/raw/{name}.csv")
print(pd.read_csv("data/raw/inside.csv"))
'''})
        self.assertTrue(any(r.line == 2 and r.role == "historical" for r in refs))
        self.assertFalse(any(r.line == 2 and r.role == "input" for r in refs))
        self.assertEqual({r.path for r in refs if r.line == 6 and r.logic},
                         {"processed/location with spaces.csv"})
        self.assertEqual({r.expression for r in refs if r.line == 6 and r.logic}, {"out"})
        self.assertFalse(any("rows:" in r.path for r in refs))
        self.assertTrue(any(r.line == 7 and UNKNOWN in r.path for r in refs))
        self.assertIn("raw/" + UNKNOWN + ".csv", {r.path for r in refs})
        self.assertIn(("read_csv", "raw/inside.csv"), {(r.operation, r.path) for r in refs})

    def test_arithmetic_and_ambiguous_division(self):
        refs = self.inspect({"scripts/model.py": '''
count = int(events.sum())
pct = count / (count + misses)
density = (top[1] - bottom[1]) / (top[0] - bottom[0])
size = int(value) / 1024**3
maybe = root / leaf
pd.read_csv(root / child)
actual = Path("data/raw") / f"{count}.csv"
dynamic = base / ("x" * 2)
'''})
        self.assertFalse(any(2 <= r.line <= 5 for r in refs))
        self.assertTrue({6, 7, 9} <= {r.line for r in refs if UNKNOWN in r.path})
        self.assertTrue(any(r.line == 8 and r.path.startswith("raw/") for r in refs))

    def test_read_lines_of_unknown_markdown(self):
        refs = self.inspect({"scripts/replay.R": '''
saved_instructions <- file.path(config$decision_run, "instructions.md")
text <- paste(readLines(saved_instructions, warn = FALSE), collapse = " ")
'''})
        self.assertIn(("readLines", "saved_instructions", "input", UNKNOWN),
                      {(r.operation, r.expression, r.role, r.path) for r in refs})

    def test_ggsave_selects_filename_only(self):
        refs = self.inspect({"scripts/figure.R": '''
ggplot2::ggsave(here("data", "processed", "a.pdf"), plot = plot_path, width = width_path)
ggsave(plot = draw(read.csv(here("data", "raw", "points.csv"))),
       width = width_path, filename = here("data", "processed", "b.pdf"))
ggsave(plot_path, filename = destination)
ggsave(filename = file.path(here("data", "processed"), name))
'''})
        targets = {(r.line, r.path) for r in refs if r.role == "output"}
        self.assertEqual(targets, {(2, "processed/a.pdf"), (4, "processed/b.pdf"),
                                   (5, UNKNOWN), (6, "processed/" + UNKNOWN)})
        self.assertFalse(any(r.expression in {"plot_path", "width_path"} for r in refs))
        self.assertIn(("read.csv", "raw/points.csv", "input"),
                      {(r.operation, r.path, r.role) for r in refs})

    def test_variadic_prefix_and_local_binding(self):
        refs = self.inspect({"scripts/folders.R": '''
root <- "output"
local_path <- function(...) {
  root <- here("data", "raw")
  file.path(root, ...)
}
read.csv(local_path("events.csv"))
location <- function(...) file.path(runtime_dir, ...)
read.csv(location("other.csv"))
'''})
        self.assertIn((7, "raw/events.csv", "input"), {(r.line, r.path, r.role) for r in refs})
        self.assertTrue({8, 9} <= {r.line for r in refs if UNKNOWN in r.path})
        self.assertFalse(any(r.operation == "ambiguous_wrapper" for r in refs))

    def test_temporary_flags_and_embedded_alias(self):
        refs = self.inspect({"tests/child.py": '''
def exercise(root):
    def run(argv):
        subprocess.run(["Rscript", *argv], cwd=root)
    data = root / "data/processed"
    labels = f"--labels={data / 'labels.csv'}"
    run([labels, f"--dest={data / 'output'}"])
    run(["-e", 'd <- "data/processed/test"'])
    corpus = "data/processed/input.csv"
    run(["-e", f'write.csv(x, "{corpus}")'])
    actual = "data/raw/live.csv"
    run(["-e", f'write.csv(x, "{actual}")'])
    pd.read_csv(actual)
    run([f"--bad={data / '..' / '..' / 'data/raw/escaped.csv'}"])
    run([f"--live={Path('/repo/data/raw/live.csv')}"])
with tempfile.TemporaryDirectory() as directory:
    exercise(Path(directory))
'''})
        for line in (6, 7, 8, 9):
            self.assertEqual({r.role for r in refs if r.line == line}, {"fixture"}, refs)
        self.assertTrue({11, 13, 14, 15} <= {r.line for r in refs if r.role != "fixture"})

    def test_mixed_subprocess_roots_and_changed_cwd(self):
        refs = self.inspect({"tests/mixed.py": '''
def mixed(args):
    subprocess.run(args, cwd=tempfile.mkdtemp())
    subprocess.run(args, cwd=project)
mixed(["-e", 'd <- "data/raw/real"'])
subprocess.run(["-e", 'setwd(project); d <- "data/raw/relative"'], cwd=tempfile.mkdtemp())
subprocess.run(["-e", 'd <- "/repo/data/raw/absolute"'], cwd=tempfile.mkdtemp())
'''})
        self.assertFalse(any(r.role == "fixture" for r in refs))
        self.assertTrue({5, 6, 7} <= {r.line for r in refs if r.role == "input"})

    def test_arcgis_layers_and_regular_files(self):
        refs = self.inspect({"scripts/layers.py": '''import arcpy
db = Path("data/temp/points.gdb")
layer = db / "features" / "addresses"
arcpy.da.SearchCursor(layer, ["id"])
package = Path("data/temp/speed.gpkg")
arcpy.management.Merge(rows, package / "links")
arcpy.conversion.ExportFeatures(package / "main.links", layer)
pd.read_csv(db / "broken.csv")
open(layer)
arcpy.da.SearchCursor(db / dynamic_layer, ["x"])
'''})
        uses = {(r.line, r.role, r.path) for r in refs}
        self.assertIn((4, "input", "temp/points.gdb"), uses)
        self.assertIn((6, "output", "temp/speed.gpkg"), uses)
        self.assertIn((7, "input", "temp/speed.gpkg"), uses)
        self.assertIn((7, "output", "temp/points.gdb"), uses)
        self.assertIn((8, "input", "temp/points.gdb/broken.csv"), uses)
        self.assertIn((9, "input", "temp/points.gdb/features/addresses"), uses)
        self.assertTrue(any(r.line == 10 and UNKNOWN in r.path for r in refs))
        self.assertTrue(any(r.line == 3 and "features/addresses" in r.review for r in refs))

    def test_output_message_and_unrelated_path(self):
        refs = self.inspect({"scripts/log.py": '''def log(message):
    print(message, flush=True)
dest = Path("data/processed/table.parquet")
other = Path("data/raw/source.csv")
df.to_parquet(dest)
log(f"Wrote {dest} again")
df.to_parquet(dest)
log(f"Wrote {dest} ({other})")
'''})
        uses = {(r.line, r.role, r.path) for r in refs if r.logic}
        self.assertIn((8, "output", "processed/table.parquet"), uses)
        self.assertIn((8, "input", "raw/source.csv"), uses)

    def test_r_prose_and_anchored_suffix(self):
        refs = self.inspect({"scripts/message.R": r'''
message("Stopped due to data loading error.")
stop("Unexpected files in data/processed.")
sql <- "COPY tab TO 'data/processed/results.csv'"
draw <- function(name) {
  out <- file.path(here("output", "figures"), name)
  slide <- sub("\\.pdf$", "_slide.pdf", out)
  ggsave(slide)
}
source <- here("data", "processed", "plot.pdf")
dest <- sub("\\.pdf$", "_slide.pdf", source)
ggsave(dest)
ggsave(filename = unknown_name)
'''})
        self.assertFalse(any(r.line in (2, 8) for r in refs))
        self.assertIn((3, "processed"), {(r.line, r.path) for r in refs})
        self.assertIn((4, "output", "processed/results.csv"), {(r.line, r.role, r.path) for r in refs})
        self.assertIn((12, "output", "processed/plot_slide.pdf"),
                      {(r.line, r.role, r.path) for r in refs})
        self.assertTrue(any(r.line == 13 and UNKNOWN in r.path for r in refs))

    def test_subprocess_arguments_and_temp_escape(self):
        refs = self.inspect({
            "tests/child.py": '''
def command(args):
    subprocess.run(args, cwd=tempfile.mkdtemp())
command([pd.read_csv("data/processed/live.csv")])
command(["-e", pd.read_csv("data/raw/other.csv")])
''',
            "tests/escape.R": 'read.csv(file.path(tempdir(), "..", "data", "raw", "escaped.csv"))',
        })
        self.assertTrue({"processed/live.csv", "raw/other.csv", "raw/escaped.csv"} <=
                        {r.path for r in refs if r.role == "input"})
        self.assertFalse(any(r.role == "fixture" for r in refs))

    def test_python_positions_and_temporary_project(self):
        refs = self.inspect({"tests/embedded.py": '''
def exercise(root):
    work = root / "data" / "raw"
    work.mkdir()
    def command(args):
        subprocess.run(args, cwd=root)
    command(["-e", """x <- arrow::read_parquet("data/raw/one.parquet")
                     y <- arrow::read_parquet("data/raw/two.parquet")"""])
with tempfile.TemporaryDirectory() as directory:
    exercise(Path(directory))
live = Path("data/processed") / "example.parquet"
'''})
        self.assertIn((7, "raw/one.parquet", "fixture"), {(r.line, r.path, r.role) for r in refs})
        self.assertIn((8, "raw/two.parquet", "fixture"), {(r.line, r.path, r.role) for r in refs})
        self.assertTrue(any(r.path == "processed/example.parquet" and r.role == "input" for r in refs))
        self.assertFalse(any(r.path == "raw" and r.role != "fixture" for r in refs))


if __name__ == "__main__":
    unittest.main()
