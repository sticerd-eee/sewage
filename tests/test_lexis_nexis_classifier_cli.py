#!/usr/bin/env python3
"""Run with python3 tests/test_lexis_nexis_classifier_cli.py after rv sync.

The file doubles as the stub `claude` and `codex` executables.
"""

import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest


PROJECT = Path(__file__).resolve().parents[1]
CLASSIFIER = Path("scripts/R/03_data_enrichment/classify_lexis_nexis_articles.R")


def stub_cli():
    """Record every invocation, including version probes, in the temporary project."""
    log = Path("calls.txt")
    if sys.argv[1:] == ["--version"]:
        with log.open("a") as stream:
            print("version", file=stream)
        if os.environ.get("FAIL_VERSION"):
            return 1
        print(os.environ.get("STUB_VERSION", "fixture 1"))
        return 0

    article_id, = re.findall(r"^article_id: (.+)$", sys.stdin.read(), re.MULTILINE)
    with log.open("a") as stream:
        print(article_id, file=stream)
    attempt = log.read_text().splitlines().count(article_id)
    if attempt <= int(os.environ.get("FAIL_FIRST", "0")):
        print(f"Fixture failure on attempt {attempt}", file=sys.stderr)
        return 1

    row = dict(article_id=article_id, sewage_pollution_coverage=0, storm_overflow_specific=0,
               needs_review=0, pathway_evidence=[], reason="Fixture decision", supporting_quote=None)
    output = dict(n_input=1, classifications=[row])
    if Path(sys.argv[0]).name == "codex":
        if attempt == 1:
            print('{"warning":"unexpected event"}')
            return 0
        row["supporting_quote"] = "  "
        print(json.dumps(dict(type="item.completed", item=dict(type="agent_message", text=json.dumps(output)))))
        print('{"type":"turn.completed","usage":{}}')
    else:
        print(json.dumps(dict(subtype="success", structured_output=output)))
    return 0


class ClassifierCLI(unittest.TestCase):
    def test_two_article_run(self):
        with tempfile.TemporaryDirectory() as tmp:
            self.exercise_run(Path(tmp))

    def exercise_run(self, root):
        (root / ".here").touch()
        for path in (CLASSIFIER, Path("scripts/R/utils/script_setup.R"), Path("scripts/R/utils/lexis_nexis_runs.R"),
                     Path("scripts/prompts/lexis_nexis/classification_v3.md"),
                     Path("scripts/prompts/lexis_nexis/classification_v3_schema.json")):
            (root / path.parent).mkdir(parents=True, exist_ok=True)
            shutil.copyfile(PROJECT / path, root / path)
        bindir = root / "bin"
        bindir.mkdir()
        stub = bindir / "claude"
        shutil.copyfile(__file__, stub)
        stub.chmod(0o755)
        (bindir / "codex").symlink_to(stub)
        rscript = shutil.which("Rscript")
        self.assertIsNotNone(rscript, "Rscript must be on PATH")
        libraries = os.environ.get("R_LIBS") or subprocess.check_output(
            [rscript, "-e", 'cat(paste(.libPaths(), collapse=.Platform$path.sep))'],
            cwd=PROJECT, text=True,
        ).strip()
        env = {"HOME": str(root), "PATH": str(bindir) + os.pathsep + os.environ["PATH"],
               "R_LIBS": libraries}

        def run_r(args, *, error=None, **settings):
            proc = subprocess.run([rscript, "--vanilla", *args], cwd=root, env={**env, **settings},
                                  capture_output=True, text=True, timeout=90)
            output = proc.stdout + proc.stderr
            if error is None:
                self.assertEqual(proc.returncode, 0, output)
            else:
                self.assertNotEqual(proc.returncode, 0, output)
                self.assertIn(error, output)

        data = root / "data/processed/lexis_nexis"
        data.mkdir(parents=True)
        corpus = "data/processed/lexis_nexis/article_corpus.parquet"
        run_r(["-e", f'''arrow::write_parquet(data.frame(file=c("0001.docx","0002.docx"),
               source="Fixture", date=as.Date("2020-01-01"), heading="Fixture",
               body="Invented example"), "{corpus}")'''])
        log = root / "calls.txt"
        args = [str(CLASSIFIER), "--run-id=fixture", "--seed=42", "--tool=claude",
                "--batch-size=1", "--workers=1", "--max-attempts=2"]
        run_r(args, error="Choose --sample")
        self.assertFalse(log.exists())
        self.assertFalse((root / "output").exists())
        self.assertFalse((data / "llm_runs").exists())
        args.append("--sample=all")
        run = data / "llm_runs/fixture"
        # A mistyped input must not bind the run ID to a missing file.
        run_r([*args, "--corpus=nope.parquet"], error="File not found")
        self.assertFalse((run / "run_info.json").exists())
        first_batch = [*args, "--max-batches=1"]
        run_r(first_batch, error="status", FAIL_VERSION="1")
        self.assertFalse((run / "run_info.json").exists())

        # Exhaust both attempts, then resume. Attempt numbers continue and the saved
        # failure records stay untouched.
        run_r(first_batch, error="Unresolved batches", FAIL_FIRST="2")
        invalid = run / "raw/invalid"
        history = {p.name: p.read_bytes() for p in invalid.glob("*.json")}
        self.assertEqual(set(history), {"batch_001_attempt_1.json", "batch_001_attempt_2.json"})
        for attempt in (1, 2):
            record = json.loads(history[f"batch_001_attempt_{attempt}.json"])
            self.assertIn(f"Fixture failure on attempt {attempt}", record["stderr"])
        run_r(first_batch, FAIL_FIRST="3")
        self.assertEqual(history, {name: (invalid / name).read_bytes() for name in history})
        self.assertTrue((invalid / "batch_001_attempt_3.json").is_file())
        raw = run / "raw/batch_001.json"
        self.assertEqual(json.loads(raw.read_text())["batch_attempt"], 4)
        self.assertFalse((run / "raw/batch_002.json").exists())
        self.assertFalse((run / "classifications.parquet").exists())

        # Finish the run, then rerun from cache without calling the CLI.
        run_r(args, STUB_VERSION="fixture 2")
        run_r(["-e", '''x <- arrow::read_parquet("data/processed/lexis_nexis/llm_runs/fixture/classifications.parquet")
                        b <- arrow::read_parquet("data/processed/lexis_nexis/llm_runs/fixture/batches.parquet")
                        stopifnot(identical(sort(x$article_id), c("0001","0002")),
                                  identical(b$cli_version[order(b$batch)], c("fixture 1","fixture 2")),
                                  identical(x$batch_attempt[order(x$batch)], c(4L,1L)))'''])
        calls = log.read_text().splitlines()
        run_r(args)
        self.assertEqual(log.read_text().splitlines(), calls)

        # Changed settings are refused without new calls.
        run_r([*args, "--effort=low"], error="different settings: effort")
        # A response cut short by a hard kill is reported by name.
        saved = raw.read_bytes()
        raw.write_bytes(saved[:20])
        run_r(args, error="Unreadable response")
        raw.write_bytes(saved)
        self.assertEqual(log.read_text().splitlines(), calls)

        # Codex must retain a malformed JSONL attempt and collect the successful retry.
        (root / ".codex").mkdir()
        (root / ".codex/auth.json").write_text("{}")
        log.unlink()
        run_r([str(CLASSIFIER), "--run-id=codex_stub", "--sample=all", "--seed=42",
               "--tool=codex", "--batch-size=1"])
        codex_run = data / "llm_runs/codex_stub"
        failure = json.loads((codex_run / "raw/invalid/batch_001_attempt_1.json").read_text())
        self.assertIn("unexpected event", failure["stdout"])
        self.assertEqual(failure["cli_version"], "fixture 1")
        run_r(["-e", '''x <- arrow::read_parquet("data/processed/lexis_nexis/llm_runs/codex_stub/classifications.parquet")
                        stopifnot(nrow(x) == 2L, all(x$batch_attempt == 2L), all(is.na(x$quote_found)))'''])


if __name__ == "__main__":
    if Path(sys.argv[0]).name in {"claude", "codex"}:
        sys.exit(stub_cli())
    unittest.main()
