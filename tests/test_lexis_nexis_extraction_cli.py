"""Run U3, three extractions and fresh/offline adjudication on two synthetic articles."""

import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile

PROJECT = Path(__file__).resolve().parents[1]
SCRIPT = Path("scripts/R/03_data_enrichment/extract_lexis_nexis_events.R")


def stub():
    if sys.argv[1:] == ["--version"]:
        print("fixture 1")
        return
    codex = Path(sys.argv[0]).name == "codex"
    model = sys.argv[sys.argv.index("-m" if codex else "--model") + 1]
    # An unexpected adjudicator call must fail locally.
    if codex and model != "fixture-extractor":
        sys.exit(99)
    ids = re.findall(r"^article_id: (.+)$", sys.stdin.read(), flags=re.MULTILINE)
    text = "A sewer burst at Main Street."
    if model == "fixture-classifier":
        rows = [dict(article_id=id_, reason="A sewer burst", supporting_quote=text,
                     sewage_pollution_coverage=1, storm_overflow_specific=0,
                     needs_review=0, pathway_evidence=["other"]) for id_ in ids]
        output = dict(n_input=len(ids), classifications=rows)
    else:
        assert model == "fixture-extractor"
        with Path("calls.txt").open("a") as stream:
            print(*ids, file=stream)
        if os.environ.get("FAIL_EXTRACTION"):
            print("fixture failure", file=sys.stderr)
            sys.exit(1)
        event = dict(event_kind="incident", pathway=["other"], operator=None, polluter_type="unknown",
                     period_text=None, non_uk=0, evidence_quote=text, mentions=[
                         dict(name="Main Street", type="street", role="affected_place", quote=text)])
        rows = [dict(article_id=id_, reason="Fixture decision", events=[event] if id_ == "0001" else [])
                for id_ in ids]
        output = dict(n_input=len(ids), extractions=rows)
    if codex:
        Path(sys.argv[sys.argv.index("-o") + 1]).write_text(json.dumps(output))
        print('{"type":"turn.completed","usage":{"input_tokens":11,"output_tokens":7}}')
    else:
        print(json.dumps(dict(subtype="success", structured_output=output, duration_ms=1234)))


def exercise(root):
    (root / ".here").touch()
    stage = SCRIPT.parent
    classifier = stage / "classify_lexis_nexis_articles.R"
    combiner = stage / "combine_lexis_nexis_classifications.R"
    adjudicator = stage / "adjudicate_lexis_nexis_extractions.R"
    helpers = Path("scripts/R/utils")
    for path in (SCRIPT, classifier, combiner, adjudicator, helpers / "script_setup.R",
                 helpers / "lexis_nexis_runs.R", helpers / "lexis_nexis_extraction.R",
                 helpers / "lexis_nexis_adjudication.R"):
        (root / path.parent).mkdir(parents=True, exist_ok=True)
        shutil.copyfile(PROJECT / path, root / path)
    prompts = Path("scripts/prompts/lexis_nexis")
    shutil.copytree(PROJECT / prompts, root / prompts)
    bindir = root / "bin"
    bindir.mkdir()
    cli = bindir / "claude"
    cli.write_text(f"#!{sys.executable}\n" + Path(__file__).read_text())
    cli.chmod(0o700)
    (bindir / "codex").symlink_to(cli)
    (root / ".codex").mkdir()
    (root / ".codex/auth.json").write_text("{}")
    env = dict(os.environ, HOME=str(root), CODEX_HOME=str(root / ".codex"), PATH=f"{bindir}:{os.environ['PATH']}")
    data = root / "data/processed/lexis_nexis"
    data.mkdir(parents=True)
    (data / "extraction_examples.md").write_text("## Synthetic examples\n")

    def run(args, failure=None, **extra):
        result = subprocess.run(["Rscript", "--vanilla", *args], cwd=root,
                                env=env | extra, capture_output=True, text=True)
        if failure is None:
            assert result.returncode == 0, result.stderr
        else:
            assert result.returncode != 0 and failure in result.stderr, result.stderr

    run(["-e", '''d <- "data/processed/lexis_nexis"
        f <- c("0001.docx", "0002.docx")
        arrow::write_parquet(data.frame(file=f, source="Fixture", date=as.Date("2026-01-01"),
          heading="Test", body="A sewer burst at Main Street.", year=2026L, month=1L,
          month_id=1L, qtr_id=1L), file.path(d, "sample.parquet"))
        arrow::write_parquet(data.frame(year=2026L, month=1L, month_id=1L,
          qtr_id=1L, article_count=2L), file.path(d, "months.parquet"))'''])
    inputs = [f"--corpus={data / 'sample.parquet'}", f"--runs-dir={data / 'runs'}"]
    for i in range(1, 4):
        run([classifier, *inputs, f"--run-id=vote_{i}", f"--seed={i}", "--sample=all",
             "--tool=claude", "--model=fixture-classifier"])
    run([combiner, *inputs, "--source-runs=vote_1,vote_2,vote_3",
         f"--monthly={data / 'months.parquet'}", f"--output-dir={data / 'combined'}"])
    labels = f"--labels={data / 'combined/article_coverage_labels.parquet'}"
    extraction = [SCRIPT, *inputs, labels, "--model=fixture-extractor", "--max-attempts=1"]
    args = [*extraction, "--run-id=test", "--seed=1", "--workers=1", "--batch-size=1"]
    run([*args, "--max-batches=1"], failure="Unresolved batches", FAIL_EXTRACTION="1")
    run([*args, "--max-batches=1"])
    output = data / "runs/test"
    assert not (output / "extractions.parquet").exists()
    first = json.loads((output / "raw/batch_001.json").read_text())
    assert first["batch_attempt"] == 2 and first["duration_ms"] == 1234
    run(args)
    run(["-e", '''x <- arrow::read_parquet("data/processed/lexis_nexis/runs/test/extractions.parquet")
                  stopifnot(identical(sort(x$article_id), c("0001","0002")), sum(x$n_events) == 1L)'''])
    # The second extraction goes through Codex, which returns its answer in the -o file.
    run([*extraction, "--run-id=extract_2", "--seed=2", "--tool=codex"])
    run([*extraction, "--run-id=extract_3", "--seed=3"])
    run(["-e", '''b <- arrow::read_parquet("data/processed/lexis_nexis/runs/extract_2/batches.parquet")
                  x <- arrow::read_parquet("data/processed/lexis_nexis/runs/extract_2/extractions.parquet")
                  stopifnot(b$models == "fixture-extractor", b$output_tokens == 7L,
                            identical(sort(x$article_id), c("0001","0002")))'''])
    judge = [adjudicator, *inputs, labels, f"--output-root={data / 'decisions'}"]
    run([*judge, "--mode=fresh", "--source-runs=test,extract_2,extract_3", "--run-id=primary",
         "--seed=4", "--model=fixture-judge"])
    run([*judge, "--mode=replay", f"--decision-run={data / 'decisions/primary'}", "--run-id=copy"])
    info = json.loads((data / "decisions/primary/run_info.json").read_text())
    assert info["model"] == "fixture-judge" and info["source_models"] == ["fixture-extractor"] * 3
    run(["-e", '''d <- "data/processed/lexis_nexis/decisions"
        for (f in c("article_status", "extractions", "events", "mentions")) {
          filename <- paste0(f, ".parquet")
          stopifnot(identical(arrow::read_parquet(file.path(d, "primary", filename)),
                              arrow::read_parquet(file.path(d, "copy", filename))))
        }
        m <- arrow::read_parquet(file.path(d, "copy/mentions.parquet"))
        stopifnot(identical(m$article_id, "0001"), m$event_index == 1L, m$mention_index == 1L,
                  m$name == "Main Street")'''])
    calls = (root / "calls.txt").read_bytes()
    run(args)
    run([*args, "--effort=high"], failure="different settings: effort")
    assert calls == (root / "calls.txt").read_bytes()


if __name__ == "__main__":
    if Path(sys.argv[0]).name in {"claude", "codex"}:
        stub()
    else:
        with tempfile.TemporaryDirectory() as tmp:
            exercise(Path(tmp))
        print("Archive-free classification, three extractions, adjudication, replay and resume passed.")
