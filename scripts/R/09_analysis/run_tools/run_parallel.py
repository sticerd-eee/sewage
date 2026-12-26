#!/usr/bin/env python3
"""Run analysis scripts in parallel with outputs redirected into temp/analysis_runs/<variant>.

Usage: run_parallel.py <variant> <jobs.tsv> [--mem-gb 50] [--max-jobs 10] [--only name,name] [--timeout-min 0]

Jobs run phase by phase. Within a phase a job starts when the memory weights of
the running jobs plus its own fit the budget and fewer than max-jobs are running.
Each job runs with data.table limited to one thread, and its peak memory is
reported. Logs go to temp/analysis_runs/<variant>/logs/<name>.log. An optional sixth
field of the jobs file, args, holds command-line arguments for the script.
"""

from __future__ import annotations

import argparse
import os
import re
import shlex
import signal
import subprocess
import time
from pathlib import Path


TOOLS = Path(__file__).resolve().parent
REPO = TOOLS.parents[3]
JOB_FIELDS = ("name", "script", "mode", "phase", "mem_gb")
PEAK_MEMORY_RE = re.compile(r"(\d+)\s+maximum resident set size")


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Run analysis scripts in parallel with outputs redirected into temp/."
    )
    parser.add_argument("variant", help="Name of the output folder under temp/analysis_runs/.")
    parser.add_argument("jobs", type=Path, help="Tab-separated jobs file.")
    parser.add_argument("--mem-gb", type=float, default=50, help="Memory budget for running jobs.")
    parser.add_argument("--max-jobs", type=int, default=10, help="Most jobs to run at once.")
    parser.add_argument("--only", default="", help="Comma-separated job names to run.")
    parser.add_argument(
        "--timeout-min", type=float, default=0, help="Stop a job after this many minutes (0 = never)."
    )
    return parser


def read_jobs(path: Path, only: set[str]) -> list[dict]:
    jobs = []
    for number, line in enumerate(path.read_text().splitlines(), start=1):
        if not line.strip() or line.startswith("#"):
            continue
        fields = line.split("\t")
        if len(fields) not in (len(JOB_FIELDS), len(JOB_FIELDS) + 1):
            raise SystemExit(
                f"{path}:{number}: expected {len(JOB_FIELDS)} tab-separated fields "
                f"({', '.join(JOB_FIELDS)}) and an optional args field."
            )
        name, script, mode, phase, mem = fields[: len(JOB_FIELDS)]
        script_args = shlex.split(fields[len(JOB_FIELDS)]) if len(fields) > len(JOB_FIELDS) else []
        if only and name not in only:
            continue
        if "--export-dir=$SEWAGE_LEXIS_EXPORT_DIR" in script_args:
            export_dir = os.environ.get("SEWAGE_LEXIS_EXPORT_DIR")
            if not export_dir:
                raise SystemExit(f"Set SEWAGE_LEXIS_EXPORT_DIR before running {name}.")
            index = script_args.index("--export-dir=$SEWAGE_LEXIS_EXPORT_DIR")
            script_args[index] = f"--export-dir={export_dir}"
        if not (REPO / script).is_file():
            raise SystemExit(f"Missing script: {script}")
        jobs.append(
            {
                "name": name,
                "script": script,
                "mode": mode,
                "phase": int(phase),
                "mem": float(mem),
                "args": script_args,
            }
        )
    return jobs


def start_job(job: dict, variant: str, log_dir: Path) -> None:
    job["log"] = open(log_dir / f"{job['name']}.log", "w")
    job["proc"] = subprocess.Popen(
        [
            "/usr/bin/time",
            "-l",
            os.environ.get("RSCRIPT_BIN", "Rscript"),
            str(TOOLS / "run_redirected.R"),
            variant,
            job["script"],
            job["mode"],
            *job["args"],
        ],
        cwd=REPO,
        stdout=job["log"],
        stderr=subprocess.STDOUT,
        stdin=subprocess.DEVNULL,
        start_new_session=True,
    )
    job["start"] = time.time()


def stop_job(job: dict) -> None:
    try:
        os.killpg(job["proc"].pid, signal.SIGTERM)
    except ProcessLookupError:
        pass


def finish_job(job: dict, code: int, log_dir: Path) -> tuple[str, int, float, float]:
    job["log"].close()
    minutes = (time.time() - job["start"]) / 60
    peak = PEAK_MEMORY_RE.search((log_dir / f"{job['name']}.log").read_text())
    peak_gb = int(peak.group(1)) / 1024**3 if peak else float("nan")
    return job["name"], code, minutes, peak_gb


def run_phase(
    jobs: list[dict], args: argparse.Namespace, log_dir: Path, started: float
) -> list[tuple[str, int, float, float]]:
    pending = sorted(jobs, key=lambda job: -job["mem"])
    running: list[dict] = []
    results = []
    try:
        while pending or running:
            for job in list(pending):
                used = sum(other["mem"] for other in running)
                fits = used + job["mem"] <= args.mem_gb or not running
                if len(running) < args.max_jobs and fits:
                    start_job(job, args.variant, log_dir)
                    running.append(job)
                    pending.remove(job)
                    print(f"[{time.time() - started:6.0f}s] start  {job['name']}", flush=True)
            time.sleep(2)
            for job in list(running):
                code = job["proc"].poll()
                timed_out = args.timeout_min and time.time() - job["start"] > args.timeout_min * 60
                if code is None and timed_out:
                    stop_job(job)
                    code = job["proc"].wait()
                    print(f"[{time.time() - started:6.0f}s] TIMEOUT {job['name']}", flush=True)
                if code is None:
                    continue
                running.remove(job)
                result = finish_job(job, code, log_dir)
                results.append(result)
                print(
                    f"[{time.time() - started:6.0f}s] {'done ' if code == 0 else 'FAIL '} "
                    f"{result[0]} ({result[2]:.1f} min, peak {result[3]:.1f} GB, exit {code})",
                    flush=True,
                )
    finally:
        for job in running:
            stop_job(job)
            job["log"].close()
    return results


def main() -> int:
    args = build_parser().parse_args()
    jobs = read_jobs(args.jobs, set(filter(None, args.only.split(","))))
    if not jobs:
        raise SystemExit("No jobs selected.")

    log_dir = REPO / "temp" / "analysis_runs" / args.variant / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    started = time.time()
    results = []
    for phase in sorted({job["phase"] for job in jobs}):
        results += run_phase(
            [job for job in jobs if job["phase"] == phase], args, log_dir, started
        )

    failed = [result for result in results if result[1] != 0]
    print(
        f"\n{len(results)} jobs, {len(failed)} failed, "
        f"wall {(time.time() - started) / 60:.1f} min, "
        f"serial equivalent {sum(result[2] for result in results):.1f} min"
    )
    for name, _, _, _ in failed:
        print(f"  FAILED {name}: see {log_dir / (name + '.log')}")
    return 1 if failed else 0


if __name__ == "__main__":
    raise SystemExit(main())
