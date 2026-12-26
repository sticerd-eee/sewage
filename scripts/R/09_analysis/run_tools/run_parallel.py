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
import sys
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
    parser.add_argument("--only", help="Comma-separated job names to run.")
    parser.add_argument(
        "--timeout-min", type=timeout_minutes, default=0, help="Time limit in minutes (0 = never)."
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
        name, script, mode, phase, mem, *extra = fields
        if only and name not in only:
            continue
        try:
            script_args = shlex.split(extra[0]) if extra else []
        except ValueError as error:
            raise SystemExit(f"{path}:{number}: {error}") from error
        export_arg = "--export-dir=$SEWAGE_LEXIS_EXPORT_DIR"
        if export_arg in script_args:
            export_dir = os.environ.get("SEWAGE_LEXIS_EXPORT_DIR")
            if not export_dir:
                raise SystemExit(f"Set SEWAGE_LEXIS_EXPORT_DIR before running {name}.")
            script_args[script_args.index(export_arg)] = f"--export-dir={export_dir}"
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
    missing = only - {job["name"] for job in jobs}
    if missing:
        raise SystemExit("Unknown jobs: " + ", ".join(sorted(missing)))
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
    job["start"] = time.monotonic()


def stop_job(job: dict) -> None:
    proc = job["proc"]
    try:
        os.killpg(proc.pid, signal.SIGTERM)
        time.sleep(1)
        proc.poll()  # Reap the time wrapper before signalling any remaining workers.
        os.killpg(proc.pid, signal.SIGKILL)
    except ProcessLookupError:
        pass
    proc.wait(timeout=5)


def finish_job(job: dict, code: int, log_dir: Path) -> tuple[str, int, float, float]:
    job["log"].close()
    minutes = (time.monotonic() - job["start"]) / 60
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
        while (pending or running) and not args.stop_signal:
            used = sum(job["mem"] for job in running)
            for job in list(pending):
                if args.stop_signal or len(running) >= args.max_jobs:
                    break
                if not running or used + job["mem"] <= args.mem_gb:
                    start_job(job, args.variant, log_dir)
                    running.append(job)
                    used += job["mem"]
                    pending.remove(job)
                    print(f"[{time.monotonic() - started:6.0f}s] start  {job['name']}", flush=True)
            time.sleep(2)
            for job in list(running):
                code = job["proc"].poll()
                timed_out = args.timeout_min and time.monotonic() - job["start"] > args.timeout_min * 60
                if code is None and timed_out:
                    stop_job(job)
                    code = 124
                    print(f"[{time.monotonic() - started:6.0f}s] TIMEOUT {job['name']}", flush=True)
                if code is None:
                    continue
                running.remove(job)
                result = finish_job(job, code, log_dir)
                results.append(result)
                print(
                    f"[{time.monotonic() - started:6.0f}s] {'done ' if code == 0 else 'FAIL '} "
                    f"{result[0]} ({result[2]:.1f} min, peak {result[3]:.1f} GB, exit {code})",
                    flush=True,
                )
    finally:
        for job in running:
            try:
                stop_job(job)
            except subprocess.TimeoutExpired as error:
                print(f"Failed to reap {job['name']}: {error}", file=sys.stderr)
            finally:
                job["log"].close()
    return results


def main() -> int:
    args = build_parser().parse_args()
    if args.max_jobs < 1:
        raise SystemExit("--max-jobs must be positive.")
    if not re.fullmatch(r"[\w-][\w.-]*", args.variant):
        raise SystemExit("Use a single local variant name.")
    only = set(args.only.split(",")) if args.only is not None else set()
    if "" in only:
        raise SystemExit("--only requires nonempty job names.")
    jobs = read_jobs(args.jobs, only)
    if not jobs:
        raise SystemExit("No jobs selected.")

    log_dir = REPO / "temp" / "analysis_runs" / args.variant / "logs"
    log_dir.mkdir(parents=True, exist_ok=True)
    os.environ.pop("EDM_COMMISSION_FIGURE_DIR", None)

    # Finish registering any worker being launched before stopping its process group.
    args.stop_signal = None

    def request_stop(signum, frame):
        args.stop_signal = signum

    signal.signal(signal.SIGHUP, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    started = time.monotonic()
    results = []
    for phase in sorted({job["phase"] for job in jobs}):
        results += run_phase(
            [job for job in jobs if job["phase"] == phase], args, log_dir, started
        )
        if args.stop_signal:
            return 128 + args.stop_signal
        if any(result[1] for result in results):
            break

    failed = [result for result in results if result[1] != 0]
    print(
        f"\n{len(results)} jobs, {len(failed)} failed, "
        f"wall {(time.monotonic() - started) / 60:.1f} min, "
        f"serial equivalent {sum(result[2] for result in results):.1f} min"
    )
    for name, _, _, _ in failed:
        print(f"  FAILED {name}: see {log_dir / (name + '.log')}")
    return 1 if failed else 0


def timeout_minutes(value: str) -> float:
    minutes = float(value)
    if not 0 <= minutes < float("inf"):
        raise argparse.ArgumentTypeError("Use a finite, nonnegative timeout.")
    return minutes


if __name__ == "__main__":
    raise SystemExit(main())
