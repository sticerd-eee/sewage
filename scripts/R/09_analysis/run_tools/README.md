# Parallel runner for analysis scripts

Runs R analysis scripts side by side, each in its own R process with data.table limited to one thread, with every `here::here("output", ...)` path redirected into `temp/analysis_runs/<variant>/`. Nothing is written to the shared `output/` folder, so results can be checked before they are copied there.

    python3 scripts/R/09_analysis/run_tools/run_parallel.py <variant> scripts/R/09_analysis/run_tools/jobs_public_attention.tsv
    python3 scripts/R/09_analysis/run_tools/run_parallel.py <variant> scripts/R/09_analysis/run_tools/jobs_public_attention.tsv --only did_trends_prior,did_articles_prior

- `<variant>` names the output folder under `temp/analysis_runs/`. The public-attention scripts read their time fixed effects from `SEWAGE_TIME_FE`, which defaults to `calendar_quarter`. Prefix the command with `SEWAGE_TIME_FE=year_quarter` to run the year-quarter alternative.
- `jobs_public_attention.tsv` lists the analysis scripts in `scripts/R/09_analysis/05_news/` with their run mode, phase and memory weight. It leaves out `es_trends_prior.R` and `es_trends_prior_extensive.R`.
- Jobs start while the weights of the running jobs fit `--mem-gb` (default 50 GB, sized for a 64 GB machine) and fewer than `--max-jobs` (default 10) are running.
- A script goes in a later phase when it reads a file another script writes, or writes a file another script also writes. With `--only`, a later-phase job needs the earlier outputs already in the same `<variant>` folder.
- Logs, with each job's peak memory, are in `temp/analysis_runs/<variant>/logs/`. Peak memory is measured with the macOS `/usr/bin/time -l`.
- The redirect of `here::here` is what keeps writes out of the shared folder, so a script must build its output paths with `here::here`. The traced writers in `run_redirected.R` are only a backstop.
- A full run of the 29 public-attention scripts on 2026-12-02 took 25 minutes against 91 minutes in sequence.
- To add scripts from another folder, write a second jobs file. Start with a generous `mem_gb` and replace it with the measured peak after the first run.
