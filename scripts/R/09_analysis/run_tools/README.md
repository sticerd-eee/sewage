# Parallel runner for analysis scripts

Runs R analysis scripts side by side, each in its own R process with data.table limited to one thread, with every `here::here("output", ...)` path redirected into `temp/analysis_runs/<variant>/`. Nothing is written to the shared `output/` folder, so results can be checked before they are copied there.

    python3 scripts/R/09_analysis/run_tools/run_parallel.py <variant> scripts/R/09_analysis/run_tools/jobs_public_attention.tsv
    python3 scripts/R/09_analysis/run_tools/run_parallel.py <variant> scripts/R/09_analysis/run_tools/jobs_public_attention.tsv --only did_trends_prior,did_articles_prior

- `<variant>` names the output folder under `temp/analysis_runs/`. `SEWAGE_TIME_FE` sets the time fixed effects of the long-run trend tables and annual event study in `did_attention_cross_long_window.R`, of the Post tables of `did_attention_repeat_trend.R`, and of the other within-property scripts except `did_attention_repeat_extensive.R`. It defaults to `calendar_quarter`. Prefix the command with `SEWAGE_TIME_FE=year_quarter` to run the year-quarter alternative. The five-column tables and the main within-property table do not read it.
- Each jobs file lists scripts with their run mode, phase, and memory weight:
  - `jobs_hedonic.tsv`: the hedonic tables in `02_hedonic/`. It leaves out `hedonic_radius.R`, `hedonic_spatial_fes.R`, and `hedonic_time_series.R`.
  - `jobs_public_attention.tsv`: every analysis script in `05_news/`.
  - `jobs_upstream_downstream.tsv`: the four scripts in `06_upstream_downstream/`.
  - `jobs_robustness.tsv`: repeat sales in `03_repeat_sales/` and the long differences in `04_long_difference/`.
- The descriptive scripts in `01_descriptive/` and the dry-spill scripts in `07_dry_spills/` are in no jobs file.
- Jobs start while the weights of the running jobs fit `--mem-gb` (default 50 GB, sized for a 64 GB machine) and fewer than `--max-jobs` (default 10) are running.
- A script goes in a later phase when it reads a file another script writes, or writes a file another script also writes. With `--only`, a later-phase job needs the earlier outputs already in the same `<variant>` folder.
- Logs, with each job's peak memory, are in `temp/analysis_runs/<variant>/logs/`. Peak memory is measured with the macOS `/usr/bin/time -l`.
- The redirect of `here::here` is what keeps writes out of the shared folder, so a script must build its output paths with `here::here`. The traced writers in `run_redirected.R` are only a backstop.
- To add scripts from another folder, write another jobs file. Start with a generous `mem_gb` and replace it with the measured peak after the first run.
