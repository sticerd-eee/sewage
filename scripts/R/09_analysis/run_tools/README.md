# Parallel runner for analysis scripts

Runs R analysis scripts side by side, each in its own R process with data.table limited to one thread, with every `here::here("output", ...)` path redirected into `temp/analysis_runs/<variant>/`. Nothing is written to the shared `output/` folder, so results can be checked before they are copied there.

    python3 scripts/R/09_analysis/run_tools/run_parallel.py <variant> scripts/R/09_analysis/run_tools/jobs_public_attention.tsv
    python3 scripts/R/09_analysis/run_tools/run_parallel.py <variant> scripts/R/09_analysis/run_tools/jobs_public_attention.tsv --only did_trends_prior,did_articles_prior

- `<variant>` names the output folder under `temp/analysis_runs/`. `SEWAGE_TIME_FE` sets the time fixed effects of the Post tables of `did_attention_repeat_trend.R`. It defaults to `calendar_quarter`. Prefix the command with `SEWAGE_TIME_FE=year_quarter` to run the year-quarter alternative. No other table or figure reads it.
- Leave `SEWAGE_RUN_HOOK` unset for regular jobs. Sample comparisons accept only the absolute path to the local `temp/rename-data/phase1/sample_trace_hook.R` in this worktree. The trace script is private and is loaded before the analysis script.
- Each jobs file lists scripts with their run mode, phase, and memory weight, and an optional sixth column with the script's command-line arguments, quoted as in a shell. The script reads them with `commandArgs(trailingOnly = TRUE)`.
- The run mode is `main` for a script that defines `main()` behind a `sys.nframe()` guard, and `toplevel` for a script that runs as it is sourced. For a guarded script with another entry point, it is the name of that function.
- The jobs files are:
  - `jobs_hedonic.tsv`: every script in `02_hedonic/`.
  - `jobs_public_attention.tsv`: every analysis script in `05_news/`.
  - `jobs_upstream_downstream.tsv`: the four scripts in `06_upstream_downstream/`.
  - `jobs_robustness.tsv`: repeat sales in `03_repeat_sales/` and the long differences in `04_long_difference/`.
  - `jobs_descriptive.tsv`: the 14 scripts in `01_descriptive/`. `sas_alert_descriptives.R` needs `sas_validation.csv`, which `clean_sas_alerts.R` writes, copied into `temp/analysis_runs/<variant>/tables/` first.
  - `jobs_dry_spills.tsv`: the four scripts in `07_dry_spills/`. Two are commented out because they would install missing packages into the project library.
  - `jobs_data_load.tsv`: `load_data_sewage.R` in `00_data_load/`. The Python loader beside it is in no jobs file, because the runner starts R scripts only.
- The memory weights in the last three files are guesses from the size of the inputs, not measurements.
- Set `SEWAGE_LEXIS_EXPORT_DIR` to the resolved location export folder containing `mention_decisions.parquet` when selecting `lexis_nexis_article_funnel`. The runner substitutes this value as a single argument.
- `--timeout-min` stops any job that runs longer than the given number of minutes.
- Jobs start while the weights of the running jobs fit `--mem-gb` (default 50 GB, sized for a 64 GB machine) and fewer than `--max-jobs` (default 10) are running.
- A script goes in a later phase when it reads a file another script writes, or writes a file another script also writes. With `--only`, a later-phase job needs the earlier outputs already in the same `<variant>` folder.
- Logs, with each job's peak memory, are in `temp/analysis_runs/<variant>/logs/`. Peak memory is measured with the macOS `/usr/bin/time -l`.
- The redirect of `here::here` is what keeps writes out of the shared folder, so a script must build its output paths with `here::here`. The traced writers in `run_redirected.R` are only a backstop.
- To add scripts from another folder, write another jobs file. Start with a generous `mem_gb` and replace it with the measured peak after the first run.
