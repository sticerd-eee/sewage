---
title: Data folder cleanup, rename, and shared sample builders - Plan
type: refactor
date: 2026-12-25
product_contract_source: grill-with-docs
execution: code
status: revised after two independent reviews, awaiting the instruction to start
---

# Data folder cleanup, rename, and shared sample builders - Plan

## Goal Capsule

- **Objective:** Reorganise the shared `data/` folder into a consistent layout with consistent names, remove stale datasets, and move the hand-written estimation-sample code of one script family onto shared builders, without changing any result except where a harmonisation is approved explicitly.
- **Means:** A branch and worktree `jo/rename-data` that holds only code, documentation, a dataset manifest, and the tooling. The shared Dropbox folder is not touched until one scripted cutover, driven by a per-file move manifest. All testing happens against local copy-on-write clones of the data.
- **Authority:** The decisions below were settled one at a time in the design interview of 25 December 2026, supported by nine read-only fact-finding and discussion agents. The plan was then reviewed independently by a Fable agent and by Astra, and revised. Technical choices govern implementation within the decisions.
- **Execution profile:** A swarm of about 55 agents in two unattended runs, with four points where everything stops for the project owner's decision. Scripts do the mechanical work and agents do the judgement. The cutover itself is attended.
- **Stop conditions:** A stop halts its own phase only, and the other phases of the same run continue. Stop a phase if building a clone reduces free disk space by more than 5 GB, if a builder cannot reproduce a table byte for byte, if the static check cannot resolve a path expression, or if any step would delete a file in a protected area. Stop the cutover on any condition listed in the cutover protocol. Do not work around a stop condition.
- **Completion and handoff:** The job is complete when the cutover has run, the five verification checks have passed, the other worktrees have been updated on the owner's word, and the README and pipeline documentation describe the new layout. Committing, pushing, opening a pull request, and merging each happen only on the owner's instruction. The merge instruction is given during the cutover sitting.

---

## The problem

`data` is a symlink to a shared Dropbox folder that every worktree, coauthor, and research assistant uses. Nothing in it is tracked by Git. A static inventory on 25 December 2026 found the following.

- **Size:** about 139 GB (decimal) in about 32,540 files and 4,215 directories, up to seven levels deep. `raw/` holds 66 GB, `processed/` 51 GB, `temp/` 14 GB, `duckdb.duckdb` 6.5 GB, and `final/` 0.6 GB. The folder is live: five files were added during the day the plan was written, and files in `processed/sas`, `cross_section`, `long_difference`, and the Nexis download folder were written between 22 and 25 December.
- **Concentration:** the structural-model and travel-time files hold 61 GB in 671 files across `raw/`, `processed/`, and all of `temp/`. LexisNexis holds 27,332 files (84% of the count) in 7.9 GB.
- **Disorder in `processed/`:** about 50 subfolders and 47 loose files at its root, with mixed conventions (`dat_panel_house`, `Matched data (with location)`, `1224_spills.RData`, `Rivers` beside `raw/rivers`, and `_old`, `_archive`, and `archive` side by side). Several datasets exist in two or three formats of different ages.
- **No path registry:** on `main`, about 257 code files make about 1,270 references to 315 distinct data paths. A lexical scan found 717 literal `here()` calls, of which 261 span several lines, 42 computed calls, 15 calls through a `root_path()` wrapper, about 156 folder-variable constructions, 17 Python literals, 28 Stata literals, and at least three places that build SQL with embedded paths. Nothing checks that a referenced input exists.
- **Weak staleness signals:** 83 items are unmentioned by code on `main`, but at least three of those are read by unmerged worktrees, and about 60 processed items have no producing script, so they could not be rebuilt.
- **Readers outside Git:** the Dropbox project folder holds code that Git does not track. `upstream_downstream/run_pipeline_sales.sh` and `run_pipeline_rentals.sh` read `unique_spill_sites.parquet`, `house_price.parquet`, and `zoopla/zoopla_rentals.parquet`. An old copy of `scripts/` also sits there, with two upstream/downstream files modified after June 2026.
- **Hand-written samples:** `spec_formulas()` shares the regression formulas, but most scripts that join the prior-exposure or study-period cross-sections to transactions write the join and the filters by hand, and those filters have drifted apart.

All counts come from static text scans and file metadata. No data file was opened and no repository script was run.

---

## Decisions

| # | Decision | Outcome |
|---|---|---|
| D1 | When files move | Nothing moves or is deleted in the shared folder until one scripted cutover, driven by a manifest. Testing uses local clones outside Dropbox. No step may duplicate data on disk for real. |
| D2 | Stale data | Deleted at cutover from a list the owner approves beforehand. There is no quarantine stage. |
| D3 | Protected areas | No deletion of any kind in `raw/`, the structural-model and travel-time files, or the LexisNexis folders. |
| D4 | Scope | `raw/` folders may be regrouped, with file names and contents untouched. The structural-model and travel-time files are excluded. LexisNexis paths are frozen. Everything else in `data/` is fully in scope. |
| D5 | Layout | `raw/`, one derived tier `processed/` organised by topic, and `scratch/`. There is no `final` tier. |
| D6 | Stage 06 outputs | Kept together under `processed/analysis_datasets/`, with a one-way rule checked by code. The one exception is listed under the layout. |
| D7 | Shared sample builders | Built in this job for the prior-exposure and study-period radius family. They first reproduce today's tables exactly. Differences between scripts are then harmonised where the owner rules that it makes sense. |
| D8 | Naming | Eight rules, listed below. `unique_spill_sites` keeps its name, `spill_site` replaces `canonical_site` in other names, columns are never renamed, and no file changes format. |
| D9 | Code update | Paths stay written in each script with `here::here`, updated from one mapping table. A static check confirms every referenced path exists. |
| D10 | Cutover timing | As soon as the branch is ready, on a day the owner chooses. Other worktrees and colleagues' copies are updated afterwards. |
| D11 | Proof | Five checks, with a targeted rerun chosen by rule. Pipeline stages 01 to 06, the book, and the report code are verified by inspection and the static check and are not rerun. |
| D12 | Swarm | About 55 agents, mostly Opus with Fable on the deletion and naming reviews, in two unattended runs with four stopping points. Effort is medium for workers and high for the builder implementers and the deletion reviewers. |

The decision to drop the `final` tier is recorded separately in [ADR 0004](../adr/0004-single-derived-data-tier.md).

**Dated report code is updated.** The executable code inside dated reports under `docs/reports/` reads renamed files, and about 49 code files are affected. The owner ruled that their paths are updated like any other script and that nothing is re-rendered. Published pages stay as they are, and a report is recomputed the next time someone renders it. The prose of past reports and the older memos are left alone.

---

## Scope

### In scope

- The rest of `processed/` after the exclusions below, `final/`, `cache/`, `duckdb.duckdb`, `duckdb_temp/`, and the loose files at the top of `data/`.
- Folder names and grouping inside `raw/`.
- Every code file, comment, and live document that names an in-scope path: `scripts/`, `book/`, `tests/`, the executable code of the reports under `docs/reports/`, `README.md`, `docs/pipeline_documentation.md`, `CONCEPTS.md`, and `scripts/config/lexis_nexis_geographic_sources.csv`, which lists raw paths.
- The two upstream/downstream pipeline shell scripts in Dropbox, for the three renamed files they read. They are edited at the cutover, on the owner's word.
- The shared sample builders for the prior-exposure and study-period radius family in `scripts/R/09_analysis/`.

### Out of scope

- **Structural-model and travel-time files.** They stay exactly where they are, including all of `data/temp/`, `processed/model_estimation`, `processed/travel times`, `processed/planar distances`, `processed/r5r`, and the model folders under `raw/`. Their owner's code uses a Windows working directory with relative paths, and it cannot be tested from this machine. The folders with spaces in their names therefore remain for now.
- **LexisNexis.** `processed/lexis_nexis/` and `raw/lexis_nexis/` keep their locations, names, and contents, including the December archive inside `processed/lexis_nexis/`. The archive verifies 16,029 files by their path relative to `data/`, run records store absolute paths, and `raw/lexis_nexis/candidate_articles` is a live download folder.
- **River-distance files** under `processed/upstream_downstream/`, which wait for the review on `jo/upstream-downstream-review`.
- **Neighbouring Dropbox folders** beside `data/` (`model`, `upstream_downstream` apart from the two shell scripts above, `_old`, `RiverNetworks`, and the old copies of `scripts/`, `book/`, and `docs/`).
- **Column names, file contents, and file formats.**
- **Dated plans, meeting notes, and the prose of past reports**, which stay as records of what was true at the time.
- **Colleagues' branches and tracking refs.**

---

## Target layout

```text
data/
  README.md                     one entry per dataset: key, producing script, role, access status
  raw/                          folders regrouped by source, file names and contents untouched
  processed/
    spills/                     combined event data, annual returns, matched events, aggregates
    sites/                      unique_spill_sites, Site Group crosswalk, characteristics
    transactions/               sales, rentals, and their long-run histories
    proximity/                  transaction-to-Site-Group pair tables, nearest-site lookups
    rainfall/
    sas/
    geography/
    analysis_datasets/          what scripts/R/06_analysis_datasets writes
      cross_section/  panels/  long_difference/  repeat_transactions/  house_site_spills/
    lexis_nexis/                frozen, including district_month.parquet
    upstream_downstream/        held out until its review finishes
    model_estimation/  travel times/  planar distances/  r5r/     excluded, unchanged
  scratch/                      duckdb.duckdb, duckdb_temp/, cache/
  temp/                         excluded, unchanged
```

The topic folders are a starting point. The naming review in phase 2b settles the final list, and the owner approves it with the mapping table.

**What goes in `analysis_datasets/`.** The rule is mechanical: a dataset goes there if a script in `scripts/R/06_analysis_datasets/` writes it. That includes the repeat-transaction mappings and the measurement layer `house_site_spills`, even though other stages read them.

**The one exception.** `build_lexis_nexis_district_month.R` is a stage 06 script that writes `processed/lexis_nexis/district_month.parquet`. That file stays where it is, because LexisNexis paths are frozen. The dataset manifest records it as a stage 06 output.

**The one-way rule.** No script in stages 01 to 05 reads a dataset that stage 06 writes, wherever it sits. The rule holds on `main` today. The static check enforces it from the producer column of the dataset manifest, not from the folder name, so the exception is covered.

**Partition folders.** Every `key=value` folder is preserved as it is, including `radius=...` and `period_type=...`, because arrow reads those names as columns.

**What replaces the `final` tier.** The dataset manifest records each dataset's role (cleaned source, lookup, or estimation input), producing script, key, and access status. A later replication package is built from that manifest, because the split a journal needs is between restricted and open data, and that split cuts across any tier boundary.

---

## Naming convention

1. Every project-made folder and file uses lowercase `snake_case` with no spaces.
2. The pattern is `<market or unit>_<content>[_<time grain>][_<variant>]`.
3. Markets are `sales` and `rentals`. The prefixes `dat_`, `house_price`, and `zoopla_` are dropped.
4. `site_group` marks data keyed by `site_id`, and `spill_site` marks data keyed by `site_id_canonical`. The word "canonical" appears in no file or folder name.
5. Time grains are written in full, such as `monthly` and `quarterly`.
6. Exposure windows use the glossary terms, such as `study_period`, `prior_to_sale`, and `long_run`.
7. Live names carry no run dates, initials, `final`, `new`, or version suffixes.
8. Hive partition folders keep their `key=value` names.

Four further rules apply.

- **Full depth.** The convention applies to every in-scope project-made file, including the most-read ones.
- **Glossary-named datasets keep their names.** `house_site_spills`, `study_period_ea`, and `unique_spill_sites` stay, because `CONCEPTS.md` or ADR 0001 names them. The glossary term "Canonical Spill Site" and the column `site_id_canonical` are unchanged.
- **The provider name leaves the rentals file names.** Restricted status is recorded per dataset in the manifest.
- **No format conversions.** A file changes name and place only. An older twin in another format goes on the stale list if nothing reads it.

| Current | Proposed |
|---|---|
| `processed/house_price.parquet` | `processed/transactions/sales.parquet` |
| `processed/zoopla/zoopla_rentals.parquet` | `processed/transactions/rentals.parquet` |
| `processed/unique_spill_sites.parquet` | `processed/sites/unique_spill_sites.parquet` |
| `processed/agg_spill_stats/agg_spill_mo.parquet` | `processed/spills/site_group_spills_monthly.parquet` |
| `processed/spill_house_lookup.parquet` | `processed/proximity/sales_site_group_pairs_within_10km.parquet` |

Three practical constraints apply to the mapping table. No rename may differ from the old name by letter case alone, because colleagues use Windows. No new path may be longer than the longest path in the folder today (198 characters). The mapping must be one-to-one: no two old paths may map to the same new path, and no new path may equal an old path that is not itself being moved.

---

## Rules for stale data

1. **Evidence standard.** An item is stale only if nothing reads it in any of these places: `main`, the five other worktrees including their uncommitted and untracked files, the remote branches, the Stata, MATLAB, and Python code, the report code under `docs/` and `book/`, the notebooks under `scripts/R/testing`, and the code that lives in Dropbox outside Git. Folder-level reads, file globbing, and paths assembled at run time count as reads.
2. **No producing script, no automatic verdict.** A dataset that no script in the repository produces is never classified automatically. It goes on a separate list for the owner's keep-or-delete ruling.
3. **Deletion without item-level approval** is limited to junk (`.DS_Store`, `.Rapp.history`, ArcGIS lock files, and empty folders that no script names) and to duplicates that are confirmed identical by checksum and that have no reader, or whose only readers are repointed to the kept copy in the same change. Spreadsheet and GeoPackage exports that look made for people to open are not treated as duplicates, and go on the owner's ruling list.
4. **Everything else** is deleted only if it is on the list the owner approved.
5. **Protected areas** are never deleted from, including junk and duplicates inside them.

Agents never open data files, so they cannot compute checksums. The orchestrator computes them with a script and gives the results to the agents.

The Dropbox recovery window is the cloud undo for a deletion, and it is not yet known whether the account keeps deleted files for 30 or 180 days. It is confirmed before the cutover. Deletions also go to the macOS Trash, which is a second, local undo until the owner empties it.

---

## Shared sample builders

**Candidate family.** Eighteen scripts read the prior-exposure or study-period cross-sections or call an existing sample builder, outside the upstream/downstream and descriptive folders. Phase 1 confirms membership by reading each one, and reports any addition or removal at checkpoint 1.

- In `02_hedonic/`: `hedonic_bins_full.R`, `hedonic_continuous_full.R`, `hedonic_continuous_prior.R`, `hedonic_continuous_prior_idw.R`, `hedonic_continuous_prior_salience.R`, `hedonic_continuous_prior_window.R`, `hedonic_radius.R`, `hedonic_spatial_fes.R`, and `hedonic_time_series.R`.
- In `05_news/`: `did_articles_prior.R`, `did_articles_windowed_prior.R`, `did_attention_prior_salience.R`, `did_trends_prior.R`, `did_articles_lagged_sales.R`, `did_trends_lagged_sales.R`, `did_sas_alerts_prior.R`, `did_sas_alerts_local_prior.R`, and `es_attention_cross_long_window.R`.
- The existing builders to extend are `build_intensive_sample()` in `05_news/sas_spec_utils.R`, and `prepare_intensive_sales_base()` and `prepare_intensive_rental_base()` in `05_news/news_lag_utils.R`.

**Families left alone.** The near-far and within-property attention scripts already use shared builders. Repeat sales and long differences are unchanged. Upstream/downstream waits for its own review.

**Builder interface.** The builder takes the market, the radius, the exposure window, the date bounds, the required columns, and one named policy each for price validity, spatial eligibility, and missing exposure. Every existing difference between scripts becomes an explicit argument value. The builder drops no row silently, and it asserts the cardinality of each join.

**Known traps to preserve exactly in step 1.** The join direction differs in `hedonic_continuous_full.R`. `news_lag_utils.R` carries duplicated price columns with `.x` and `.y` suffixes. `hedonic_bins_full.R` bins before it filters. Factor creation and level order, the trend origin, and singleton handling must all come out as they do today.

**Step 1: exact reproduction.** Before any table is compared, the rebuilt sample is compared with the old one: same rows in the same order, same column types, same factor levels, and the same attrition at each filter. Every table the family produces must then be byte-identical to the phase 0 baseline. This step is done on the current data layout, before any path is renamed, so that a difference in a table can have only one cause.

**Step 2: drift report.** For each difference between scripts, the report gives the rule in each script, the number of rows it affects, and the estimates with and without it. The known differences are the non-missing MSOA requirement (three hedonic scripts, but not the headline script they say they match), the observed-hours requirement (hedonic scripts, but not attention scripts), the positive-price filter, and the MSOA treatment in `did_trends_lagged_sales.R` against `did_articles_lagged_sales.R`.

**Step 3: harmonisation by ruling.** The owner rules on each difference. An approved harmonisation is applied in its own commit, before the path update, and the affected tables are regenerated. Nothing is harmonised without a ruling on that specific difference. Tables in shared `output/`, the deck, and the paper are not updated as part of this job without a separate instruction.

---

## Code update

- **One mapping table** of old path and new path drives both the file moves and the code edits, so the two cannot disagree.
- **Paths stay in each script**, written with `here::here`, following `AGENTS.md`. Scripts keep their `CONFIG` lists.
- **The path-updating script is written first** and is applied to this branch itself, so it is proven here before it is used on other worktrees or handed to colleagues. Agents then handle the references it cannot rewrite mechanically.
- **Editors are checked on resolved paths, not on text.** Moving a file between folders changes arguments as well as strings, because many references join a folder variable to a file name. The check for each edited file is that the set of paths it resolved to before, passed through the mapping table, equals the set it resolves to after.
- **Two records in two places.** The dataset manifest, with one row per dataset, is tracked in Git as a TSV file, since the repository ignores CSV files and the code already names these paths publicly. The per-file move manifest, with checksums and raw file names, stays in Dropbox beside `data/` and out of the public repository.
- **Comments and live documentation** are updated to the new names. Comment density in each file stays as it is.
- **One committer.** Agents edit files and never commit. The orchestrator commits, one batch at a time.
- Edits under `book/` trigger the `publish-book.yml` workflow when they reach `main`, so the book is republished at the merge.

### The static check

The check reads code and runs none of it.

- **Language-aware extraction.** R files are parsed to their syntax tree without being evaluated, so that calls split over several lines are read correctly. Python files are parsed the same way. Stata files and SQL strings are scanned with patterns written for them.
- **Resolved paths.** The check resolves `here::here(...)`, `file.path(...)`, the `root_path()` wrapper, and folder variables defined in the same file or in a sourced configuration file.
- **Computed paths.** Where a path is built from pieces at run time, a reviewer writes down the finite set of values it can take, and the check tests every one. A path expression that is neither resolved nor covered by a reviewed expansion fails the check.
- **Classification.** Each reference is an input, an output, a test fixture, or a historical mention. Only inputs must exist. Outputs must fall in a folder the mapping allows.
- **Rules enforced.** Every input exists in the tree and in the dataset manifest, no old path remains in live code, and no stage 01 to 05 script reads a stage 06 output.
- **Fallbacks.** Every `file.exists()` call on a renamed path is listed for a reviewer to read, because a script that takes another route when a file is missing would change behaviour without raising an error.
- **Path text used in logic.** Every place where the text of a path feeds something other than a file read or write is listed, because a rename would change that behaviour without a missing-file error. Those scripts join the rerun set.
- **Exemption.** `duckdb.duckdb` is absent from the sandbox and is exempt there.

**The check is itself tested before it is trusted.** It must recover every read and write row of the existing reference map for `main`. It must also fail when paths in a clone are deliberately broken.

---

## Baselines and the rerun set

- **A baseline is always a rerun in the sandbox.** It is never the files in shared `output/`, many of which predate recent changes. Differences between a baseline and shared `output/` are reported and do not stop anything.
- **Each baseline is run twice.** Outputs that differ between the two runs are non-deterministic, and are compared by content with the unstable parts removed.
- **Baseline A** is taken in phase 0, for the builder family, on the unchanged code and layout. Phase 1 is compared with it.
- **Baseline B** is taken at the start of the second run, after the approved harmonisations are committed and before any path is edited, for the rerun set, on the old layout. The rename is compared with it.

**The rerun set** is computed from the static check's output once the mapping table is approved.

1. Every script in the builder family, because its sample code changed.
2. Every script that builds a path from pieces at run time.
3. Every script that uses the text of a path for anything other than opening a file, such as a label, an output file name, or a condition.
4. One script from each job family, as a general confirmation.

The owner chose this lighter rule over one that reran a reader of every renamed dataset. Reruns exist for the rename only where the static check cannot see a mistake. Every other renamed path rests on the static check and on the per-file comparison of resolved paths. The risk accepted is a path that points at the wrong file, where that file also exists, slipping past the per-file comparison.

**What "identical" means for each kind of output.**

| Output | Test |
|---|---|
| `.tex` tables | Byte-identical. |
| CSV files | Equal within a relative tolerance of 1e-9. |
| PDF figures | Identical pixels, ignoring embedded dates. |
| `.rds` files | Equal contents, ignoring timestamps and stored paths. Three salience scripts save a creation time. |

**Job files.** The runner's four job files cover 40 scripts. They omit the 14 descriptive scripts, the four dry-spill scripts, the two data loaders, and `hedonic_radius.R`, `hedonic_spatial_fes.R`, and `hedonic_time_series.R`, which are in the builder family. Phase 0 adds job entries, with arguments and memory weights, for every script in either baseline. `lexis_nexis_article_funnel.R` needs an `--export-dir` argument. The runner's default memory budget is 50 GB and the repeat-sales job is weighted at 43 GB, so the baselines run one job family at a time, with a timeout on each job.

---

## The sandbox

- **Two clones, both copy-on-write.** The first is a clone of the current `data/` tree, made in phase 0 with `cp -c` in a folder outside Dropbox and outside the repository on the same APFS volume. It is frozen from then on. The second, with the new layout, is made in phase 4 by cloning the first and applying the move script to it. It is never made from the live folder, which changes daily.
- **A pilot comes first.** One large file is cloned and free disk space is measured before and after, before the whole tree is cloned.
- **`duckdb.duckdb` is skipped**, because it is online-only and cloning it would download 6.5 GB.
- **The sandbox path must not contain "Dropbox" or "CloudStorage"**, because the runner's `run_redirected.R` refuses such paths. That refusal is also the guard against a run writing into the shared folders.
- **In the worktree, `data` points at the sandbox and `output` at a local folder** from phase 0 onwards. `rv/library` is linked before any R process starts, because `rv/scripts/activate.R` otherwise creates an empty library.
- **The sandbox is excluded from Time Machine** and is removed after the cutover.
- **What bypasses the symlink.** `scripts/stata/00_stata_setup.do` and some archived Python files use absolute paths. None of them is in a rerun set. Live R code has no absolute Dropbox paths.

---

## Phases

### Phase 0: setup (scripts, no agents)

- Pilot the clone, then build the first sandbox and point the worktree at it.
- Link `rv/library`.
- Add the missing job entries.
- Take baseline A, twice.
- Build the evidence table with a script. For every in-scope dataset it records the readers and writers found in each place the evidence standard names, the producing script if there is one, the size and dates, any twin in another format, and a checksum for each duplicate candidate. It extends the existing reference map and opens no data file.

Editors and classifiers do not start until phase 0 has finished.

### Phase 1: shared builders (about 3 Opus implementers and 3 Opus checkers)

- Confirm the family and build the shared builders to the interface above.
- Compare samples, then tables, with baseline A.
- Write the drift report.
- **Checkpoint 1:** the owner rules on each harmonisation.

### Phase 2: classify and name (about 14 Opus workers)

- The evidence table from phase 0 settles the clear cases mechanically: a dataset with a reader is kept.
- About 10 workers take the judgement cases in batches by topic. These are the datasets with no recorded reader (about 80) and the datasets with no producing script (about 60). For the first group, the worker reads the code to confirm that no folder-level read, glob, or computed path reaches the dataset. For the second, the worker describes what the dataset appears to be and what, if anything, uses it, for the owner's ruling.
- About 4 workers propose names. Each takes one part of the tree whole (the `raw/` folder groupings, the topic folders of `processed/`, and `analysis_datasets/`), so that names are chosen with their neighbours in view.

### Phase 2b: review (about 12 Fable reviewers)

- Each "stale" verdict is attacked by a reviewer whose task is to find a reader the worker missed.
- One reviewer checks the proposed names for consistency across the whole tree and against `CONCEPTS.md`.
- Output: the deletion list, the no-producer ruling list, the mapping table, and the draft dataset manifest.
- **Checkpoint 2:** the owner approves the deletion list, rules on the no-producer datasets, and approves the mapping table.

### Phase 3: code update (about 18 Opus agents)

- Apply approved harmonisations first, each in its own commit.
- Write the static check and test it on the old layout. Its output gives the rerun set.
- Take baseline B, twice, for that rerun set.
- Write the path-updating script and apply it to this branch. Write the move script.
- About 3 implementers write the static check, the path-updating script, and the move script. About 10 editors then handle the references the script cannot rewrite, which are mainly paths built at run time and paths joined from folder variables, in batches by folder. About 5 checkers confirm each file on resolved paths.

### Phase 4: verify (about 3 reviewers, plus scripts)

- Build the second sandbox and point the worktree's `data` at it.
- Rehearse the move script forwards and in reverse on a clone, including a deliberate interruption half-way.
- Run the static check and the rerun set, and compare with baseline B.
- **Checkpoint 3:** the owner sees the results and chooses the cutover day.

### Phase 5: cutover (one reviewed script, attended)

The protocol is in the next section.

---

## Cutover protocol

**Before the day.**

- **Checkpoint 4:** the Dropbox recovery window is confirmed.
- The owner sends coauthors and research assistants a drafted note that asks them to stop writing to `data/` from a stated time, and to confirm.

**On the day, in this order.**

1. **Freeze.** The owner confirms that colleagues have acknowledged the write freeze, that no analysis or download is running on this machine, and pauses Dropbox syncing.
2. **Reconcile with the live folder.** Take a fresh inventory and compare it with the move manifest. Stop if an in-scope file exists that the mapping does not cover. Stop if a file on the deletion list has changed in size or date since the owner approved the list. A file that is to be moved and has changed since approval is moved as it is now, and is reported.
3. **Record.** Compute and store the checksum of every file to be moved.
4. **Move.** Each move is refused if its destination already exists as a file. Folders that are both an existing folder and a target, such as `processed/geography`, `processed/sas`, and `processed/rainfall`, are merged file by file. Each completed move is written to a journal on disk before the next begins.
5. **Verify the moves.** Every moved file has its recorded checksum, and the file count balances. No deletion happens before this passes.
6. **Delete.** Files on the approved list go to the macOS Trash. `duckdb.duckdb` is moved by path and is never sent to the Trash, since that would download it.
7. **Update the Dropbox-side scripts.** The two upstream/downstream pipeline shell scripts get their three paths updated, on the owner's word.
8. **Merge.** On the owner's instruction, the branch is merged.
9. **Resume syncing**, rerun the static check against the real folder, and rerun one job family.
10. **Tell colleagues** the freeze is over, and send them the path-updating script for any unpushed work.

**If the move stops part-way.** The script resumes from the journal, or reverses every journalled move, which restores the old layout exactly. Both paths are rehearsed in phase 4. Nothing has been deleted at that point, because deletion follows verification.

**The DuckDB file.** It is moved, not rebuilt. Rebuilding it would mean running `compute_spill_stats.R` and the stage 06 panel scripts against the shared folder, and those scripts rewrite shared datasets. Views stored in it with old absolute paths are recreated the next time their scripts run. `compute_spill_stats.R` reuses existing tables by default, and tables do not depend on paths.

**Afterwards.** Each of the five other worktrees is brought up to date and has the path-updating script run over its own files, only on the owner's word for that worktree. The sandboxes are removed.

---

## Verification

1. **Builders, on today's layout.** Samples match row for row, and every table in the builder family is byte-identical to baseline A.
2. **Move integrity.** Every moved file has the same checksum before and after. The file count balances exactly: files before equals files moved plus files on the approved deletion list plus files left in place. Nothing under the protected areas is deleted.
3. **Static check.** It passes on the new layout, after having passed its own two tests.
4. **Targeted rerun on the new layout.** The rerun set matches baseline B under the tests in the table above.
5. **After the cutover.** The static check passes on the real folder, and one job family reruns cleanly.

**What stays unproven.** The pipeline scripts in stages 01 to 06, the book, and the report code are checked by reading and by the static check only. A path mistake there that the check misses would surface the next time that stage is run. The views stored inside the DuckDB file are not inspected.

---

## The swarm

| Phase | Agents | Model | Effort |
|---|---|---|---|
| 1. Shared builders | about 6 | Opus | High for implementers, medium for checkers |
| 2. Classify and name | about 14 | Opus | Medium |
| 2b. Review | about 12 | Fable | High |
| 3. Code update | about 18 | Opus | High for the three tooling implementers, medium for editors and checkers |
| 4. Verify | about 3 | Fable | High |
| Total | about 55 | about 40 Opus, about 15 Fable | |

**Why the swarm is this size.** An agent's token use is dominated by what it reads, and every agent has to load the brief, the conventions, and its evidence before it starts. The first draft of this plan used about 105 agents. The reviews then moved the mechanical work into scripts (the evidence table, the path-updating script, and the static check), so agents are now assigned only where judgement is needed.

**Rough estimate.** About 14 to 16 million tokens and five to seven hours of unattended running across the two runs, scaled from about 185,000 tokens per agent in the planning session. The reruns account for most of the time and almost none of the tokens. Extra rounds on the shared builders are the main source of uncertainty.

**Standing rules in every agent brief.**

- Read and parse only. Never run or `source()` a repository script, because some have no guard and overwrite shared outputs. Reruns are launched by the orchestrator through the parallel runner.
- Never open the contents of a file in the shared data folder. Use names, sizes, and dates.
- Write only to the files assigned in the brief, and never commit.
- Read-only Git commands. No fetch with prune, and no change to any colleague's branch or tracking ref.
- Match the comment density of each file, and never describe the change in a comment.

**Run schedule.** Phases 0, 1, 2, and 2b run in one unattended block, since none of them needs an answer from the owner and none touches the shared folder. Checkpoints 1 and 2 follow. Phases 3 and 4 run as a second unattended block. The cutover is attended.

---

## Defaults adopted without a question

These were not put to the owner one by one. Any of them can be vetoed at checkpoint 2.

- The existing archive and snapshot folders inside `processed/` (`_old`, `_archive`, `archive`, and the dated baseline folders) are treated as ordinary stale candidates under the rules above.
- `final/dat_panel_house` and `codebook_sewage.xlsx` go on the owner's ruling list. A Stata script still reads the first, and nothing reads the second.
- Derived files found inside `raw/` are proposed for a move to `processed/`, never for deletion.
- Duplicate folders inside `raw/` are grouped side by side and not merged.
- The LexisNexis folders are not touched at all, including the loose files at the top of `processed/lexis_nexis/`.
- The old copies of `scripts/`, `book/`, and `docs/` in the Dropbox project folder count as readers under the evidence standard, and are not updated.

---

## Risks

| Risk | Mitigation |
|---|---|
| An agent or a run writes to the shared folder. | The worktree's `data` and `output` point at local folders from phase 0, agents never run scripts, and the runner refuses Dropbox paths. |
| A clone silently takes real disk space. | A pilot on one file, then free space measured before and after each clone, with a 5 GB stop. |
| The live folder changes between approval and cutover. | A write freeze, a fresh inventory, and a stop on unmapped files or changed deletion candidates. |
| The move fails half-way. | A journal, resume and reverse paths rehearsed in phase 4, and deletion only after the moves are verified. |
| A dataset is deleted that someone needed. | The evidence standard covers every branch, worktree, language, and the Dropbox-side code, a Fable reviewer attacks each verdict, the owner approves the list, and two undo routes exist. |
| A path is built at run time and missed. | The static check fails on any unresolved expression, and those scripts are always rerun. |
| An edited path points at the wrong file, and that file exists. | The per-file comparison of resolved paths against the mapping table. This is not backed by a rerun for most scripts. |
| A script takes a fallback route when a renamed file is missing. | Every `file.exists()` on a renamed path is listed and read. |
| The static check is wrong. | It must reproduce the existing reference map and fail on deliberately broken paths before it is used. |
| A colleague's unpushed work breaks. | Advance notice, plus the path-updating script. |
| Harmonisation moves a published number. | Each harmonisation is ruled on individually with before-and-after estimates, and committed separately. |

---

## Follow-ups outside this job

- `hedonic_continuous_prior_idw.R:110` computes `1 / (distance_m / IDW_REFERENCE_M)` with no guard, so a pair at exactly zero distance would get an infinite weight. Whether any such pair exists has not been checked.
- A later pass over the structural-model and travel-time files, with their owner present to test.
- The river-distance files, after the upstream/downstream review.
- The restricted-versus-open split for a replication package, built from the dataset manifest.
- Complete estimation files written to disk, to be reconsidered only when the specification is frozen for a replication package.
- Dead reads in book pages (`general_house_panel_qtr`, `cross_section/*/all_years`, `cross_section/*/prior_12mo`, and `repeated_*_summary.parquet`), and the old home directory hard-coded in `scripts/stata/00_stata_setup.do`.
- `did_attention_cross_long_window.R` borrows sample functions by sourcing another script.

---

## Review record

Two independent reviews were run on the first draft on 25 December 2026. The Fable reviewer judged it ready with fixes, and Astra judged it not ready for unattended execution. Neither proposed reversing a decision. The revisions they led to are the cutover protocol, the specification and self-test of the static check, the two baselines and the rerun rule, the definition of "identical" for each kind of output, the Dropbox-side code in the evidence standard, the LexisNexis exception to the stage 06 folder, the frozen builder family and interface, the tightened duplicate rule, and the decision to move the DuckDB file without rebuilding it.

## Evidence

The fact-finding notes are in `temp/rename-data/evidence/` in this worktree (not tracked): the folder inventory, the code-to-path reference map, the risk notes, the candidate layouts, the three notes from the tier discussion, and the two Opus notes from the discussion of complete estimation files.

One correction to those notes: the tier examiner wrote that the prior-exposure cross-sections hold exposure but not prices. Later reviewers found that they do hold prices (`scripts/R/utils/prior_exposure_utils.R`) and lack attributes, dates, and geography instead. The conclusion of that discussion does not depend on the detail.
