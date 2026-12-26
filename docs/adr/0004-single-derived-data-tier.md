# ADR 0004: One derived data tier, with no separate `final` tier

- **Status:** Accepted
- **Date:** 2026-12-25

The data folder has `raw/` and a single derived tier, `processed/`, organised by topic. The datasets written by `scripts/R/06_analysis_datasets/` are kept together under `processed/analysis_datasets/`, and no script in stages 01 to 05 may read a dataset that stage 06 writes. There is no separate tier for analysis-ready data, because the analysis scripts do not read from one side of such a boundary: of 59 runnable scripts in `scripts/R/09_analysis/` that use derived data, only 3 could run from the stage 06 outputs alone, and the rest also read the cleaned transaction tables, lookups, and crosswalks. A top-level folder named `final` or `analysis` would therefore promise a set of files that is neither complete nor all analysis-ready.

A dataset manifest records what the tier would have signalled: each dataset's role, producing script, key, and access status.

The evidence for this choice leaned moderately, not overwhelmingly. A top-level tier defined as "what stage 06 writes" would also have worked, and differs from the chosen layout by one level of nesting and by what its name implies.

## Considered Options

- **A separate `final/` or `analysis/` tier defined as "what stage 06 writes".** This boundary is clean on the writing side and holds today. It was rejected mainly because a top-level tier name suggests the folder is sufficient to run the estimation. The project used a `final/` folder before and it went stale, holding one panel from June 2025.
- **A tier defined by what the estimation reads.** This would take in the cleaned base tables and lookups, and its membership would change whenever a script changed.
- **A tier defined by what a replication package ships.** The [dataset manifest](../dataset_manifest.tsv) lists 18 restricted outputs among the 36 produced by stage 06. These include 16 rental outputs, the combined intensity cutoffs, and the district news panel. A replication package must separate open and restricted data across tiers.

This is a deliberate departure from two published conventions. The TIER Protocol requires separate folders for intermediate and analysis data when intermediate files exist, and Gentzkow and Shapiro recommend separate build and analysis directories, both on the premise that the analysis needs only the build output. That premise does not hold for this code. Cookiecutter Data Science says the number and names of folders matter less than the flow of data between them, and the `targets` package uses a single store.

## Consequences

- Three stage 06 outputs sit outside `processed/analysis_datasets/`: `processed/lexis_nexis/district_month.parquet`, because LexisNexis paths are frozen, and `processed/model_estimation/msoa_spill_exposure.csv` and `msoa_characteristics.csv`, which sit with the structural-model files they are joined to. The one-way rule is therefore enforced from the manifest's producer column, not from the folder name.
- The replication file list is built from the dataset manifest, not by copying a folder.
- The decision should be reopened if stage 06 is rewritten to produce complete estimation files, with outcomes, property attributes, fixed-effect variables, and sample flags, that analysis scripts read alone.
