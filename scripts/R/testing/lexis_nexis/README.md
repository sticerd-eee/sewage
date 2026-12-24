# Local newspaper coverage explorations

Exploratory regressions of the near-far price gap on local newspaper coverage of sewage incidents. They are not paper results. The paper's repeat-property model is `scripts/R/09_analysis/05_news/did_attention_repeat_local_coverage.R`, described in the [pipeline guide](../../../../docs/pipeline_documentation.md#build-the-figures-district-panel-and-local-regression).

## Explorations on the district-month panel

Run from the project root with R 4.6.0 and the rv project library. The scripts need the inputs of the paper regression and the across-property transaction, nearest-overflow and annual spill data, with the May 2025 district boundaries used for the article assignments. Like the paper regression, they run only once the district-month panel is at `data/processed/lexis_nexis/district_month.parquet`. They build their samples as the maintained news scripts do and write CSVs to `temp/lexis_nexis_explorations/`.

```sh
Rscript scripts/R/testing/lexis_nexis/did_local_coverage.R
Rscript scripts/R/testing/lexis_nexis/es_local_coverage.R
```

Near properties are within 1 km of an overflow and far properties are more than 1 km and at most 2 km away. A district counts as covered from the calendar month of its first article with a qualifying incident location, so a transaction in that month can precede the article. The paper regression instead uses article stocks through the preceding quarter.

| Study | Estimate and sample |
|---|---|
| T1 | Change in the near-far price gap after first district coverage in the 2021-24 sales and 2021-23 rental cross-sections, with near-by-district and near-by-month effects. |
| T2 | The corresponding change among repeat properties, with property, MSOA-by-year and near-by-month effects. |
| T3 | The staggered event study in repeat sales from 2009 and repeat rentals from 2014, by cohort of first coverage, with each cohort and event-year cell weighted by its near transactions. Read the pooled estimate alongside the joint pre-trend test, the cohort support and the leave-one-cohort-out estimates in `es_local_coverage_loco.csv`. On the selected panel the pooled estimates are not robust to leaving out one cohort. Rentals depend on the three-district 2019 cohort and sales on the seven-district 2014 cohort, so treat T3 as inconclusive. These T3 findings come from runs with a 500 m near band and have not been rerun at 1 km. |
| T4 | Difference in the near-far response to the August 2022 shock across districts covered by July 2022, districts first covered through December 2024, and districts still uncovered at that date. The post period starts in August 2022. The cut-off dates are the same for both markets, so for rentals, which end in 2023, the middle group includes the districts first covered in 2024 (sixteen on the selected panel). |
| T7 | Sensitivity of the T1 interaction to annual spill hours in the district and at the nearest overflow. Annual hours can include spills after the transaction. |

`did_local_coverage.R` covers T1, T2, T4 and T7 and reports district-clustered and 1 km Conley inference. `es_local_coverage.R` covers T3 and reports district-clustered inference.
