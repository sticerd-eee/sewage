# ==============================================================================
# Event Study of the Near-Far Price Gap around First Local Newspaper Coverage
# ==============================================================================
#
# Purpose: Explore how the near-far price gap of repeat-observed properties
#          (0-1000m vs 1000-2000m) evolves in the years around a district's
#          first local newspaper article on a sewage incident.
#
# Author: Jacopo Olivieri
# Date: 2026-12-08
#
# Inputs:
#   - data/processed/lexis_nexis/district_month.parquet
#   - scripts/R/testing/lexis_nexis/local_coverage_utils.R
#
# Outputs:
#   - temp/lexis_nexis_explorations/es_local_coverage_sample.csv
#   - temp/lexis_nexis_explorations/es_local_coverage_cells.csv
#   - temp/lexis_nexis_explorations/es_local_coverage_es.csv
#   - temp/lexis_nexis_explorations/es_local_coverage_pooled.csv
#   - temp/lexis_nexis_explorations/es_local_coverage_loco.csv
#   - temp/lexis_nexis_explorations/es_local_coverage_wald.csv
#
# ==============================================================================

source(here::here("scripts", "R", "testing", "lexis_nexis", "local_coverage_utils.R"))


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  # Sample years, and the first cohort year with enough earlier years to treat.
  windows = list(
    sales = list(first_year = 2009L, last_year = 2024L, first_cohort = 2014L),
    rentals = list(first_year = 2014L, last_year = 2023L, first_cohort = 2015L)
  ),
  # The 2022 cohort is split at the month of the Google Trends peak.
  cohort_split = as.Date("2022-08-01"),
  min_cohort_districts = 3L,
  reference_event_year = -1L,
  max_event_year = 5L,
  output_dir = LOCAL_COVERAGE_OUTPUT_DIR
)


# ==============================================================================
# 2. Data Preparation
# ==============================================================================

# Event year 0 is the twelve months from the month of the district's first
# article. Treated districts are first covered in a cohort year of the window,
# controls never or after it. Far transactions in treated districts stay in the
# comparison group. cohort_id is the first-article year times ten, plus one from
# the cohort split.
prepare_event_sample <- function(market, districts, first_months) {
  window <- CONFIG$windows[[market]]
  rows <- load_repeat_sample(market)[
    year >= window$first_year & year <= window$last_year,
    .(repeat_id, log_price, near = near_bin, year, month_index, lsoa, msoa)
  ]
  rows <- rows[, transactions := .N, by = repeat_id][transactions >= 2L]
  rows <- attach_district(rows, districts)

  rows[, first_month := first_months$first_month[match(LAD25CD, first_months$LAD25CD)]]
  rows[, first_year := data.table::year(first_month)]
  rows[, first_index := (first_year - 1989L) * 12L + data.table::month(first_month)]
  rows[, event_year := (month_index - first_index) %/% 12L]
  rows[, cohort_id := first_year * 10L + as.integer(first_month >= CONFIG$cohort_split)]
  rows[, group := data.table::fcase(
    is.na(first_year) | first_year > window$last_year, "control",
    first_year < window$first_cohort, "early",
    default = "treated"
  )]

  has_reference <- rows[
    group == "treated" & near == 1L & event_year == CONFIG$reference_event_year,
    unique(LAD25CD)
  ]
  rows[group == "treated" & !LAD25CD %in% has_reference, group := "no_reference"]
  cohorts <- rows[group == "treated", .(districts = data.table::uniqueN(LAD25CD)),
                  by = cohort_id]
  thin <- cohorts[districts < CONFIG$min_cohort_districts, cohort_id]
  rows[group == "treated" & cohort_id %in% thin, group := "thin_cohort"]

  dropped <- c("no_reference", "thin_cohort")
  sample <- rows[, .(
    districts = data.table::uniqueN(LAD25CD),
    properties = data.table::uniqueN(repeat_id),
    transactions = .N,
    district_codes = if (group %in% dropped) paste(sort(unique(LAD25CD)), collapse = " ") else ""
  ), keyby = .(group, cohort_id = data.table::fifelse(group %in% dropped, cohort_id, NA_integer_))]

  list(rows = rows[group %in% c("treated", "control")], sample = sample)
}


# ==============================================================================
# 3. Estimation
# ==============================================================================

# One coefficient per cohort and event year of near transactions in treated
# districts, relative to the reference event year. Event years are binned at
# the ends, and n_obs counts the near transactions in each cell.
estimate_cells <- function(rows) {
  rows[, event_bin := data.table::fifelse(
    group == "treated" & near == 1L,
    pmin(pmax(event_year, -CONFIG$max_event_year), CONFIG$max_event_year),
    NA_integer_
  )]
  cells <- rows[
    !is.na(event_bin) & event_bin != CONFIG$reference_event_year,
    .(n_obs = .N, districts = data.table::uniqueN(LAD25CD)),
    keyby = .(event_bin, cohort_id)
  ]
  cells[, cell := .I]
  rows[, cell := 0L]
  rows[cells, on = .(cohort_id, event_bin), cell := i.cell]

  model <- fixest::feols(
    log_price ~ i(cell, ref = 0) | repeat_id + month_index + msoa^year + near^year,
    data = rows, cluster = ~LAD25CD, fixef.rm = "none", mem.clean = TRUE
  )
  stopifnot(
    stats::nobs(model) == nrow(rows),
    length(stats::coef(model)) == nrow(cells)
  )

  terms <- paste0("cell::", cells$cell)
  cells[, `:=`(estimate = stats::coef(model)[terms], std_error = fixest::se(model)[terms])]
  list(
    cells = cells,
    covariance = stats::vcov(model)[terms, terms],
    clusters = data.table::uniqueN(rows$LAD25CD)
  )
}

# Aggregates weight each cell by its near transactions. P-values use a t
# distribution with clusters minus one degrees of freedom.
summarise_cells <- function(fit) {
  cells <- fit$cells
  weighted <- function(weights) {
    w <- weights / sum(weights)
    estimate <- sum(w * cells$estimate)
    std_error <- sqrt(drop(crossprod(w, fit$covariance %*% w)))
    data.table::data.table(
      estimate = estimate,
      std_error = std_error,
      p_value = 2 * stats::pt(-abs(estimate / std_error), fit$clusters - 1L),
      effect_pct = 100 * expm1(estimate)
    )
  }
  from_split <- cells$cohort_id %% 10L == 1L
  cohorts <- list(all = rep(TRUE, nrow(cells)), pre_aug22 = !from_split, post_aug22 = from_split)
  windows <- list(
    post_all = cells$event_bin >= 0L,
    post_k0_2 = cells$event_bin >= 0L & cells$event_bin <= 2L,
    post_excl_k0 = cells$event_bin >= 1L
  )
  by_cohorts <- function(fun) {
    data.table::rbindlist(lapply(cohorts, fun), idcol = "cohorts")
  }

  es <- by_cohorts(function(keep) {
    data.table::rbindlist(lapply(sort(unique(cells$event_bin[keep])), function(k) {
      cell <- keep & cells$event_bin == k
      cbind(
        data.table::data.table(event_year = k, districts = sum(cells$districts[cell]),
                               n_obs = sum(cells$n_obs[cell])),
        weighted(cells$n_obs * cell)
      )
    }))
  })
  pooled <- by_cohorts(function(keep) {
    data.table::rbindlist(lapply(windows, function(window) {
      weights <- cells$n_obs * (keep & window)
      if (sum(weights) > 0) weighted(weights)
    }), idcol = "window")
  })
  loco <- by_cohorts(function(keep) {
    data.table::rbindlist(lapply(unique(cells$cohort_id[keep]), function(cohort) {
      weights <- cells$n_obs * (keep & windows$post_all & cells$cohort_id != cohort)
      if (sum(weights) > 0) cbind(data.table::data.table(left_out = cohort), weighted(weights))
    }))
  })
  # Joint test that the event-year averages before the reference year are zero.
  wald <- by_cohorts(function(keep) {
    pre <- sort(unique(cells$event_bin[keep & cells$event_bin < CONFIG$reference_event_year]))
    if (length(pre) == 0L) return(NULL)
    w <- sapply(pre, function(k) {
      weights <- cells$n_obs * (keep & cells$event_bin == k)
      weights / sum(weights)
    })
    average <- drop(crossprod(w, cells$estimate))
    statistic <- drop(average %*% solve(crossprod(w, fit$covariance %*% w), average))
    data.table::data.table(
      df = length(pre), wald = statistic,
      p_value = stats::pchisq(statistic, length(pre), lower.tail = FALSE)
    )
  })

  list(cells = cells, es = es, pooled = pooled, loco = loco, wald = wald)
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function() {
  districts <- local_coverage_env$lsoa_districts()
  first_months <- unique(load_district_coverage()[, .(LAD25CD, first_month)])

  results <- lapply(names(CONFIG$windows), function(market) {
    cat(sprintf("\nBuilding %s event-study sample...\n", market))
    prepared <- prepare_event_sample(market, districts, first_months)
    cat(sprintf("Estimating %s event study on %s rows...\n",
                market, format(nrow(prepared$rows), big.mark = ",")))
    c(list(sample = prepared$sample), summarise_cells(estimate_cells(prepared$rows)))
  })
  names(results) <- names(CONFIG$windows)

  dir.create(CONFIG$output_dir, recursive = TRUE, showWarnings = FALSE)
  for (part in names(results[[1L]])) {
    data.table::fwrite(
      data.table::rbindlist(lapply(results, `[[`, part), idcol = "market"),
      file.path(CONFIG$output_dir, sprintf("es_local_coverage_%s.csv", part))
    )
  }
  print(data.table::rbindlist(lapply(results, `[[`, "pooled"), idcol = "market")[cohorts == "all"])
  cat(sprintf("\nResults written to: %s\n", CONFIG$output_dir))

  invisible(results)
}

if (sys.nframe() == 0) {
  main()
}
