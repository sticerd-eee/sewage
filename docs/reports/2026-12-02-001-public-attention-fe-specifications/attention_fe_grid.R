# ==============================================================================
# Public Attention (Extensive Margin) Fixed-Effects Specification Grid
# ==============================================================================
#
# Purpose: Estimate Near x log(Articles) across location FE x time controls
#          x Near radius, with and without the Near linear trend, for the
#          across- and within-property attention designs.
#
# Author: Jacopo Olivieri
# Date: 2026-12-02
#
# Inputs:
#   - scripts/R/09_analysis/05_news/did_attention_cross_long_window.R
#   - scripts/R/09_analysis/05_news/did_attention_repeat_trend.R
#   - data/processed/analysis_datasets/repeat_transactions/{sales,rentals}_repeat_mapping.parquet
#
# Outputs:
#   - docs/reports/2026-12-02-001-public-attention-fe-specifications/results/
#     {cross,repeat}_{sales,rentals}{,_250m,_1000m}.json
#
# Usage: Rscript docs/reports/2026-12-02-001-public-attention-fe-specifications/attention_fe_grid.R <cross|repeat> <sales|rentals> <250|500|1000>
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop("Package `here` is required. Run `rv sync` first.", call. = FALSE)
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "data.table",
  "dplyr",
  "fixest",
  "here",
  "jsonlite"
)
check_required_packages(REQUIRED_PACKAGES)

suppressPackageStartupMessages({
  library(data.table)
  library(fixest)
  library(here)
})

source(here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(here("docs", "reports", "_fe_grid_utils.R"), local = TRUE)
setDTthreads(1)


# ==============================================================================
# 1. Configuration
# ==============================================================================

NEWS <- here("scripts", "R", "09_analysis", "05_news")
REPORT <- here("docs", "reports", "2026-12-02-001-public-attention-fe-specifications")


# ==============================================================================
# 2. Sample Loading
# ==============================================================================

load_cross <- function(market, radius, env) {
  sys.source(file.path(NEWS, "did_attention_cross_long_window.R"), envir = env, keep.source = FALSE)
  env$initialise_environment()
  w <- env$CONFIG$windows
  sel <- w$market == market & w$start_year == 2014L
  d <- env$build_window_sample(w[sel], env$load_sample_builder(), env$build_article_measures())
  d <- env$radius_sample(d, radius)
  d[, `:=`(
    cq = (qtr_id - 1L) %% 4L + 1L,
    trend = (qtr_id - env$CONFIG$peak_qtr_id) / 4,
    cm = (month_id - 1L) %% 12L + 1L,
    ym = month_id,
    yq = qtr_id
  )]
  id_col <- if (market == "sales") "house_id" else "rental_id"
  d[, property := fe_grid_property_ids(d[[id_col]], id_col, market)]
  d[, (id_col) := NULL]
  cat(sprintf("%s: %s rows, %s properties\n",
              market, format(nrow(d), big.mark = ","), format(max(d$property), big.mark = ",")))
  gc()
  d
}

load_repeat <- function(market, radius, env) {
  sys.source(file.path(NEWS, "did_attention_repeat_trend.R"), envir = env, keep.source = FALSE)
  panel <- env$attention_repeat_panel_env
  comparison <- list(near_min = 0L, near_max = radius, far_min = 1000L, far_max = 2000L)
  # Prune after selecting bands; allow_adjacent permits the zero-donut 0-1,000 m vs. 1,000-2,000 m
  # comparison alongside 250 m and 500 m. Published sample counts apply only at 1,000 m.
  d <- env$load_attention_repeat_panel(market, comparison, allow_adjacent = TRUE)
  d <- if (market == "sales") env$build_recent_sales_sample(d) else env$prune_attention_repeat_sample(d)
  if (radius == 1000L) {
    env$check_attention_repeat_sample(d, if (market == "sales") "sales_recent" else "rentals")
  }
  peak <- panel$date_year_quarter(env$CONFIG$peak_month)
  d[, `:=`(
    lad = extract_district(lsoa),
    cq = quarter(date),
    cm = month(date),
    ym = year * 12L + month(date),
    yq = year_quarter,
    trend = (year_quarter - peak) / 4,
    log_articles = log_cumulative_articles,
    property = match(repeat_id, unique(repeat_id))
  )]
  d[, near_trend := near_bin * trend]
  d
}


# ==============================================================================
# 3. Estimation
# ==============================================================================

estimate_spec <- function(d, s, design, market, radius, loc_terms, controls_rhs) {
  cross <- design == "cross"
  fs <- fe_grid_fe_str(s$location, s$time, loc_terms, FE_GRID_TIME_TERMS_ATTENTION,
                       strip_redundant_loc = cross)
  # A complete set of dated quarter or month effects already spans the national
  # article series. Year effects alone do not span a trend that moves by
  # quarter, so the Near trend brings the common trend with it there.
  rhs <- c(
    if (cross) "near_bin",
    if (!grepl("yq|ym", fs)) "log_articles",
    "x",
    if (s$controls) controls_rhs,
    if (startsWith(s$time, "Linear trend") || (s$trend && s$time %in% YEAR_ONLY_TIME)) "trend",
    if (s$trend) "near_trend"
  )
  fml <- as.formula(paste(
    "log_price ~", paste(rhs, collapse = " + "),
    if (nzchar(fs)) paste("|", fs)
  ))
  m <- feols(fml, d, vcov = spatial_vcov(), demeaned = TRUE, mem.clean = TRUE, notes = FALSE)
  fe_grid_check_converged(m)
  stopifnot("x" %in% names(coef(m)), is.null(m$collin.var))
  coef_val <- unname(coef(m)["x"])
  cbind(
    data.frame(
      panel = if (market == "sales") "Sales" else "Rentals",
      radius = radius,
      s,
      fe = fs,
      n = nobs(m),
      coef = coef_val
    ),
    fe_grid_variation(m, d, "x", d$near_bin == 1L),
    fe_grid_ses(m, "x", coef_val)
  )
}


# ==============================================================================
# 4. Execution
# ==============================================================================

main <- function() {
  args <- commandArgs(trailingOnly = TRUE)
  design <- match.arg(args[1], c("cross", "repeat"))
  market <- match.arg(args[2], c("sales", "rentals"))
  radius <- as.integer(match.arg(args[3], c("250", "500", "1000")))
  cross <- design == "cross"

  # The 500 m files carry no _<radius>m suffix.
  out_path <- file.path(
    REPORT, "results",
    paste0(design, "_", market, if (radius != 500L) paste0("_", radius, "m"), ".json")
  )
  # Source upstream pipeline scripts into an isolated env so their CONFIG/helpers do not leak.
  env <- new.env(parent = globalenv())
  d <- if (cross) load_cross(market, radius, env) else load_repeat(market, radius, env)
  d[, x := near_bin * log_articles]
  stopifnot(
    !anyNA(d$property), !anyNA(d$near_bin), !anyNA(d$x),
    !anyNA(d$ym), !anyNA(d$msoa), !anyNA(d$lsoa), !anyNA(d$lad)
  )

  # Property effects absorb every location effect in the repeat panel.
  loc_terms <- if (cross) FE_GRID_LOC_TERMS else c("Property" = "property")
  specs <- fe_grid_specs(
    loc_terms, FE_GRID_TIME_TERMS_ATTENTION,
    controls = if (cross) c(TRUE, FALSE) else FALSE,
    trend = c(TRUE, FALSE),
    filter_area_cols = cross
  )
  controls_rhs <- if (cross) env$CONFIG$controls[[market]] else NULL

  rows <- vector("list", nrow(specs))
  for (i in seq_len(nrow(specs))) {
    s <- specs[i]
    rows[[i]] <- estimate_spec(d, s, design, market, radius, loc_terms, controls_rhs)
    cat(sprintf(
      "[%d/%d] %s %s %dm | Near trend %s controls %s | %s | %s: %.5f (%.5f) N=%d\n",
      i, nrow(specs), design, market, radius, s$trend, s$controls,
      s$location, s$time, rows[[i]]$coef, rows[[i]]$se_conley, rows[[i]]$n
    ))
  }
  jsonlite::write_json(rbindlist(rows), out_path, digits = NA, na = "null")
  message("Wrote ", out_path)
}

if (sys.nframe() == 0L) main()
