# ==============================================================================
# Repeat-Property Attention Samples
# ==============================================================================
#
# Purpose: Build the three pruned repeat-property samples used by the annual
#          near-far event studies, the placebo-date tests and the
#          repeat-property linear-trend tables. Each starts from the long-run
#          repeat panel of did_attention_repeat_extensive.R: properties in the
#          0-500m or 1000-2000m band observed on two or more distinct dates,
#          without observed characteristic changes.
#            - sales_full: sales 1995-2024, types D/F/S/T.
#            - sales_recent: the 2014-2024 sales of a common property set.
#              Each property is a repeat within 2014-2024 and survives
#              pruning both on its 2014-2024 rows and on its full history, so
#              the property set does not depend on whether pre-2014
#              transactions enter the fit.
#            - rentals: rentals 2014-2023, with one property type per
#              property and "Unknown" where no type is observed.
#          Each sample is pruned to the rows kept by a fit with property,
#          year-month, MSOA x year and type x year-month fixed effects, so
#          the baseline and type x year specifications use the same rows.
#
# Author: Jacopo Olivieri
# Date: 2026-12-01
#
# Interface (source this file, then call):
#   - build_attention_repeat_samples(samples = names(ATTENTION_REPEAT_SAMPLES))
#       Returns a named list of data.tables, one per requested sample, each
#       checked against the expected row and property counts. Columns:
#       repeat_id, date, year, month_index, log_price, near_bin, min_distance,
#       latitude, longitude, lsoa, msoa, property_type, type_fixed, the
#       attention measures (log_cumulative_articles, post_march_2021,
#       post_august_2022) and, for rentals, bedrooms and bathrooms.
#       latitude and longitude are kept for the Conley standard errors of
#       spatial_vcov().
#   - prune_attention_repeat_sample(data)
#       Rows of `data` kept by the pruning fit described above.
#   - ATTENTION_REPEAT_SAMPLES
#       Expected rows and properties for each sample.
#   - ATTENTION_REPEAT_FIXED_EFFECTS
#       Fixed-effect strings for the baseline and type x year specifications.
#   Peak memory is about 15 GB when both sales samples are built.
#
# Inputs:
#   - scripts/R/09_analysis/05_news/did_attention_repeat_extensive.R
#     (and the data/processed inputs listed in its header)
#
# ==============================================================================

# Expected sample sizes. A mismatch stops the build, so an upstream change
# cannot pass unnoticed.
ATTENTION_REPEAT_SAMPLES <- list(
  sales_full = list(market = "sales", rows = 9656409L, properties = 3592578L),
  sales_recent = list(market = "sales", rows = 1711023L, properties = 795346L),
  rentals = list(market = "rentals", rows = 1597619L, properties = 557198L)
)

# The pruning set nests the baseline and type_year sets and is used only to
# fix each sample's rows.
ATTENTION_REPEAT_FIXED_EFFECTS <- list(
  baseline = "repeat_id + month_index + msoa^year",
  type_year = "repeat_id + month_index + msoa^year + type_fixed^year",
  pruning = "repeat_id + month_index + msoa^year + type_fixed^month_index"
)

# Sales property type O is dropped because it is a very small share of
# transactions and it is unclear what the category represents.
ATTENTION_REPEAT_SALES_TYPES <- c("D", "F", "S", "T")
ATTENTION_REPEAT_RECENT_START <- 2014L
ATTENTION_REPEAT_MAX_ITERATIONS <- 10L

# Panel builders from the long-run attention regression, kept in their own
# environment so its CONFIG does not mask the caller's.
attention_repeat_panel_env <- local({
  env <- new.env(parent = globalenv())
  sys.source(
    here::here("scripts", "R", "09_analysis", "05_news", "did_attention_repeat_extensive.R"),
    envir = env, keep.source = FALSE
  )
  env
})


# ==============================================================================
# 1. Long-Run Repeat Panels
# ==============================================================================

# Long-run repeat panel for one market with type_fixed, the property type used
# by the type controls. A rental property takes its one observed type on all
# its rows, or "Unknown" when none is observed.
load_attention_repeat_panel <- function(market) {
  env <- attention_repeat_panel_env
  comparison <- env$validate_comparison_config(env$CONFIG$comparison)
  panel <- env$prepare_analysis_data(
    market, env$load_attention(), env$load_long_run_lookup(env$CONFIG$lookup), comparison
  )
  panel[, c("easting", "northing") := NULL]
  panel[, type_fixed := as.character(property_type)]
  if (market == "sales") {
    return(panel[data.table::`%chin%`(type_fixed, ATTENTION_REPEAT_SALES_TYPES)])
  }
  types <- unique(panel[!is.na(type_fixed) & type_fixed != "", .(repeat_id, type_fixed)])
  if (anyDuplicated(types$repeat_id) > 0L) {
    stop("Rental properties with more than one observed type.", call. = FALSE)
  }
  panel[, type_fixed := types$type_fixed[data.table::chmatch(repeat_id, types$repeat_id)]]
  panel[is.na(type_fixed), type_fixed := "Unknown"]
  panel
}


# ==============================================================================
# 2. Fixed-Effect Pruning
# ==============================================================================

# Rows kept by the fit with the pruning fixed effects. A fit whose fixed
# effects are nested in that set keeps all of them.
prune_attention_repeat_sample <- function(data) {
  model <- fixest::feols(
    stats::as.formula(paste("log_price ~ 1 |", ATTENTION_REPEAT_FIXED_EFFECTS$pruning)),
    data = data, vcov = "iid", mem.clean = TRUE
  )
  data[fixest::obs(model)]
}

# Common-property recent sample: properties that are repeats within the recent
# window, pruned on the full history and on the recent window alternately
# until both prunings keep the same properties and recent rows.
build_recent_sales_sample <- function(panel) {
  panel[, row_id := .I]
  recent_ids <- unique(panel[year >= ATTENTION_REPEAT_RECENT_START, .(repeat_id, date)])[
    , .N, by = repeat_id][N >= 2L, repeat_id]
  history <- prune_attention_repeat_sample(panel[data.table::`%chin%`(repeat_id, recent_ids)])
  recent <- prune_attention_repeat_sample(history[year >= ATTENTION_REPEAT_RECENT_START])
  for (iteration in seq_len(ATTENTION_REPEAT_MAX_ITERATIONS)) {
    history_next <- prune_attention_repeat_sample(history[
      data.table::`%chin%`(repeat_id, unique(recent$repeat_id)) &
        (year < ATTENTION_REPEAT_RECENT_START | row_id %in% recent$row_id)
    ])
    recent_next <- prune_attention_repeat_sample(
      history_next[year >= ATTENTION_REPEAT_RECENT_START]
    )
    converged <- identical(sort(recent_next$row_id), sort(recent$row_id)) &&
      setequal(history_next$repeat_id, recent_next$repeat_id)
    history <- history_next
    recent <- recent_next
    if (converged) break
    if (iteration == ATTENTION_REPEAT_MAX_ITERATIONS) {
      stop("Common-property recent sales sample did not converge.", call. = FALSE)
    }
  }
  panel[, row_id := NULL]
  recent[, row_id := NULL]
  recent
}


# ==============================================================================
# 3. Sample Assembly
# ==============================================================================

check_attention_repeat_sample <- function(data, sample) {
  expected <- ATTENTION_REPEAT_SAMPLES[[sample]]
  properties <- data.table::uniqueN(data$repeat_id)
  cat(sprintf("  %s: %s rows, %s properties\n", sample,
              format(nrow(data), big.mark = ","), format(properties, big.mark = ",")))
  stopifnot(nrow(data) == expected$rows, properties == expected$properties)
  data
}

build_attention_repeat_samples <- function(samples = names(ATTENTION_REPEAT_SAMPLES)) {
  stopifnot(all(samples %in% names(ATTENTION_REPEAT_SAMPLES)))
  out <- list()
  sales_samples <- intersect(samples, c("sales_full", "sales_recent"))
  if (length(sales_samples) > 0L) {
    panel <- load_attention_repeat_panel("sales")
    if ("sales_full" %in% sales_samples) {
      out$sales_full <- check_attention_repeat_sample(
        prune_attention_repeat_sample(panel), "sales_full"
      )
    }
    if ("sales_recent" %in% sales_samples) {
      out$sales_recent <- check_attention_repeat_sample(
        build_recent_sales_sample(panel), "sales_recent"
      )
    }
    rm(panel)
    gc()
  }
  if ("rentals" %in% samples) {
    out$rentals <- check_attention_repeat_sample(
      prune_attention_repeat_sample(load_attention_repeat_panel("rentals")), "rentals"
    )
  }
  out[samples]
}
