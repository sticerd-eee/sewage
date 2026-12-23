# ==============================================================================
# Repeat-Property Attention Samples
# ==============================================================================
#
# Purpose: Build the pruned repeat-property samples (default 0-1000m vs
#          1000-2000m; load_attention_repeat_panel() also accepts custom
#          distance bands) for the annual event studies, placebo-date
#          tests and repeat-property trend tables, from the long-run repeat
#          panel of did_attention_repeat_extensive.R.
#            - sales_full: sales 1995-2024.
#            - sales_recent: 2014-2024 sales of a common property set that
#              does not depend on whether pre-2014 sales enter the fit.
#            - rentals: rentals 2014-2023.
#          Each sample keeps the rows of a fit with property, year-quarter,
#          MSOA x year and type x year-quarter fixed effects, so the baseline
#          and type x year fits use the same rows. Building both sales
#          samples peaks at about 15 GB of memory.
#
# Author: Jacopo Olivieri
# Date: 2026-12-01
#
# Inputs:
#   - scripts/R/09_analysis/05_news/did_attention_repeat_extensive.R
#
# ==============================================================================

# Expected sizes. A mismatch stops the build.
ATTENTION_REPEAT_SAMPLES <- list(
  sales_full = list(market = "sales", rows = 15055309L, properties = 5604586L),
  sales_recent = list(market = "sales", rows = 2675965L, properties = 1243039L),
  rentals = list(market = "rentals", rows = 2460169L, properties = 858610L)
)

# Type O is dropped. It is a tiny share of sales and its meaning is unclear.
ATTENTION_REPEAT_SALES_TYPES <- c("D", "F", "S", "T")
ATTENTION_REPEAT_RECENT_START <- 2014L
ATTENTION_REPEAT_MAX_ITERATIONS <- 10L

# Sourced into its own environment so its CONFIG does not mask the caller's.
attention_repeat_panel_env <- local({
  env <- new.env(parent = globalenv())
  sys.source(
    here::here("scripts", "R", "09_analysis", "05_news", "did_attention_repeat_extensive.R"),
    envir = env, keep.source = FALSE
  )
  env
})

# The pruning set nests the other two and only fixes each sample's rows, so it
# keeps year-quarter effects whatever the time-effect setting.
ATTENTION_REPEAT_FIXED_EFFECTS <- local({
  baseline <- paste(
    "repeat_id +", attention_repeat_panel_env$time_fe("year_quarter", area_year = TRUE),
    "+ msoa^year"
  )
  list(
    baseline = baseline,
    type_year = paste(baseline, "+ type_fixed^year"),
    pruning = "repeat_id + year_quarter + msoa^year + type_fixed^year_quarter"
  )
})


# ==============================================================================
# 1. Long-Run Repeat Panels
# ==============================================================================

# Adds type_fixed, constant within a rental property and "Unknown" when no
# type is observed. allow_adjacent permits a zero-donut near_max == far_min
# band, as in the default 0-1,000 m comparison. Accepts optional preloaded
# attention/lookup tables to avoid repeated disk reads across markets.
load_attention_repeat_panel <- function(
  market,
  comparison = attention_repeat_panel_env$CONFIG$comparison,
  allow_adjacent = TRUE,
  attention = attention_repeat_panel_env$load_attention(),
  lookup = attention_repeat_panel_env$load_long_run_lookup(
    attention_repeat_panel_env$CONFIG$lookup
  )
) {
  env <- attention_repeat_panel_env
  comparison <- env$validate_comparison_config(
    comparison,
    allow_adjacent = allow_adjacent
  )
  panel <- env$prepare_analysis_data(market, attention, lookup, comparison)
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

# Rows kept by the pruning fit. Fits with nested fixed effects keep them all.
prune_attention_repeat_sample <- function(data) {
  model <- fixest::feols(
    stats::as.formula(paste("log_price ~ 1 |", ATTENTION_REPEAT_FIXED_EFFECTS$pruning)),
    data = data, vcov = "iid", mem.clean = TRUE
  )
  data[fixest::obs(model)]
}

# Recent-window repeats, pruned on the full history and the recent rows
# alternately until both keep the same properties and recent rows.
build_recent_sales_sample <- function(panel) {
  panel[, row_id := .I]
  on.exit(panel[, row_id := NULL], add = TRUE)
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
  env <- attention_repeat_panel_env
  attention <- env$load_attention()
  lookup <- env$load_long_run_lookup(env$CONFIG$lookup)
  out <- list()
  sales_samples <- intersect(samples, c("sales_full", "sales_recent"))
  if (length(sales_samples) > 0L) {
    panel <- load_attention_repeat_panel("sales", attention = attention, lookup = lookup)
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
      prune_attention_repeat_sample(
        load_attention_repeat_panel("rentals", attention = attention, lookup = lookup)
      ),
      "rentals"
    )
  }
  out[samples]
}
