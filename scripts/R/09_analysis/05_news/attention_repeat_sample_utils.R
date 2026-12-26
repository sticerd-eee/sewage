# ==============================================================================
# Repeat-Property Attention Samples
# ==============================================================================
#
# Purpose: Build the pruned samples and define the specifications shared by the
#          repeat-property attention scripts.
#
# Author: Jacopo Olivieri
# Date: 2026-12-01
#
# Inputs:
#   - data/processed/transactions/sales_long_run.parquet
#   - data/processed/transactions/rentals_long_run.parquet
#   - data/processed/analysis_datasets/repeat_transactions/sales_repeat_mapping.parquet
#   - data/processed/analysis_datasets/repeat_transactions/rentals_repeat_mapping.parquet
#   - data/processed/proximity/coordinate_nearest_site_group_long_run.parquet
#   - data/processed/lexis_nexis/monthly_search_hits.parquet
#
# ==============================================================================

# Market of each sample: sales 1995-2024 (sales_full), sales 2014-2024
# (sales_recent), and rentals 2014-2023 (rentals).
ATTENTION_REPEAT_SAMPLES <- c(sales_full = "sales", sales_recent = "sales", rentals = "rentals")

# Type O is dropped. It is a tiny share of sales and its meaning is unclear.
ATTENTION_REPEAT_SALES_TYPES <- c("D", "F", "S", "T")
ATTENTION_REPEAT_RECENT_START <- 2014L


# ==============================================================================
# 1. Panel Settings and Loaders
# ==============================================================================

# The panel settings and loaders have their own environment, so that CONFIG and
# MARKETS do not mask objects of the same name in the calling script.
attention_repeat_panel_env <- new.env(parent = globalenv())
local({
  source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
  source(here::here("scripts", "R", "09_analysis", "05_news",
                    "extensive_margin_news_utils.R"), local = TRUE)
  source(here::here("scripts", "R", "09_analysis", "05_news",
                    "long_run_repeat_panel_utils.R"), local = TRUE)

  CONFIG <- list(
    comparison = list(
      comparison_id = "1000_vs_1000_2000", comparison_label = "0-1000m vs 1000-2000m",
      near_min = 0L, near_max = 1000L, far_min = 1000L, far_max = 2000L
    ),
    lookup = here::here("data", "processed", "proximity", "coordinate_nearest_site_group_long_run.parquet"),
    articles = here::here("data", "processed", "lexis_nexis", "monthly_search_hits.parquet"),
    # The attention calendar runs from the first month of the stored article
    # series, so the log stock is defined and smooth over both market windows.
    calendar_start = as.Date("1989-03-01"),
    calendar_end = as.Date("2024-12-01"),
    # See "Attention Event Indicators" in CONCEPTS.md. August 2022 is the Google
    # Trends peak.
    event_months = c(post_march_2021 = "2021-03-01", post_august_2022 = "2022-08-01")
  )

  # Rentals start in 2014, the first year of rental data. A property is dropped
  # when any characteristic in change_cols takes more than one observed value.
  MARKETS <- list(
    sales = list(
      id = "house_id", date = "date_of_transfer", date_type = "timestamp_utc",
      price = "price", start = as.Date("1995-01-01"), end = as.Date("2024-12-31"),
      change_cols = "property_type",
      history = here::here("data", "processed", "transactions", "sales_long_run.parquet"),
      mapping = here::here("data", "processed", "analysis_datasets", "repeat_transactions", "sales_repeat_mapping.parquet")
    ),
    rentals = list(
      id = "rental_id", date = "rented_est", date_type = "date",
      price = "listing_price", start = as.Date("2014-01-01"), end = as.Date("2023-12-31"),
      change_cols = c("property_type", "bedrooms", "bathrooms"),
      history = here::here("data", "processed", "transactions", "rentals_long_run.parquet"),
      mapping = here::here("data", "processed", "analysis_datasets", "repeat_transactions", "rentals_repeat_mapping.parquet")
    )
  )

  # Cumulative Article Stock and Attention Event Indicators by year-quarter. The
  # stored series holds only months with at least one article, so absent months
  # count as zero.
  load_attention <- function() {
    monthly <- as.data.frame(arrow::read_parquet(
      CONFIG$articles, col_select = c("year", "month", "article_count")
    ))
    key <- sprintf("%04d-%02d", as.integer(monthly$year), as.integer(monthly$month))
    if (anyDuplicated(key) > 0L || anyNA(monthly$article_count)) {
      stop("Article series has duplicate year-month keys or missing counts.", call. = FALSE)
    }
    if (min(key) != format(CONFIG$calendar_start, "%Y-%m")) {
      stop("Article series starts at ", min(key), ", not at the calendar start.", call. = FALSE)
    }
    if (max(key) < format(CONFIG$calendar_end, "%Y-%m")) {
      stop("Article series ends at ", max(key), ", before the calendar end.", call. = FALSE)
    }
    calendar <- data.table::as.data.table(as.data.frame(build_quarterly_article_series(
      monthly, origin = CONFIG$calendar_start, end = CONFIG$calendar_end
    )))[, .(year_quarter, log_cumulative_articles)]
    for (measure in names(CONFIG$event_months)) {
      event_quarter <- date_year_quarter(as.Date(CONFIG$event_months[[measure]]))
      calendar[, (measure) := as.integer(year_quarter >= event_quarter)]
    }
    calendar
  }

  # Nearest-site lookup at unique-coordinate grain, with distance_m renamed to
  # min_distance for build_long_run_repeat_panel().
  load_long_run_lookup <- function(path) {
    lookup <- as.data.frame(arrow::read_parquet(
      path, col_select = c("easting", "northing", "distance_m")
    ))
    data.table::setDT(lookup)
    data.table::setnames(lookup, "distance_m", "min_distance")
    if (anyDuplicated(lookup, by = c("easting", "northing")) > 0L ||
        any(!is.finite(lookup$min_distance))) {
      stop("Nearest-site lookup is not unique on coordinates or has non-finite distances.",
           call. = FALSE)
    }
    lookup
  }

  # Repeat panel for one market with the year-quarter index, calendar year and
  # quarter, the common trend in years since 2021 Q1, and the three attention
  # measures attached.
  prepare_analysis_data <- function(market, attention, lookup, comparison) {
    dt <- build_long_run_repeat_panel(MARKETS[[market]], lookup, comparison)
    dt[, `:=`(
      year = data.table::year(date), quarter = data.table::quarter(date),
      year_quarter = date_year_quarter(date)
    )]
    dt[, trend := (year_quarter - year_quarter_index(2021L, 1L)) / 4]
    dt <- attention[dt, on = "year_quarter"]
    if (anyNA(dt$log_cumulative_articles)) {
      stop(market, ": observations outside the attention calendar.", call. = FALSE)
    }
    dt
  }
}, envir = attention_repeat_panel_env)


# ==============================================================================
# 2. Shared Specifications
# ==============================================================================

# Fixed effects of the annual event study. The pruning set nests the other two
# and only fixes each sample's rows.
ATTENTION_REPEAT_FIXED_EFFECTS <- list(
  baseline = "repeat_id + year",
  type_year = "repeat_id + year + type_fixed^year",
  pruning = "repeat_id + year_quarter + msoa^year + type_fixed^year_quarter"
)

# Near-Far Trend in years from the quarter of the August 2022 Google Trends
# peak, as in did_attention_repeat_trend.R.
add_near_trend <- function(data) {
  env <- attention_repeat_panel_env
  peak_quarter <- env$date_year_quarter(as.Date(env$CONFIG$event_months[["post_august_2022"]]))
  data[, near_trend := near_bin * (year_quarter - peak_quarter) / 4]
  data
}

# Headline column of the main within-property table in
# did_attention_repeat_trend.R, with `rhs` the regressors of interest. The
# common trend moves by quarter, so the year effects do not absorb it.
attention_repeat_headline_formula <- function(rhs) {
  stats::as.formula(paste("log_price ~", rhs, "+ near_trend + trend | repeat_id + year"))
}


# ==============================================================================
# 3. Long-Run Repeat Panels
# ==============================================================================

# Repeat panel of one market with type_fixed, which is constant within a rental
# property and "Unknown" when no type is observed. Pass preloaded attention and
# lookup tables to avoid reading them again for each market.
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
# 4. Fixed-Effect Pruning
# ==============================================================================

# Rows kept by the pruning fit, so that every specification with nested fixed
# effects is estimated on the same rows.
prune_attention_repeat_sample <- function(data) {
  model <- fixest::feols(
    stats::as.formula(paste("log_price ~ 1 |", ATTENTION_REPEAT_FIXED_EFFECTS$pruning)),
    data = data, vcov = "iid", mem.clean = TRUE
  )
  data[fixest::obs(model)]
}

# Properties observed on at least two dates from 2014, pruned on those rows.
# Characteristic changes are screened over the full sales history.
build_recent_sales_sample <- function(panel) {
  recent <- panel[year >= ATTENTION_REPEAT_RECENT_START]
  repeat_ids <- attention_repeat_panel_env$repeat_eligible_ids(recent)
  prune_attention_repeat_sample(recent[data.table::`%chin%`(repeat_id, repeat_ids)])
}


# ==============================================================================
# 5. Sample Assembly
# ==============================================================================

# Prints the size of one sample and returns it unchanged.
check_attention_repeat_sample <- function(data, sample) {
  properties <- data.table::uniqueN(data$repeat_id)
  cat(sprintf("  %s: %s rows, %s properties\n", sample,
              format(nrow(data), big.mark = ","), format(properties, big.mark = ",")))
  data
}

build_attention_repeat_samples <- function(samples = names(ATTENTION_REPEAT_SAMPLES)) {
  stopifnot(all(samples %in% names(ATTENTION_REPEAT_SAMPLES)))
  env <- attention_repeat_panel_env
  attention <- env$load_attention()
  lookup <- env$load_long_run_lookup(env$CONFIG$lookup)
  out <- list()
  sales_samples <- samples[ATTENTION_REPEAT_SAMPLES[samples] == "sales"]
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
