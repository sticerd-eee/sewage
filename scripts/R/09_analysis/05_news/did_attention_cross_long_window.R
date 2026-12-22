# ==============================================================================
# Across-Property Attention DiD and Event Studies by Estimation Window
# ==============================================================================
#
# Purpose: Estimate the across-property near-far attention specifications
#          (0-500m vs 1000-2000m) on estimation windows starting in 2021,
#          2014 and 2011, with and without a Near-specific linear trend,
#          and the annual and quarterly event studies plotted by
#          es_attention_cross_long_window.R.
#
# Author: Jacopo Olivieri
# Date: 2026-12-01
#
# Inputs:
#   - data/raw/google_trends/google_trends_uk.xlsx
#   - data/processed/lexis_nexis/monthly_search_hits.parquet
#   - data/processed/house_price_long_run.parquet
#   - data/processed/zoopla/zoopla_rentals_long_run.parquet
#   - data/processed/site_nearest_long_run.parquet
#   - scripts/R/09_analysis/05_news/did_trends_prior_extensive.R
#   - scripts/R/09_analysis/05_news/extensive_margin_news_utils.R
#
# Outputs:
#   - output/tables/did_articles_prior_extensive_trend_2014_full.tex
#   - output/tables/did_articles_prior_extensive_trend_2014.tex
#   - output/tables/did_trends_prior_extensive_trend_2014.tex
#   - output/tables/did_articles_4q_prior_extensive_trend_2014_full.tex
#   - output/tables/linear_trends_cross_post_long_run.tex
#   - output/tables/linear_trends_cross_cumulative_long_run.tex
#   - output/tables/did_attention_cross_long_window_event_study.csv
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop(
    "Package `here` is required to run this script. ",
    "Install project dependencies first with `rv sync`.",
    call. = FALSE
  )
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)

REQUIRED_PACKAGES <- c(
  "arrow",
  "data.table",
  "dplyr",
  "fixest",
  "forcats",
  "here",
  "readxl",
  "rio",
  "tibble"
)

check_required_packages(REQUIRED_PACKAGES)

source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)


# ==============================================================================
# 1. Configuration
# ==============================================================================

CONFIG <- list(
  base_year = 2021L,
  # August 2022 and 2022 Q3 on the builder's indices (1 = January 2021),
  # checked against the builder's Google Trends peak.
  peak_month_id = 20L,
  peak_qtr_id = 7L,
  far_max = 2000L,
  near_radius = 500L,
  # The builder's near band, to which expected_rows refer. radius_sample()
  # then narrows it to near_radius.
  sample_radius = 1000L,
  article_start = as.Date("1989-03-01"),
  article_end = as.Date("2024-12-01"),
  windows = data.table::data.table(
    market = c("sales", "sales", "sales", "rentals", "rentals"),
    start_year = c(2021L, 2014L, 2011L, 2021L, 2014L),
    end_year = c(2024L, 2024L, 2024L, 2023L, 2023L),
    expected_rows = c(3037706L, 8209893L, 9762034L, 842747L, 2559851L)
  ),
  controls = c(
    sales = "property_type + old_new + duration",
    rentals = "property_type + bedrooms + bathrooms"
  ),
  article_path = here::here(
    "data", "processed", "lexis_nexis", "monthly_search_hits.parquet"
  ),
  transaction_paths = c(
    sales = here::here("data", "processed", "house_price_long_run.parquet"),
    rentals = here::here("data", "processed", "zoopla", "zoopla_rentals_long_run.parquet")
  ),
  nearest_site_path = here::here("data", "processed", "site_nearest_long_run.parquet"),
  sample_builder_path = here::here(
    "scripts", "R", "09_analysis", "05_news", "did_trends_prior_extensive.R"
  ),
  news_utils_path = here::here(
    "scripts", "R", "09_analysis", "05_news", "extensive_margin_news_utils.R"
  ),
  output_dir = here::here("output", "tables"),
  event_study_path = here::here(
    "output", "tables", "did_attention_cross_long_window_event_study.csv"
  )
)


# ==============================================================================
# 2. Setup
# ==============================================================================

initialise_environment <- function() {
  invisible(lapply(c("data.table", "fixest"), function(pkg) {
    suppressPackageStartupMessages(library(pkg, character.only = TRUE))
  }))
}

# Sourced into its own environment so its CONFIG does not mask this one.
load_sample_builder <- function() {
  builder <- new.env(parent = globalenv())
  sys.source(CONFIG$sample_builder_path, envir = builder, keep.source = FALSE)
  builder$initialise_environment()
  builder
}

month_id_of <- function(year, month) {
  (year - CONFIG$base_year) * 12L + month
}


# ==============================================================================
# 3. Article Measures
# ==============================================================================

# Quarterly Cumulative Article Stock and log four-quarter Windowed Article
# Count. Windows with no articles give -Inf and are dropped at estimation.
build_article_measures <- function() {
  utils_env <- new.env(parent = globalenv())
  sys.source(CONFIG$news_utils_path, envir = utils_env, keep.source = FALSE)

  out <- as.data.table(as.data.frame(utils_env$load_quarterly_articles_data(
    CONFIG$article_path,
    origin = CONFIG$article_start,
    end = CONFIG$article_end,
    windows = 4L
  )))
  out[, .(qtr_id, log_articles = log_cumulative_articles, log_articles_4q)]
}


# ==============================================================================
# 4. Sample Construction
# ==============================================================================

transaction_columns <- function(market) {
  shared <- c(
    "month_id", "qtr_id", "easting", "northing", "latitude", "longitude",
    "lsoa", "msoa", "property_type"
  )
  if (market == "sales") {
    c("house_id", "price", "date_of_transfer", "old_new", "duration", shared)
  } else {
    c("rental_id", "listing_price", "rented_est", "bedrooms", "bathrooms", shared)
  }
}

# One window's builder sample, with transactions read from the long-run
# history and distances joined from the nearest-site lookup on coordinates.
build_window_sample <- function(window, builder, article_measures) {
  market <- window$market
  start_month_id <- month_id_of(window$start_year, 1L)
  end_month_id <- month_id_of(window$end_year, 12L)

  builder$CONFIG$analysis_start_month_id <- start_month_id
  builder$CONFIG$sales_end_month_id <- end_month_id
  builder$CONFIG$rental_end_month_id <- end_month_id

  # The builder does not pass transactions to the distance loader, so they are
  # kept here for the coordinate join.
  window_transactions <- NULL
  read_window <- function() {
    out <- arrow::open_dataset(CONFIG$transaction_paths[[market]]) |>
      dplyr::filter(
        .data$month_id >= start_month_id,
        .data$month_id <= end_month_id
      ) |>
      dplyr::select(dplyr::all_of(transaction_columns(market))) |>
      dplyr::collect() |>
      as.data.frame() |>
      tibble::as_tibble()
    window_transactions <<- out
    out
  }
  builder$load_sales_transactions <- function(path) {
    read_window() |>
      dplyr::mutate(
        property_type = forcats::as_factor(.data$property_type),
        old_new = forcats::as_factor(.data$old_new),
        duration = forcats::as_factor(.data$duration)
      )
  }
  builder$load_rental_transactions <- function(path) {
    read_window() |>
      dplyr::mutate(property_type = forcats::as_factor(.data$property_type))
  }
  builder$load_nearest_distance_lookup <- function(path, id_col, max_distance) {
    stopifnot(!is.null(window_transactions))
    lookup <- as.data.table(as.data.frame(arrow::read_parquet(
      CONFIG$nearest_site_path,
      col_select = c("easting", "northing", "distance_m")
    )))
    stopifnot(!anyDuplicated(lookup, by = c("easting", "northing")))
    lookup <- lookup[!is.na(distance_m) & distance_m <= max_distance]

    keys <- as.data.table(window_transactions)[
      , c(id_col, "easting", "northing"), with = FALSE
    ]
    stopifnot(!anyDuplicated(keys[[id_col]]))
    matched <- lookup[keys, on = .(easting, northing), nomatch = NULL]

    tibble::as_tibble(as.data.frame(
      matched[, .(id = get(id_col), min_distance = distance_m)]
    )) |>
      dplyr::rename(!!id_col := "id")
  }

  peak <- builder$load_google_trends_peak(
    builder$CONFIG$google_trends_path,
    builder$CONFIG$google_trends_sheet,
    builder$CONFIG$base_year
  )
  stopifnot(
    peak$peak_month_id == CONFIG$peak_month_id,
    peak$peak_qtr_id == CONFIG$peak_qtr_id
  )

  comparison <- builder$build_comparison_for_radius(CONFIG$sample_radius)
  data <- as.data.table(if (market == "sales") {
    builder$prepare_sales_analysis_data(comparison, peak)
  } else {
    builder$prepare_rental_analysis_data(comparison, peak)
  })
  rm(window_transactions)
  gc()

  date_column <- if (market == "sales") "date_of_transfer" else "rented_est"
  data[, event_qtr := qtr_id - peak$peak_qtr_id]
  stopifnot(
    all(data$year == year(data[[date_column]])),
    all(data$month_id == month_id_of(data$year, month(data[[date_column]]))),
    all(data$min_distance <= CONFIG$far_max)
  )

  data[article_measures, on = .(qtr_id), `:=`(
    log_articles = i.log_articles, log_articles_4q = i.log_articles_4q
  )]
  keep <- c(
    if (market == "sales") "house_id" else "rental_id",
    # Keep month_id for downstream scripts that source this sample builder.
    "log_price", "post", "month_id", "qtr_id", "year", "quarter", "event_qtr", "min_distance",
    "lsoa", "msoa", "lad", "latitude", "longitude", "log_articles", "log_articles_4q",
    if (market == "sales") {
      c("property_type", "old_new", "duration")
    } else {
      c("property_type", "bedrooms", "bathrooms")
    }
  )
  data <- data[, ..keep]
  stopifnot(
    !anyNA(data$log_articles),
    !anyNA(data$log_articles_4q),
    !anyNA(data$post),
    nrow(data) == window$expected_rows
  )

  cat(sprintf(
    "  %s %d-%d sample: %s transactions\n",
    market, window$start_year, window$end_year,
    format(nrow(data), big.mark = ",")
  ))
  data
}

radius_sample <- function(data, radius) {
  out <- data[min_distance <= radius | min_distance > 1000]
  out[, `:=`(
    near_bin = as.integer(min_distance <= radius),
    near_trend = as.integer(min_distance <= radius) *
      (qtr_id - CONFIG$peak_qtr_id) / 4
  )]
  out
}


# ==============================================================================
# 5. Specifications
# ==============================================================================

# The 2014 full cumulative table reuses the MSOA and LSOA trend fits of
# cumulative, so cumulative_full adds only its other three columns.
specifications <- function(start_year) {
  trend_pairs <- CJ(location = c("msoa", "lsoa"), trend = c(FALSE, TRUE))

  post <- trend_pairs[, .(measure = "post", location, controls = TRUE, trend)]

  cumulative <- trend_pairs[, .(measure = "cumulative", location, controls = TRUE, trend)]

  cumulative_full <- data.table(
    measure = "cumulative",
    location = c("none", "none", "lsoa_district"),
    controls = c(FALSE, TRUE, TRUE),
    trend = TRUE
  )

  window_4q <- data.table(
    measure = "articles_4q",
    location = c("none", "none", "msoa", "lsoa", "lsoa_district"),
    controls = c(FALSE, TRUE, TRUE, TRUE, TRUE),
    trend = TRUE
  )

  event <- data.table(
    measure = if (start_year == 2021L) "event_quarter" else "event_year",
    location = "lsoa", controls = TRUE, trend = FALSE
  )

  out <- rbind(
    if (start_year != 2021L) post,
    if (start_year != 2021L) cumulative,
    if (start_year == 2014L) cumulative_full,
    if (start_year == 2014L) window_4q,
    event
  )
  out[, specification := paste(
    measure, location, fifelse(controls, "controls", "no_controls"),
    fifelse(trend, "trend", "original"),
    sep = "_"
  )]
  stopifnot(!anyDuplicated(out$specification))
  out[]
}

model_formula <- function(market, spec) {
  attention <- switch(
    spec$measure,
    post = "post",
    cumulative = "log_articles",
    articles_4q = "log_articles_4q"
  )

  rhs <- switch(
    spec$measure,
    # The year before the Environment Agency first made the EDM data available.
    event_year = "near_bin + i(year, near_bin, ref = 2019)",
    # Quarter -1 is 2022 Q2, the quarter before the peak quarter.
    event_quarter = "near_bin + i(event_qtr, near_bin, ref = -1)",
    paste0("near_bin + ", attention, " + near_bin:", attention)
  )
  if (isTRUE(spec$controls)) {
    rhs <- paste(rhs, "+", CONFIG$controls[[market]])
  }
  if (isTRUE(spec$trend)) {
    rhs <- paste(rhs, "+ near_trend")
  }

  # The event-quarter main effects are the year-quarter effects, so the
  # quarterly event study keeps them under every time-effect setting.
  time <- if (spec$measure == "event_quarter") {
    "qtr_id"
  } else {
    time_fe(area_year = spec$location == "lsoa_district")
  }
  fixed_effects <- switch(
    spec$location,
    none = "",
    lsoa_district = paste("| lsoa +", time, "+ lad^year"),
    paste("|", spec$location, "+", time)
  )
  stats::as.formula(paste("log_price ~", rhs, fixed_effects))
}


# ==============================================================================
# 6. Estimation
# ==============================================================================

fit_window <- function(data, window) {
  market <- window$market
  specs <- specifications(window$start_year)

  sample <- radius_sample(data, CONFIG$near_radius)
  results <- list()
  for (index in seq_len(nrow(specs))) {
    spec <- specs[index]
    fit_data <- if (spec$measure == "articles_4q") {
      dropped <- sum(!is.finite(sample$log_articles_4q))
      cat(sprintf(
        "  Four-quarter window drops %d of %d transactions\n",
        dropped, nrow(sample)
      ))
      sample[is.finite(log_articles_4q)]
    } else {
      sample
    }

    cat(sprintf("  Fitting %s_%d %s\n", market, window$start_year, spec$specification))
    model <- fixest::feols(
      model_formula(market, spec),
      fit_data,
      vcov = spatial_vcov(),
      mem.clean = TRUE
    )
    stopifnot(
      all(model$iterations < model$fixef.iter),
      max(abs(colMeans(model$scores))) < 1e-6
    )

    coefficients <- as.data.table(fixest::coeftable(model), keep.rownames = "term")
    setnames(
      coefficients, names(coefficients)[2:5],
      c("estimate", "std_error", "statistic", "p_value")
    )
    coefficients <- coefficients[
      grepl("near_bin|near_trend", term) | term %in% c("post", "log_articles", "log_articles_4q")
    ]
    coefficients[, `:=`(
      market = market,
      start_year = window$start_year,
      end_year = window$end_year,
      specification = spec$specification,
      measure = spec$measure,
      location = spec$location,
      controls = spec$controls,
      trend = spec$trend,
      nobs = stats::nobs(model),
      adj_r2 = fixest::fitstat(model, "ar2")[[1L]]
    )]
    results[[length(results) + 1L]] <- coefficients

    rm(model, fit_data)
    gc()
  }
  rm(sample)
  gc()
  rbindlist(results)
}


# ==============================================================================
# 7. Event-Study Export
# ==============================================================================

# period is the year, or the quarter relative to the 2022 Q3 peak.
write_event_study <- function(estimates) {
  events <- estimates[
    measure %in% c("event_year", "event_quarter") &
      grepl("^(year|event_qtr)::", term),
    .(market, start_year, end_year, measure, term, estimate, std_error, nobs)
  ]
  events[
    , period := as.integer(sub("^(year|event_qtr)::(-?[0-9]+):near_bin$", "\\2", term))
  ]
  # 15 sales (2021-2024) and 11 rental (2021-2023) quarters, reference omitted.
  stopifnot(events[measure == "event_quarter", .N] == 26L)
  fwrite(events, CONFIG$event_study_path)
  cat(sprintf("Event-study estimates exported to: %s\n", CONFIG$event_study_path))
}


# ==============================================================================
# 8. Table Export
# ==============================================================================

significance_stars <- function(p_value) {
  ifelse(p_value < 0.01, "***", ifelse(p_value < 0.05, "**", ifelse(p_value < 0.1, "*", "")))
}

table_row <- function(label, values) {
  paste0(paste(c(label, values), collapse = " & "), " \\\\")
}

format_cell <- function(row, statistic) {
  switch(
    statistic,
    estimate = sprintf(
      "\\num{%s}%s",
      sub("^-0\\.000$", "0.000", sprintf("%.3f", row$estimate)),
      significance_stars(row$p_value)
    ),
    std_error = sprintf("(\\num{%.3f})", row$std_error),
    nobs = sprintf("\\num{%d}", as.integer(row$nobs)),
    adj_r2 = sprintf("\\num{%.3f}", row$adj_r2)
  )
}

write_table <- function(rows, file_name) {
  path <- file.path(CONFIG$output_dir, file_name)
  dir.create(CONFIG$output_dir, recursive = TRUE, showWarnings = FALSE)
  writeLines(rows, path)
  cat(sprintf("LaTeX table exported to: %s\n", path))
  invisible(path)
}

# MSOA and LSOA pairs with and without the trend, one panel per start year.
write_trend_table <- function(estimates, measure, starts, file_name) {
  specs <- paste0(measure, c(
    "_msoa_controls_original", "_msoa_controls_trend",
    "_lsoa_controls_original", "_lsoa_controls_trend"
  ))
  main_term <- if (measure == "post") "post" else "log_articles"
  attention_term <- paste0("near_bin:", main_term)
  main_label <- if (measure == "post") "Post" else "log(Articles)"
  attention_label <- paste("Near $\\times$", main_label)

  cells <- function(start, statistic, term_name = attention_term) {
    unlist(lapply(c("sales", "rentals"), function(market_name) {
      vapply(specs, function(specification_name) {
        row <- estimates[
          market == market_name & start_year == start &
            specification == specification_name & term == term_name
        ]
        if (nrow(row) == 0L) return("")
        stopifnot(nrow(row) == 1L)
        format_cell(row, statistic)
      }, character(1))
    }), use.names = FALSE)
  }

  panel <- function(index) {
    main_estimates <- cells(starts[index], "estimate", main_term)
    c(
      if (index > 1L) "\\midrule",
      if (length(starts) > 1L) {
        paste0(
          "\\multicolumn{9}{l}{\\textit{Panel ", LETTERS[index],
          ": sample from ", starts[index], "}} \\\\"
        )
      },
      table_row(attention_label, cells(starts[index], "estimate")),
      table_row("", cells(starts[index], "std_error")),
      if (any(main_estimates != "")) {
        c(
          table_row(main_label, main_estimates),
          table_row("", cells(starts[index], "std_error", main_term))
        )
      },
      table_row("Observations", cells(starts[index], "nobs"))
    )
  }

  rows <- c(
    "\\begin{tabular}{l*{8}{c}}",
    "\\toprule",
    " & \\multicolumn{4}{c}{House Sales} & \\multicolumn{4}{c}{House Rentals} \\\\",
    "\\cmidrule(lr){2-5}\\cmidrule(lr){6-9}",
    " & \\multicolumn{2}{c}{MSOA} & \\multicolumn{2}{c}{LSOA} & \\multicolumn{2}{c}{MSOA} & \\multicolumn{2}{c}{LSOA} \\\\",
    "\\cmidrule(lr){2-3}\\cmidrule(lr){4-5}\\cmidrule(lr){6-7}\\cmidrule(lr){8-9}",
    " & Original & + trend & Original & + trend & Original & + trend & Original & + trend \\\\",
    " & (1) & (2) & (3) & (4) & (5) & (6) & (7) & (8) \\\\",
    "\\midrule",
    unlist(lapply(seq_along(starts), panel)),
    "\\midrule",
    table_row("Near $\\times$ trend", rep(c("No", "Yes"), 4L)),
    table_row("Property controls", rep("Yes", 8L)),
    table_row(paste(time_fe_label(), "FE"), rep("Yes", 8L)),
    "\\bottomrule",
    "\\end{tabular}"
  )
  write_table(rows, file_name)
}

# Five columns per market on the 2014 window, all with the trend.
write_full_trend_table <- function(estimates, measure, file_name) {
  grid <- data.table(
    location = c("none", "none", "msoa", "lsoa", "lsoa_district"),
    controls = c(FALSE, TRUE, TRUE, TRUE, TRUE)
  )
  specs <- grid[, paste0(
    measure, "_", location, "_",
    fifelse(controls, "controls", "no_controls"), "_trend"
  )]
  main_term <- if (measure == "cumulative") "log_articles" else "log_articles_4q"
  attention_term <- paste0("near_bin:", main_term)
  main_label <- if (measure == "cumulative") {
    "$\\log (\\text{Articles})$"
  } else {
    "$\\log (\\text{Articles, 4 quarters})$"
  }
  attention_label <- paste0("\\shortstack[l]{Near bin \\\\ $\\times$ ", main_label, "}")

  cells <- function(term_name, statistic) {
    unlist(lapply(c("sales", "rentals"), function(market_name) {
      vapply(specs, function(specification_name) {
        row <- estimates[
          market == market_name & start_year == 2014L &
            specification == specification_name & term == term_name
        ]
        if (term_name == main_term && nrow(row) == 0L) return("")
        stopifnot(nrow(row) == 1L)
        format_cell(row, statistic)
      }, character(1))
    }), use.names = FALSE)
  }

  location_label <- c(
    none = "No", msoa = "MSOA", lsoa = "LSOA", lsoa_district = "LSOA"
  )[grid$location]
  time_label <- vapply(grid$location, function(location) {
    if (location == "none") "No" else time_fe_cell(area_year = location == "lsoa_district")
  }, character(1), USE.NAMES = FALSE)
  main_estimates <- cells(main_term, "estimate")

  rows <- c(
    "\\begin{tabular}{l*{10}{c}}",
    "\\toprule",
    " & \\multicolumn{5}{c}{House Sales} & \\multicolumn{5}{c}{House Rentals} \\\\",
    "\\cmidrule(lr){2-6}\\cmidrule(lr){7-11}",
    table_row("", sprintf("(%d)", 1:10)),
    "\\midrule",
    table_row(attention_label, cells(attention_term, "estimate")),
    table_row("", cells(attention_term, "std_error")),
    table_row("\\shortstack[l]{Near bin \\\\ $\\times$ trend}", cells("near_trend", "estimate")),
    table_row("", cells("near_trend", "std_error")),
    if (any(main_estimates != "")) {
      c(table_row(main_label, main_estimates), table_row("", cells(main_term, "std_error")))
    },
    table_row("Property controls", rep(fifelse(grid$controls, "Yes", "No"), 2L)),
    table_row("Location FE", rep(location_label, 2L)),
    table_row("Time FE", rep(time_label, 2L)),
    table_row(
      "District $\\times$ year FE",
      rep(fifelse(grid$location == "lsoa_district", "Yes", "No"), 2L)
    ),
    table_row("Observations", cells(attention_term, "nobs")),
    table_row("Adj. $R^2$", cells(attention_term, "adj_r2")),
    "\\bottomrule",
    "\\end{tabular}"
  )
  write_table(rows, file_name)
}

export_tables <- function(estimates) {
  write_full_trend_table(
    estimates, "cumulative", "did_articles_prior_extensive_trend_2014_full.tex"
  )
  write_full_trend_table(
    estimates, "articles_4q", "did_articles_4q_prior_extensive_trend_2014_full.tex"
  )
  write_trend_table(
    estimates, "cumulative", 2014L, "did_articles_prior_extensive_trend_2014.tex"
  )
  write_trend_table(
    estimates, "post", 2014L, "did_trends_prior_extensive_trend_2014.tex"
  )
  write_trend_table(
    estimates, "post", c(2014L, 2011L), "linear_trends_cross_post_long_run.tex"
  )
  write_trend_table(
    estimates, "cumulative", c(2014L, 2011L), "linear_trends_cross_cumulative_long_run.tex"
  )
}


# ==============================================================================
# 9. Execution
# ==============================================================================

main <- function() {
  initialise_environment()
  dir.create(CONFIG$output_dir, recursive = TRUE, showWarnings = FALSE)

  article_measures <- build_article_measures()
  builder <- load_sample_builder()

  estimates <- list()
  for (index in seq_len(nrow(CONFIG$windows))) {
    window <- CONFIG$windows[index]
    cat(sprintf(
      "\nWindow: %s %d-%d\n", window$market, window$start_year, window$end_year
    ))
    data <- build_window_sample(window, builder, article_measures)
    estimates[[index]] <- fit_window(data, window)
    rm(data)
    gc()
  }
  estimates <- rbindlist(estimates)
  stopifnot(all(is.finite(estimates$estimate)), all(estimates$std_error > 0))

  write_event_study(estimates)
  export_tables(estimates)

  cat("\nScript completed successfully.\n")
  invisible(estimates)
}

if (sys.nframe() == 0) {
  main()
}
