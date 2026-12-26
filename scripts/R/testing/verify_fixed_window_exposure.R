# ==============================================================================
# Fixed-Window Exposure Production Verifier
# ==============================================================================
#
# Purpose: Check the published twelve-month exposure datasets against the
#          prior-to-transaction datasets at 250m.
#
# Author: Jacopo Olivieri
# Date: 2026-11-19
#
# Inputs:
#   - data/processed/analysis_datasets/cross_section/sales/prior_12_months_to_sale/
#   - data/processed/analysis_datasets/cross_section/rentals/prior_12_months_to_rental/
#   - data/processed/analysis_datasets/cross_section/sales/prior_to_sale/
#   - data/processed/analysis_datasets/cross_section/rentals/prior_to_rental/
#
# Outputs:
#   - output/log/verify_fixed_window_exposure.log
#   - scripts/R/testing/output/fixed_window_exposure_by_year.csv
#
# Run from the repository root with plain Rscript. Checks 1 to 5 stop on the
# first failure and checks 6 and 7 only report. Check 3 rebuilds each market
# with an uncapped window in the session temp directory.
#
# ==============================================================================

if (!requireNamespace("here", quietly = TRUE)) {
  stop(
    "Package `here` is required. Install project dependencies with `rv sync`.",
    call. = FALSE
  )
}

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)

REQUIRED_PACKAGES <- c("arrow", "data.table", "dplyr", "here", "logger")

check_required_packages(REQUIRED_PACKAGES)

CONFIG <- list(
  log_file = here::here("output", "log", "verify_fixed_window_exposure.log"),
  report_path = here::here(
    "scripts", "R", "testing", "output", "fixed_window_exposure_by_year.csv"
  ),
  radius = 250L,
  window_days = 365L,
  columns = c(
    "n_days_in_window", "spill_hrs", "n_spill_sites", "spill_count",
    "mean_distance", "min_distance", "has_missing_site",
    "spill_count_weekly_avg"
  ),
  markets = list(
    sale = list(
      id = "house_id",
      builder = here::here(
        "scripts", "R", "06_analysis_datasets", "cross_section_prior_12m_to_sale.R"
      ),
      fixed = here::here(
        "data", "processed", "analysis_datasets", "cross_section", "sales", "prior_12_months_to_sale"
      ),
      prior = here::here(
        "data", "processed", "analysis_datasets", "cross_section", "sales", "prior_to_sale"
      )
    ),
    rental = list(
      id = "rental_id",
      builder = here::here(
        "scripts", "R", "06_analysis_datasets", "cross_section_prior_12m_to_rental.R"
      ),
      fixed = here::here(
        "data", "processed", "analysis_datasets", "cross_section", "rentals", "prior_12_months_to_rental"
      ),
      prior = here::here(
        "data", "processed", "analysis_datasets", "cross_section", "rentals", "prior_to_rental"
      )
    )
  )
)

read_radius <- function(path, id, exposed_only = TRUE) {
  dataset <- arrow::open_dataset(path) |>
    dplyr::filter(.data$radius == CONFIG$radius)
  if (exposed_only) {
    dataset <- dplyr::filter(dataset, .data$n_spill_sites > 0)
  }
  result <- dataset |>
    dplyr::select(dplyr::all_of(c(id, CONFIG$columns))) |>
    dplyr::collect() |>
    as.data.frame() |>
    data.table::as.data.table()
  data.table::setnames(result, id, "transaction_id")
  data.table::setkeyv(result, "transaction_id")
  result
}

same_values <- function(new, old, rows = rep(TRUE, nrow(new))) {
  exact <- c(
    "n_days_in_window", "spill_count", "has_missing_site",
    "spill_count_weekly_avg"
  )
  exact_ok <- all(vapply(exact, function(column) {
    identical(new[[column]][rows], old[[column]][rows])
  }, logical(1)))
  na_ok <- identical(is.na(new$spill_hrs[rows]), is.na(old$spill_hrs[rows]))
  hrs_diff <- abs(new$spill_hrs[rows] - old$spill_hrs[rows])
  hrs_ok <- all(hrs_diff[!is.na(hrs_diff)] <= 1e-9)
  exact_ok && na_ok && hrs_ok
}

transaction_year <- function(n_days_in_window) {
  as.integer(format(as.Date("2021-01-01") + n_days_in_window, "%Y"))
}

uncapped_build <- function(spec) {
  builder_env <- new.env(parent = globalenv())
  sys.source(spec$builder, envir = builder_env)
  config <- builder_env$CONFIG
  config$window_days <- Inf
  config$output_path <- file.path(tempfile("uncapped-"), basename(spec$fixed))
  config$site_output_path <- paste0(config$output_path, "_site")
  dir.create(dirname(config$output_path), recursive = TRUE)
  logger::log_threshold(logger::WARN)
  suppressMessages(builder_env$build_fixed_window_exposure(config))
  config$output_path
}

verify_market <- function(market, spec, say, check) {
  say("\n==== ", market, " ====")
  fixed <- read_radius(spec$fixed, spec$id, exposed_only = FALSE)
  prior <- read_radius(spec$prior, spec$id)

  check(
    nrow(fixed) == nrow(prior) && identical(fixed$transaction_id, prior$transaction_id),
    paste0("1. ", market, " rows and ids equal the exposed prior set (", nrow(fixed), ")")
  )
  check(
    identical(fixed$n_spill_sites, prior$n_spill_sites) &&
      identical(fixed$mean_distance, prior$mean_distance) &&
      identical(fixed$min_distance, prior$min_distance),
    paste0("1. ", market, " site counts and distances are identical")
  )

  short <- fixed$n_days_in_window < CONFIG$window_days
  check(
    same_values(fixed, prior, short),
    paste0(
      "2. ", market, " twelve-month measure equals the prior measure on ",
      sum(short), " transactions with fewer than 365 days"
    )
  )

  uncapped_path <- uncapped_build(spec)
  uncapped <- read_radius(uncapped_path, spec$id, exposed_only = FALSE)
  check(
    identical(uncapped$transaction_id, prior$transaction_id) &&
      same_values(uncapped, prior),
    paste0(
      "3. ", market, " uncapped rebuild reproduces the prior dataset on all ",
      nrow(uncapped), " transactions"
    )
  )
  unlink(dirname(uncapped_path), recursive = TRUE)
  rm(uncapped)

  check(
    identical(
      fixed$n_days_in_window == CONFIG$window_days,
      prior$n_days_in_window >= CONFIG$window_days
    ),
    paste0("4. ", market, " full windows are exactly the transactions from 2022 onward")
  )
  check(
    all(!is.na(fixed$spill_count[!is.na(prior$spill_count)])),
    paste0("5. ", market, " completeness over the window is weakly looser")
  )

  full_both <- !short & !is.na(fixed$spill_count) & !is.na(prior$spill_count)
  difference <- fixed$spill_count[full_both] - prior$spill_count[full_both]
  say(
    "6. ", market, " 12-month minus prior spill_count on ", sum(full_both),
    " full-window transactions measured under both"
  )
  say(
    "   quantiles (0, 1, 5, 25, 50, 75, 95, 99, 100%): ",
    paste(
      round(stats::quantile(difference, c(0, .01, .05, .25, .5, .75, .95, .99, 1)), 3),
      collapse = ", "
    )
  )
  say(
    "   negative: ", sum(difference < 0), ", zero: ", sum(difference == 0),
    ", positive: ", sum(difference > 0), ", largest positive: ",
    if (any(difference > 0)) max(difference) else 0
  )

  by_year <- data.table::data.table(
    market = market,
    year = transaction_year(prior$n_days_in_window),
    prior_measured = !is.na(prior$spill_count_weekly_avg),
    fixed_measured = !is.na(fixed$spill_count_weekly_avg),
    prior_rate = prior$spill_count_weekly_avg,
    fixed_rate = fixed$spill_count_weekly_avg
  )[, .(
    transactions = .N,
    measured_prior = sum(prior_measured),
    measured_12m = sum(fixed_measured),
    measured_12m_only = sum(fixed_measured & !prior_measured),
    mean_prior = mean(prior_rate, na.rm = TRUE),
    sd_prior = stats::sd(prior_rate, na.rm = TRUE),
    mean_12m = mean(fixed_rate, na.rm = TRUE),
    sd_12m = stats::sd(fixed_rate, na.rm = TRUE)
  ), by = .(market, year)][order(year)]
  say("7. ", market, " by transaction year")
  say(paste(utils::capture.output(print(by_year, digits = 4)), collapse = "\n"))
  by_year
}

main <- function() {
  dir.create(dirname(CONFIG$log_file), recursive = TRUE, showWarnings = FALSE)
  dir.create(dirname(CONFIG$report_path), recursive = TRUE, showWarnings = FALSE)
  log_con <- file(CONFIG$log_file, open = "wt")
  on.exit(close(log_con), add = TRUE)

  say <- function(...) {
    line <- paste0(...)
    cat(line, "\n")
    writeLines(line, log_con)
  }
  check <- function(condition, label) {
    if (!isTRUE(condition)) {
      say("FAIL: ", label)
      stop(label, call. = FALSE)
    }
    say("PASS: ", label)
  }

  year_reports <- lapply(names(CONFIG$markets), function(market) {
    verify_market(market, CONFIG$markets[[market]], say, check)
  })

  data.table::fwrite(data.table::rbindlist(year_reports), CONFIG$report_path)
  say("\nAll stopping checks passed. Year report: ", CONFIG$report_path)

  invisible(year_reports)
}

if (sys.nframe() == 0L) main()
