# ==============================================================================
# Surfers Against Sewage (SAS) Alerts: Cleaning and Notification Reconstruction
# ==============================================================================
#
# Purpose: Clean the Surfers Against Sewage (SAS) spill records and work out
#          which spills triggered a push notification in its Safer Seas and
#          Rivers Service (SSRS) app, and how many went out each month.
#
# Author: Thoriq Akbar
# Date: 2026-11-02
# Date Modified: 2026-12-24
#
# Inputs:
#   - data/raw/sas/spilldata.csv
#   - data/raw/sas/notifications sent.csv
#   - data/raw/sas/ssrs_location_subs.csv
#   - data/raw/sas/alerts_since_2019_annual_summary.xlsx
#   - data/raw/shapefiles/UK_Nations/CTRY_DEC_2024_UK_BGC.shp
#
# Outputs:
#   - data/processed/sas/sas_locations.parquet
#   - data/processed/sas/sas_spills.parquet
#   - data/processed/sas/sas_notifications.parquet
#   - data/processed/sas/sas_notifications_codebook.parquet
#   - data/processed/sas/sas_notifications_sent.parquet
#   - data/processed/sas/sas_location_year.parquet
#   - data/processed/sas/sas_national_monthly.parquet
#   - output/tables/sas_validation_sent_monthly.csv
#   - output/tables/sas_validation.csv
#   - output/tables/sas_validation_input_annual.csv
#   - output/log/clean_sas_alerts.log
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
  "dplyr",
  "glue",
  "here",
  "logger",
  "purrr",
  "readr",
  "readxl",
  "sf",
  "tidyr"
)

LOG_FILE <- here::here("output", "log", "clean_sas_alerts.log")

check_required_packages(REQUIRED_PACKAGES)


# Configuration
############################################################

CONFIG <- list(
  path_spills = here::here("data", "raw", "sas", "spilldata.csv"),
  path_sent = here::here("data", "raw", "sas", "notifications sent.csv"),
  path_register = here::here("data", "raw", "sas", "ssrs_location_subs.csv"),
  path_annual = here::here(
    "data", "raw", "sas", "alerts_since_2019_annual_summary.xlsx"
  ),
  path_nations = here::here(
    "data", "raw", "shapefiles", "UK_Nations", "CTRY_DEC_2024_UK_BGC.shp"
  ),
  processed_dir = here::here("data", "processed", "sas"),
  tables_dir = here::here("output", "tables"),
  base_year = 2021L,
  # SAS keeps an alert live for 48 hours after a discharge ends (SAS Data HQ)
  alert_live_hours = 48,
  # Southern Water alerts come from a tidal model, not from discharge times. The
  # 24h window is inferred from its sent alerts: no gap is below 24h, and the
  # rule closely reproduces the number sent.
  last_notification_hours_by_company = c("Southern Water" = 24),
  # The codebook counts 48 hours from the last alert sent. Applied to every
  # location and saved as a robustness series
  codebook_window_hours = 48,
  # Yorkshire Water alerts only on discharges of 5 minutes or more (Data HQ).
  # Wessex Water also has thresholds, but they are not published.
  min_duration_minutes_by_company = c("Yorkshire Water" = 5),
  # SAS codes one unknown end time as year 2424 (codebook)
  end_time_cap = as.POSIXct("2100-01-01", tz = "UTC"),
  # Recorded durations over 30 days mostly contain other spills at the same
  # location and would silence it for months, so their end is treated as unknown
  max_duration_hours = 720,
  match_tolerance_hours = 12,
  # First day of the sent log (codebook)
  sent_start = as.POSIXct("2024-09-24 00:00", tz = "UTC"),
  scopes = list(
    england = "England",
    england_wales = c("England", "Wales")
  )
)

# Names in the sent log that differ from the SSRS register, mapped by hand. Four
# Thames river sites (e.g. Oxford) are not in the register and stay unmatched.
SENT_NAME_CROSSWALK <- c(
  "spittal beach" = "Spittal",
  "porthkidney sands" = "Porthkidney",
  "seaham hall" = "Seaham Hall Beach",
  "par sands" = "Par Sands Beach",
  "southend jubilee beach" = "Southend Jubilee",
  "southend chalkwell beach" = "Southend Chalkwell",
  "southend leigh bell wharf" = "Leigh Bell Wharf",
  "paignton paignton sands" = "Paignton Sands",
  "marske" = "Marske Sands",
  "lowestoft north" = "Lowestoft (North of Claremont Pier)",
  "lowestoft south" = "Lowestoft (South of Claremont Pier)",
  "hove lawn" = "Hove",
  "friars cliff christchurch" = "Christchurch Friars Cliff",
  "avon beach christchurch" = "Christchurch Avon Beach",
  "shore road beach poole" = "Poole Shore Road Beach",
  "branksome chine poole" = "Poole Branksome Chine",
  "hengistbury west bournemouth" = "Bournemouth Hengistbury West",
  "windermere lake fell foot" = "Windermere (Fellfoot)",
  "minehead" = "Minehead Terminus",
  "ingoldmells" = "Ingoldmells South",
  "botany bay" = "Botany Bay (Broadstairs)",
  "joss bay" = "Joss Bay (Broadstairs)",
  "stone bay" = "Broadstairs (Stone Bay)",
  "margate bay" = "Margate The Bay",
  "ramsgate western undercliff" = "Ramsgate Western Undercliffe",
  "llandeilo" = "Llandeilo Swing Bridge",
  "uphill slipway wsm" = "Weston-super-Mare Uphill Slipway",
  "weston super mare" = "Weston Main",
  "gt yarmouth pier" = "Great Yarmouth Pier",
  "river fowey at lostwithiel" = "Lostwithiel River Fowey",
  # Told apart by company: Wessex Water (Dorset) and Southern Water (Westgate)
  "west bay" = "West Bay (West)",
  "west bay east" = "West Bay (Westgate)"
)


# Setup Functions
############################################################

initialise_environment <- function() {
  suppressPackageStartupMessages(library(dplyr))
}

initialise_logging <- function() {
  setup_logging(log_file = LOG_FILE, console = interactive(), threshold = "INFO")
  logger::log_info("Logging to {LOG_FILE}")
  logger::log_info("Script started at {Sys.time()}")
}


# Helper Functions
############################################################

#' Normalise SSRS location names so the three SAS files can be joined
#' @param x Character vector of location names
#' @return Lower-case names with punctuation and spacing standardised
normalise_location_name <- function(x) {
  x <- tolower(trimws(x))
  x <- gsub("['’]", "", x)
  x <- gsub("&", " and ", x, fixed = TRUE)
  x <- gsub("[(),.-]", " ", x)
  gsub("\\s+", " ", trimws(x))
}

#' Month index used across the project (Jan 2021 = 1)
#' @param time POSIXct vector
#' @return Integer month_id
to_month_id <- function(time) {
  year <- as.integer(format(time, "%Y"))
  month <- as.integer(format(time, "%m"))
  (year - CONFIG$base_year) * 12L + month
}


# Notification Rules
############################################################

# Both notification rules are recursive, so they cannot be written with lag().
# Worked examples: scripts/R/testing/test_sas_notification_rules.R

#' Flag spills that notify under the time-since-last-notification rule
#'
#' A spill notifies if at least `window_hours` have passed since the last
#' notification (not the last spill). Used for Southern Water and for the
#' codebook series.
#'
#' @param time Numeric event times in seconds, sorted ascending, one location
#' @param window_hours Suppression window in hours
#' @return Logical vector, TRUE where a notification is sent
flag_notifications <- function(time, window_hours) {
  window_sec <- window_hours * 3600
  sent <- logical(length(time))
  last_sent <- -Inf
  for (i in seq_along(time)) {
    if (time[i] - last_sent >= window_sec) {
      sent[i] <- TRUE
      last_sent <- time[i]
    }
  }
  sent
}

#' Flag spills that notify under the end-based rule
#'
#' An alert is live until `window_hours` after a spill ends. A spill notifies
#' only if it starts while no alert is live, and every spill extends the alert.
#'
#' @param start Numeric start times in seconds, sorted ascending, one location
#' @param end Numeric end times in seconds (end >= start, start if unknown)
#' @param window_hours Hours an alert stays live after a spill ends
#' @return Logical vector, TRUE where a notification is sent
flag_notifications_end_based <- function(start, end,
                                         window_hours = CONFIG$alert_live_hours) {
  window_sec <- window_hours * 3600
  sent <- logical(length(start))
  live_until <- -Inf
  for (i in seq_along(start)) {
    if (start[i] >= live_until) {
      sent[i] <- TRUE
    }
    # A long spill can outlast a later short one
    live_until <- max(live_until, end[i] + window_sec)
  }
  sent
}

#' Apply the end-based rule to the eligible spills of one location
#'
#' Spills below a company's duration threshold trigger no alert, so they neither
#' notify nor keep an alert live.
#'
#' @param start,end POSIXct spill start and end, sorted by start
#' @param eligible Logical, TRUE for spills that pass the duration threshold
#' @return Logical vector aligned with the inputs, FALSE for ineligible spills
flag_end_based_within_location <- function(start, end, eligible) {
  out <- logical(length(start))
  out[eligible] <- flag_notifications_end_based(
    as.numeric(start[eligible]), as.numeric(end[eligible])
  )
  out
}


# Data Loading Functions
############################################################

#' Load the SSRS location register and attach the UK nation of each location
#' @return Tibble with one row per location (location_key unique)
load_location_register <- function() {
  register <- readr::read_csv(CONFIG$path_register, show_col_types = FALSE) |>
    transmute(
      location_name = trimws(Title),
      location_key = normalise_location_name(Title),
      lat = Lat,
      lon = Lon,
      water_company_register = trimws(`Water Company`),
      bathing_water = trimws(`Bathing water`) == "Y",
      subs_2026 = Subs
    )
  stopifnot(!anyDuplicated(register$location_key))

  # Bathing waters can fall just outside the coastline: use the nearest nation
  nations <- sf::st_read(CONFIG$path_nations, quiet = TRUE) |>
    sf::st_transform(27700)
  points <- sf::st_as_sf(register, coords = c("lon", "lat"), crs = 4326) |>
    sf::st_transform(27700)
  nearest <- sf::st_nearest_feature(points, nations)
  register$country <- nations$CTRY24NM[nearest]

  country_n <- table(register$country)
  logger::log_info(
    "Location register: {nrow(register)} locations, ",
    "{paste(names(country_n), country_n, sep = '=', collapse = ', ')}"
  )
  register
}

#' Load and clean the SAS spill-event extract
#' @param register Output of load_location_register()
#' @return Tibble with one row per distinct spill event x location
load_spills <- function(register) {
  raw <- readr::read_csv(
    CONFIG$path_spills,
    col_types = readr::cols(.default = "c"),
    show_col_types = FALSE
  )
  logger::log_info("spilldata rows as received: {nrow(raw)}")

  # Exact duplicates on every field would count as separate spills
  spills <- distinct(raw)
  logger::log_info("Dropped {nrow(raw) - nrow(spills)} exact duplicate rows")

  # Read as UTC: agrees with SAS's Unix time (strdate) for most rows and avoids
  # NA at the spring clock change
  spills <- spills |>
    mutate(
      spill_start = as.POSIXct(spilldate, tz = "UTC", format = "%Y-%m-%d %H:%M"),
      location_key = normalise_location_name(bathing_water),
      water_company = trimws(water_company),
      month_id = to_month_id(spill_start),
      year = as.integer(format(spill_start, "%Y"))
    )
  stopifnot(!anyNA(spills$spill_start))

  spills <- spills |>
    mutate(
      spill_end = as.POSIXct(spillenddate, tz = "UTC", format = "%Y-%m-%d %H:%M"),
      strend_time = na_if(as.numeric(strend), 0),
      # SAS gives the end twice, as text and as Unix time: use Unix if no text
      spill_end = coalesce(spill_end, as.POSIXct(strend_time, tz = "UTC")),
      spill_end = if_else(spill_end > CONFIG$end_time_cap,
                          as.POSIXct(NA, tz = "UTC"), spill_end),
      negative_duration = !is.na(spill_end) & spill_end < spill_start,
      spill_end = if_else(negative_duration, spill_start, spill_end),
      duration_hours = as.numeric(difftime(spill_end, spill_start, units = "hours")),
      implausible_end = !is.na(duration_hours) &
        duration_hours > CONFIG$max_duration_hours,
      spill_end = if_else(implausible_end, as.POSIXct(NA, tz = "UTC"), spill_end),
      duration_hours = if_else(implausible_end, NA_real_, duration_hours)
    )
  logger::log_info(
    "Spill end times: {sum(is.na(spills$spill_end))} missing ",
    "({round(100 * mean(is.na(spills$spill_end)), 1)}%), ",
    "{sum(spills$negative_duration)} negative durations set to zero, ",
    "{sum(spills$implausible_end)} ends over {CONFIG$max_duration_hours}h set to missing"
  )

  spills <- spills |>
    left_join(
      select(register, location_key, location_name, country),
      by = "location_key"
    )
  logger::log_info(
    "Spill rows without a register match: {sum(is.na(spills$country))}"
  )

  spills |>
    select(
      location_key, location_name, country, water_company,
      spill_start, spill_end, duration_hours, month_id, year
    )
}

#' Load the log of notifications actually sent
#' @param register Output of load_location_register()
#' @return Tibble with one row per sent notification
load_sent_notifications <- function(register) {
  raw <- readr::read_csv(CONFIG$path_sent, show_col_types = FALSE)
  sent <- distinct(raw) |>
    mutate(
      location_key = normalise_location_name(beach),
      location_key = coalesce(
        normalise_location_name(SENT_NAME_CROSSWALK[location_key]),
        location_key
      ),
      sent_time = as.POSIXct(datesent, tz = "UTC", format = "%Y-%m-%d %H:%M"),
      water_company = trimws(company_name),
      month_id = to_month_id(sent_time)
    )
  stopifnot(!anyNA(sent$sent_time))

  unmatched <- sent |> filter(!location_key %in% register$location_key)
  logger::log_info(
    "notifications_sent: {nrow(raw)} rows, {nrow(raw) - nrow(sent)} exact duplicates dropped, ",
    "{nrow(unmatched)} rows ({n_distinct(unmatched$location_key)} names) unmatched to register"
  )

  sent |>
    left_join(select(register, location_key, country), by = "location_key") |>
    select(location_key, country, water_company, sent_time, month_id)
}

#' Load SAS's annual location-level alert counts
#' @param register Output of load_location_register()
#' @return Tibble with one row per location x year
load_annual_summary <- function(register) {
  annual <- readxl::read_excel(CONFIG$path_annual, sheet = "Alerts Per Location") |>
    transmute(
      sas_location_id = as.integer(locationid),
      location_key = normalise_location_name(Column1),
      year = as.integer(year),
      spills_annual = spills,
      prfs_annual = prfs,
      abnormal_annual = abnormal
    ) |>
    left_join(
      select(register, location_key, country, water_company_register),
      by = "location_key"
    )
  stopifnot(!anyDuplicated(annual[c("sas_location_id", "year")]))

  logger::log_info(
    "Annual summary: {nrow(annual)} location-years, ",
    "{n_distinct(annual$sas_location_id)} locations, ",
    "{sum(is.na(annual$country))} rows unmatched to register ",
    "({sum(is.na(annual$location_key))} without a location name)"
  )
  annual
}


# Data Processing Functions
############################################################

#' Reconstruct which spills triggered a subscriber notification
#' @param spills Output of load_spills()
#' @return spills with `location_company` (company reporting most spills at the
#'   location), `eligible` (spill passes the company's duration threshold),
#'   `notified` (spill triggers a notification), and `notified_codebook` (the
#'   same under the codebook rule, which has no duration threshold)
reconstruct_notifications <- function(spills) {
  # An alert belongs to a location, so each location follows the rule of the
  # company with most spills there.
  location_company <- spills |>
    count(location_key, water_company) |>
    arrange(location_key, desc(n), water_company) |>
    distinct(location_key, .keep_all = TRUE) |>
    select(location_key, location_company = water_company)

  spills <- spills |>
    left_join(location_company, by = "location_key") |>
    mutate(
      min_duration_hours = coalesce(
        unname(CONFIG$min_duration_minutes_by_company[location_company]), 0
      ) / 60,
      # Spills of unknown or zero duration (end = start) stay eligible
      eligible = is.na(duration_hours) | duration_hours == 0 |
        duration_hours >= min_duration_hours,
      # Unknown end: assume the spill ends when it starts (live 48h from start)
      live_from = coalesce(spill_end, spill_start)
    ) |>
    # Same start: longest spill first, so file order does not matter
    arrange(location_key, spill_start, desc(live_from)) |>
    group_by(location_key) |>
    mutate(
      notified = if (first(location_company) %in% names(CONFIG$last_notification_hours_by_company)) {
        flag_notifications(
          as.numeric(spill_start),
          CONFIG$last_notification_hours_by_company[[first(location_company)]]
        )
      } else {
        flag_end_based_within_location(spill_start, live_from, eligible)
      },
      notified_codebook = flag_notifications(
        as.numeric(spill_start), CONFIG$codebook_window_hours
      )
    ) |>
    ungroup()

  southern_rule <- names(CONFIG$last_notification_hours_by_company)
  logger::log_info(
    "{sum(!spills$eligible)} spills below company duration thresholds, ",
    "{sum(is.na(spills$spill_end))} spills without an end use start + {CONFIG$alert_live_hours}h, ",
    "time-since-last-notification rule for {paste(southern_rule, collapse = ', ')} locations"
  )
  select(spills, -live_from, -min_duration_hours)
}

#' Compare reconstructed and sent notifications over the overlap window
#' @param spills Output of reconstruct_notifications()
#' @param sent Output of load_sent_notifications()
#' @return List with `monthly` (counts by month and company) and `summary`
#'   (counts and match rates, overall and by company)
validate_against_sent <- function(spills, sent) {
  window_end <- min(max(spills$spill_start), max(sent$sent_time))
  recon <- spills |>
    filter(
      notified,
      spill_start >= CONFIG$sent_start,
      spill_start <= window_end
    ) |>
    transmute(location_key, water_company, time = spill_start, month_id)
  sent <- sent |> filter(sent_time <= window_end) |>
    transmute(location_key, water_company, time = sent_time, month_id)

  monthly <- full_join(
    count(recon, month_id, water_company, name = "n_reconstructed"),
    count(sent, month_id, water_company, name = "n_sent"),
    by = c("month_id", "water_company")
  ) |>
    mutate(across(c(n_reconstructed, n_sent), ~ tidyr::replace_na(.x, 0L))) |>
    arrange(month_id, water_company)

  # Matched if the other set has a notification at the same location within the
  # tolerance, because sent alerts lag spill starts.
  tol <- CONFIG$match_tolerance_hours * 3600
  has_neighbour <- function(from, to) {
    to_by_loc <- split(as.numeric(to$time), to$location_key)
    purrr::map2_lgl(from$location_key, as.numeric(from$time), function(loc, t) {
      x <- to_by_loc[[loc]]
      !is.null(x) && any(abs(x - t) <= tol)
    })
  }
  recon$matched <- has_neighbour(recon, sent)
  sent$matched <- has_neighbour(sent, recon)
  add_total <- function(x) bind_rows(mutate(x, water_company = "All"), x)

  match_summary <- full_join(
    add_total(recon) |>
      summarise(n_reconstructed = n(), precision = mean(matched), .by = water_company),
    add_total(sent) |>
      summarise(n_sent = n(), recall = mean(matched), .by = water_company),
    by = "water_company"
  ) |>
    mutate(ratio = n_reconstructed / n_sent) |>
    arrange(water_company != "All", water_company) |>
    select(water_company, n_reconstructed, n_sent, ratio, recall, precision)

  logger::log_info(
    "Validation {format(CONFIG$sent_start)} to {format(window_end)}: ",
    "reconstructed {nrow(recon)} vs sent {nrow(sent)}, within +/-{CONFIG$match_tolerance_hours}h ",
    "recall {round(100 * match_summary$recall[1], 1)}%, ",
    "precision {round(100 * match_summary$precision[1], 1)}%"
  )

  list(monthly = monthly, summary = match_summary)
}

#' Compare spill events in spilldata with SAS's annual counts
#' @param spills Output of reconstruct_notifications()
#' @param annual Output of load_annual_summary()
#' @return Tibble by year x water company
compare_input_to_annual <- function(spills, annual) {
  spill_year <- spills |>
    filter(year %in% annual$year) |>
    count(location_key, year, name = "spills_spilldata")

  # full_join keeps spills at locations the workbook lacks
  annual |>
    filter(!is.na(location_key)) |>
    full_join(spill_year, by = c("location_key", "year")) |>
    mutate(across(c(spills_spilldata, spills_annual), ~ tidyr::replace_na(.x, 0))) |>
    group_by(year, water_company = water_company_register) |>
    summarise(
      n_locations = n(),
      spills_annual = sum(spills_annual, na.rm = TRUE),
      spills_spilldata = sum(spills_spilldata),
      prfs_annual = sum(prfs_annual, na.rm = TRUE),
      .groups = "drop"
    ) |>
    mutate(coverage = spills_spilldata / spills_annual)
}

#' Build the national monthly notification series for one geographic scope
#' @param spills Output of reconstruct_notifications()
#' @param countries Countries included in the scope
#' @param scope_name Label stored in the output
#' @return Tibble with one row per month_id
build_national_monthly <- function(spills, countries, scope_name) {
  monthly <- spills |>
    filter(country %in% countries) |>
    summarise(
      notif_count = sum(notified),
      notif_count_codebook = sum(notified_codebook),
      .by = month_id
    )

  tibble(month_id = seq(min(monthly$month_id), max(monthly$month_id))) |>
    left_join(monthly, by = "month_id") |>
    mutate(
      year = CONFIG$base_year + (month_id - 1L) %/% 12L,
      scope = scope_name,
      across(c(notif_count, notif_count_codebook), ~ coalesce(.x, 0L)),
      # Cumulative from Jan 2021 (month_id 1), NA before
      cumulative_notif = cumsum(if_else(month_id >= 1L, notif_count, 0L)),
      cumulative_notif = if_else(month_id >= 1L, as.numeric(cumulative_notif), NA_real_),
      log_cumulative_notif = if_else(cumulative_notif > 0, log(cumulative_notif), NA_real_)
    ) |>
    relocate(year, scope, .after = month_id)
}


# Export Functions
############################################################

#' Write processed parquet files and validation tables
write_outputs <- function(register, spills, sent, annual, national,
                          validation, input_check) {
  dir.create(CONFIG$processed_dir, recursive = TRUE, showWarnings = FALSE)
  dir.create(CONFIG$tables_dir, recursive = TRUE, showWarnings = FALSE)

  outputs <- list(
    sas_locations = register,
    sas_spills = spills,
    sas_notifications = spills |>
      filter(notified) |>
      select(location_key, location_name, country, water_company,
             notif_time = spill_start, month_id, year),
    sas_notifications_codebook = spills |>
      filter(notified_codebook) |>
      select(location_key, location_name, country, water_company,
             notif_time = spill_start, month_id, year),
    sas_notifications_sent = sent,
    sas_location_year = annual,
    sas_national_monthly = national
  )
  for (name in names(outputs)) {
    path <- file.path(CONFIG$processed_dir, paste0(name, ".parquet"))
    arrow::write_parquet(outputs[[name]], path)
    logger::log_info("Wrote {path} ({nrow(outputs[[name]])} rows)")
  }

  readr::write_csv(
    relocate(validation$monthly, n_sent, .after = water_company),
    file.path(CONFIG$tables_dir, "sas_validation_sent_monthly.csv")
  )
  readr::write_csv(
    validation$summary,
    file.path(CONFIG$tables_dir, "sas_validation.csv")
  )
  readr::write_csv(
    input_check,
    file.path(CONFIG$tables_dir, "sas_validation_input_annual.csv")
  )
  logger::log_info("Wrote validation tables to {CONFIG$tables_dir}")
}


# Main Execution
############################################################

main <- function() {
  initialise_environment()
  initialise_logging()

  register <- load_location_register()
  spills <- load_spills(register) |> reconstruct_notifications()
  logger::log_info(
    "Reconstructed {sum(spills$notified)} notifications from {nrow(spills)} spill events ",
    "({sum(spills$notified_codebook)} under the codebook rule)"
  )

  sent <- load_sent_notifications(register)
  validation <- validate_against_sent(spills, sent)

  annual <- load_annual_summary(register)
  input_check <- compare_input_to_annual(spills, annual)

  national <- purrr::imap(
    CONFIG$scopes,
    ~ build_national_monthly(spills, .x, .y)
  ) |>
    bind_rows()

  write_outputs(register, spills, sent, annual, national, validation, input_check)
  logger::log_info("Script finished at {Sys.time()}")

  invisible(NULL)
}

if (sys.nframe() == 0) {
  main()
}
