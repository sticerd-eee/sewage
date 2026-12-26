# ==============================================================================
# Prior-Exposure Producer Contract Tests
# ==============================================================================
#
# Focused, deterministic contracts shared by the sale and rental builders.
# Source each producer in its own environment because the scripts intentionally
# use the same CONFIG and function names.
# Run from the repository root with plain Rscript.
#
# ==============================================================================

suppressPackageStartupMessages({
  library(arrow)
  library(data.table)
  library(dplyr)
  library(here)
  library(tibble)
})

source(here::here("scripts", "R", "utils", "site_group_utils.R"))
source(here::here("scripts", "R", "utils", "dataset_publication_utils.R"))
source(here::here("scripts", "R", "utils", "prior_exposure_utils.R"))

assert_streaming_seam_exists <- exists("prior_exposure_stream", mode = "function")

assert_true <- function(condition, message) {
  if (!isTRUE(condition)) stop(message, call. = FALSE)
}

assert_identical <- function(actual, expected, message) {
  if (!identical(actual, expected)) {
    stop(
      message,
      "\nActual: ", paste(capture.output(str(actual)), collapse = " "),
      "\nExpected: ", paste(capture.output(str(expected)), collapse = " "),
      call. = FALSE
    )
  }
}

assert_error_contains <- function(expression, expected, message) {
  error_message <- tryCatch(
    {
      force(expression)
      NA_character_
    },
    error = function(error) conditionMessage(error)
  )
  if (is.na(error_message) || !grepl(expected, error_message, fixed = TRUE)) {
    stop(message, "\nActual error: ", error_message, call. = FALSE)
  }
}

# The standalone ID-artifact verifier must prove exact referential integrity in
# bounded Arrow batches without loading a large artifact's full ID column.
match_rate_env <- new.env(parent = globalenv())
sys.source(
  here::here("scripts", "R", "testing", "verify_id_artifact_match_rates.R"),
  envir = match_rate_env
)
match_rate_root <- tempfile("id-match-rate-contract-")
dir.create(match_rate_root, recursive = TRUE)
match_source_path <- file.path(match_rate_root, "source.parquet")
match_good_path <- file.path(match_rate_root, "good.parquet")
match_bad_path <- file.path(match_rate_root, "bad.parquet")
arrow::write_parquet(
  tibble(house_id = c("01leadingzero", "02stablehash")),
  match_source_path
)
arrow::write_parquet(
  tibble(house_id = c("01leadingzero", "01leadingzero", "02stablehash")),
  match_good_path
)
arrow::write_parquet(
  tibble(house_id = c("01leadingzero", "stale-id")),
  match_bad_path
)
match_good <- match_rate_env$verify_id_artifact(
  "fixture-good", match_good_path, "house_id",
  match_rate_env$read_unique_source_ids(match_source_path, "house_id")
)
assert_identical(match_good$match_rate, 1, "The match-rate verifier must report exact 100% integrity.")
assert_identical(match_good$id_type, "string", "The verifier must enforce utf8 artifact IDs.")
assert_error_contains(
  match_rate_env$verify_id_artifacts(
    list(list(
      name = "fixture-bad", artifact_path = match_bad_path,
      source_path = match_source_path, id = "house_id"
    )),
    required_match_rate = 1
  ),
  "below required 100%",
  "The standalone verifier must fail on one stale artifact ID."
)

expected_contract_failures <- character()
record_expected_contract_failure <- function(label, expression) {
  tryCatch(
    force(expression),
    error = function(error) {
      expected_contract_failures <<- c(
        expected_contract_failures,
        paste0(label, ": ", conditionMessage(error))
      )
    }
  )
  invisible(NULL)
}

source_prior_exposure_producer <- function(path) {
  parse(file = here::here(path))
  producer_env <- new.env(parent = globalenv())
  sys.source(here::here(path), envir = producer_env)
  producer_env
}

collect_prior_exposure_fixture <- function(producer_env, data) {
  transaction_ids <- data$transaction_dt$transaction_id
  starts <- seq.int(1L, length(transaction_ids), by = data$config$chunk_size)
  chunks <- lapply(starts, function(start) {
    end <- min(start + data$config$chunk_size - 1L, length(transaction_ids))
    producer_env$process_chunk(transaction_ids[start:end], data)
  })
  data.table::rbindlist(chunks, use.names = TRUE)
}

write_rental_fixture <- function(root) {
  dir.create(file.path(root, "transactions"), recursive = TRUE, showWarnings = FALSE)
  dir.create(file.path(root, "proximity"), recursive = TRUE, showWarnings = FALSE)
  event_dir <- file.path(root, "spills", "matched_events")
  dir.create(event_dir, recursive = TRUE, showWarnings = FALSE)

  arrow::write_parquet(
    tibble(
      rental_id = "001",
      listing_price = 1200,
      rented_est = as.Date("2024-03-15")
    ),
    file.path(root, "transactions", "rentals.parquet")
  )
  arrow::write_parquet(
    tibble(rental_id = "001", site_id = 10L, distance_m = 100),
    file.path(root, "proximity", "rentals_site_group_pairs_within_10km.parquet")
  )
  arrow::write_parquet(
    tibble(
      site_id = c(10L, 10L),
      start_time = as.POSIXct(
        c("2024-03-14 18:00:00", "2024-03-15 00:00:00"),
        tz = "UTC"
      ),
      end_time = as.POSIXct(
        c("2024-03-15 06:00:00", "2024-03-15 01:00:00"),
        tz = "UTC"
      ),
      year = c(2024L, 2024L)
    ),
    file.path(event_dir, "spill_events_matched.parquet")
  )
  arrow::write_parquet(
    tidyr::expand_grid(site_id = 10L, year = 2021:2024) |>
      mutate(
        water_company = "Test Water",
        annual_status = "reported_positive",
        matched_event_count = 1L
      ),
    file.path(event_dir, "site_group_crosswalk.parquet")
  )

  invisible(root)
}

assert_rental_time_contract <- function(producer_env, fixture_root, label) {
  producer_env$CONFIG$processed_dir <- fixture_root
  producer_env$CONFIG$site_group_crosswalk_path <- file.path(
    fixture_root,
    "spills", "matched_events",
    "site_group_crosswalk.parquet"
  )

  data <- producer_env$load_data()
  rented_est <- data$rental_dt$rented_est
  expected_endpoint <- as.POSIXct("2024-03-15 00:00:00", tz = "UTC")

  assert_true(
    inherits(rented_est, "POSIXct"),
    paste(label, "must normalize collected rented_est to POSIXct")
  )
  assert_identical(
    attr(rented_est, "tzone"),
    "UTC",
    paste(label, "must normalize collected rented_est to UTC")
  )
  assert_identical(
    rented_est,
    expected_endpoint,
    paste(label, "must preserve rental Date as UTC midnight")
  )

  joined <- producer_env$create_joined_events("001", data)
  assert_identical(
    nrow(joined$events_dt),
    1L,
    paste(label, "must retain only the event overlapping the exclusive cutoff")
  )
  assert_identical(
    joined$events_dt$clipped_end,
    expected_endpoint,
    paste(label, "must clamp the overlapping event to rental midnight UTC")
  )
  assert_true(
    all(joined$events_dt$start_time < expected_endpoint),
    paste(label, "must exclude events starting exactly at the endpoint")
  )
  assert_true(
    !"cutoff_year" %in% names(joined$events_dt),
    paste(label, "must remove cutoff_year before event reducers")
  )

  sale_timestamp <- as.POSIXct("2024-03-15 00:00:00", tz = "UTC")
  expected_days <- as.integer(difftime(
    sale_timestamp,
    producer_env$CONFIG$window_start,
    units = "days"
  ))
  rental_days <- producer_env$get_rental_metadata(data$rental_dt)$n_days_in_window
  assert_identical(
    rental_days,
    expected_days,
    paste(label, "rental and isomorphic UTC sale windows must have equal length")
  )
}

assert_true(
  !"package:lubridate" %in% search(),
  "The clean-namespace fixture must run without lubridate attached"
)
source(here::here("scripts", "R", "utils", "spill_aggregation_utils.R"))

# Standard entrypoint contracts -----------------------------------------------

entrypoint_specs <- list(
  sale_site = list(
    path = file.path(
      "scripts", "R", "06_analysis_datasets", "house_spill_prior_to_sale.R"
    ),
    market = "sale", grain = "site",
    input = file.path("transactions", "sales.parquet"),
    lookup = file.path("proximity", "sales_site_group_pairs_within_10km.parquet"),
    output = file.path(
      "data", "processed", "analysis_datasets", "cross_section",
      "sales", "prior_to_sale_site_group_pairs"
    ),
    log = file.path("output", "log", "house_site_prior_to_sale.log"),
    chunk_size = 10000, create = "create_prior_to_sale_db"
  ),
  rental_site = list(
    path = file.path(
      "scripts", "R", "06_analysis_datasets", "rental_spill_prior_to_rental.R"
    ),
    market = "rental", grain = "site",
    input = file.path("transactions", "rentals.parquet"),
    lookup = file.path("proximity", "rentals_site_group_pairs_within_10km.parquet"),
    output = file.path(
      "data", "processed", "analysis_datasets", "cross_section",
      "rentals", "prior_to_rental_site_group_pairs"
    ),
    log = file.path("output", "log", "rental_spill_prior_to_rental.log"),
    chunk_size = 10000, create = "create_prior_to_rental_db"
  ),
  sale_radius = list(
    path = file.path(
      "scripts", "R", "06_analysis_datasets", "cross_section_prior_to_sale.R"
    ),
    market = "sale", grain = "radius",
    input = file.path("transactions", "sales.parquet"),
    lookup = file.path("proximity", "sales_site_group_pairs_within_10km.parquet"),
    output = file.path(
      "data", "processed", "analysis_datasets", "cross_section", "sales", "prior_to_sale"
    ),
    log = file.path("output", "log", "cross_section_prior_to_sale.log"),
    chunk_size = 100000, create = "create_prior_to_sale_db"
  ),
  rental_radius = list(
    path = file.path(
      "scripts", "R", "06_analysis_datasets", "cross_section_prior_to_rental.R"
    ),
    market = "rental", grain = "radius",
    input = file.path("transactions", "rentals.parquet"),
    lookup = file.path("proximity", "rentals_site_group_pairs_within_10km.parquet"),
    output = file.path(
      "data", "processed", "analysis_datasets", "cross_section", "rentals", "prior_to_rental"
    ),
    log = file.path("output", "log", "cross_section_prior_to_rental.log"),
    chunk_size = 100000, create = "create_prior_to_rental_db"
  )
)

for (label in names(entrypoint_specs)) {
  spec <- entrypoint_specs[[label]]
  producer_env <- source_prior_exposure_producer(spec$path)
  contract <- producer_env$prior_exposure_variant(
    producer_env$CONFIG$market,
    producer_env$CONFIG$grain
  )

  assert_identical(
    producer_env$CONFIG$market, spec$market,
    paste(label, "must configure the correct market")
  )
  assert_identical(
    producer_env$CONFIG$grain, spec$grain,
    paste(label, "must configure the correct output grain")
  )
  assert_identical(
    contract$input, spec$input,
    paste(label, "must resolve the established transaction input")
  )
  assert_identical(
    contract$lookup, spec$lookup,
    paste(label, "must resolve the established lookup input")
  )
  assert_identical(
    producer_env$CONFIG$output_path, here::here(spec$output),
    paste(label, "must preserve the canonical output path")
  )
  assert_identical(
    producer_env$LOG_FILE, here::here(spec$log),
    paste(label, "must preserve its log identity")
  )
  assert_identical(
    producer_env$CONFIG$log_file, producer_env$LOG_FILE,
    paste(label, "must expose its log path through CONFIG")
  )
  assert_identical(
    producer_env$CONFIG$radius_thresholds, c(250, 500, 1000),
    paste(label, "must preserve the configured radii")
  )
  assert_identical(
    producer_env$CONFIG$chunk_size, spec$chunk_size,
    paste(label, "must preserve the configured chunk size")
  )
  assert_error_contains(
    producer_env$check_required_packages("definitely_not_a_real_r_package"),
    "`rv sync`",
    paste(label, "missing dependencies must use shared rv sync guidance")
  )

  load_call <- NULL
  producer_env$prior_exposure_load_data <- function(config, market, grain) {
    load_call <<- list(config = config, market = market, grain = grain)
    "loaded"
  }
  assert_identical(
    producer_env$load_data(), "loaded",
    paste(label, "load wrapper must return the shared loader result")
  )
  assert_identical(
    load_call$market, spec$market,
    paste(label, "load wrapper must delegate the configured market")
  )
  assert_identical(
    load_call$grain, spec$grain,
    paste(label, "load wrapper must delegate the configured grain")
  )

  stream_call <- NULL
  producer_env$prior_exposure_stream <- function(data, output_path) {
    stream_call <<- list(data = data, output_path = output_path)
    invisible(output_path)
  }
  fixture_token <- structure(list(label = label), class = "fixture_token")
  stream_result <- producer_env[[spec$create]](fixture_token)
  assert_identical(
    stream_call$data, fixture_token,
    paste(label, "publication wrapper must pass the loaded fixture unchanged")
  )
  assert_identical(
    stream_call$output_path, here::here(spec$output),
    paste(label, "publication wrapper must delegate the canonical output")
  )
  assert_identical(
    stream_result, here::here(spec$output),
    paste(label, "publication wrapper must return the shared stream result")
  )
}

scoped_entrypoint_text <- paste(vapply(
  entrypoint_specs,
  function(spec) paste(readLines(here::here(spec$path), warn = FALSE), collapse = "\n"),
  character(1)
), collapse = "\n")
spill_utility_text <- paste(readLines(
  here::here("scripts", "R", "utils", "spill_aggregation_utils.R"),
  warn = FALSE
), collapse = "\n")
assert_true(
  !grepl("install.packages\\(", paste(scoped_entrypoint_text, spill_utility_text)),
  "Prior-exposure entrypoints and spill utilities must never install packages at runtime"
)
assert_true(
  !grepl('"fs"|library\\(fs\\)', scoped_entrypoint_text),
  "Prior-exposure entrypoints must not retain the unused fs dependency"
)
assert_true(
  grepl("`rv sync`", spill_utility_text, fixed = TRUE),
  "The spill utility must direct missing dependencies to rv sync"
)

fixture_root <- tempfile("prior-exposure-contract-")
dir.create(fixture_root, recursive = TRUE)
write_rental_fixture(fixture_root)

producer_paths <- c(
  rental_site = file.path(
    "scripts", "R", "06_analysis_datasets",
    "rental_spill_prior_to_rental.R"
  ),
  rental_radius = file.path(
    "scripts", "R", "06_analysis_datasets",
    "cross_section_prior_to_rental.R"
  )
)

producer_envs <- lapply(producer_paths, source_prior_exposure_producer)
for (label in names(producer_envs)) {
  assert_rental_time_contract(producer_envs[[label]], fixture_root, label)
}

write_prefix_fixture <- function(root, transaction_times) {
  dir.create(file.path(root, "transactions"), recursive = TRUE, showWarnings = FALSE)
  dir.create(file.path(root, "proximity"), recursive = TRUE, showWarnings = FALSE)
  event_dir <- file.path(root, "spills", "matched_events")
  dir.create(event_dir, recursive = TRUE, showWarnings = FALSE)

  transaction_positions <- seq_along(transaction_times)
  transaction_ids <- sprintf("%03d", transaction_positions)
  transaction_times <- as.POSIXct(transaction_times, tz = "UTC")
  arrow::write_parquet(
    tibble(
      house_id = transaction_ids,
      price = as.double(transaction_positions * 100000),
      date_of_transfer = transaction_times
    ),
    file.path(root, "transactions", "sales.parquet")
  )
  arrow::write_parquet(
    tibble(
      rental_id = transaction_ids,
      listing_price = as.double(transaction_positions * 1000),
      rented_est = as.Date(transaction_times)
    ),
    file.path(root, "transactions", "rentals.parquet")
  )

  lookup_rows <- tibble(
    transaction_id = c(transaction_ids, "002", "002"),
    site_id = c(rep(10L, length(transaction_ids)), 20L, 30L),
    distance_m = c(rep(100, length(transaction_ids)), 400, 700)
  )
  arrow::write_parquet(
    transmute(
      lookup_rows,
      house_id = .data$transaction_id,
      site_id = as.integer(.data$site_id),
      distance_m = as.double(.data$distance_m)
    ),
    file.path(root, "proximity", "sales_site_group_pairs_within_10km.parquet")
  )
  arrow::write_parquet(
    transmute(
      lookup_rows,
      rental_id = .data$transaction_id,
      site_id = as.integer(.data$site_id),
      distance_m = as.double(.data$distance_m)
    ),
    file.path(root, "proximity", "rentals_site_group_pairs_within_10km.parquet")
  )

  supported_sites <- tidyr::expand_grid(site_id = c(10L, 30L), year = 2021:2024) |>
    mutate(
      water_company = "Test Water",
      annual_status = if_else(
        .data$site_id == 10L & .data$year == 2023L,
        "absent",
        "reported_positive"
      ),
      matched_event_count = if_else(.data$annual_status == "absent", 0L, 1L)
    )
  arrow::write_parquet(
    supported_sites,
    file.path(event_dir, "site_group_crosswalk.parquet")
  )
  arrow::write_parquet(
    tibble(
      site_id = integer(),
      start_time = as.POSIXct(character(), tz = "UTC"),
      end_time = as.POSIXct(character(), tz = "UTC"),
      year = integer()
    ),
    file.path(event_dir, "spill_events_matched.parquet")
  )

  invisible(root)
}

# Exposure-evidence regression scope -------------------------------------------

evidence_state_fixture <- tibble(
  site_id = 10:15,
  year = 2023L,
  water_company = "Test Water",
  annual_status = c(
    "reported_zero", "reported_zero", "reported_positive",
    "reported_positive", "reported_na", "absent"
  ),
  matched_event_count = c(0L, 1L, 1L, 0L, 1L, 1L)
)
evidence_messages <- capture.output(
  evidence_state_result <- derive_site_group_prefix_missing_flags(
    evidence_state_fixture,
    base_year = 2023L,
    cutoff_years = 2023L,
    include_event_evidence = TRUE
  ),
  type = "message"
)
assert_identical(
  evidence_state_result$has_unknown_event_evidence,
  c(FALSE, FALSE, FALSE, TRUE, TRUE, TRUE),
  "Annual Status and matched events must distinguish observed evidence from unknown evidence."
)
for (status in c("reported_zero", "reported_na", "absent")) {
  assert_true(
    any(grepl(status, evidence_messages, fixed = TRUE) &
      grepl("1", evidence_messages, fixed = TRUE)),
    paste("The evidence helper must log one event-bearing", status, "Site Group-year.")
  )
}

cutoff_evidence_fixture <- tibble(
  site_id = 20L,
  year = 2022:2023,
  water_company = "Test Water",
  annual_status = "reported_positive",
  matched_event_count = c(1L, 0L)
)
cutoff_evidence_result <- suppressMessages(derive_site_group_prefix_missing_flags(
  cutoff_evidence_fixture,
  base_year = 2022L,
  cutoff_years = 2022:2023,
  include_event_evidence = TRUE
))
assert_identical(
  cutoff_evidence_result$has_unknown_event_evidence,
  c(FALSE, TRUE),
  "A positive year without matched events must affect its own and later cutoffs only."
)

# Annual-return sequence flags are site-specific and inspect the full available
# crosswalk horizon, while the prefix side of the sequence remains transaction
# specific.
annual_return_sequence_fixture <- tidyr::expand_grid(
  site_id = 10L + 0:3,
  year = 2021:2024
) |>
  mutate(
    water_company = "Test Water",
    annual_status = case_when(
      site_id == 10L & year == 2021L ~ "reported_na",
      site_id == 10L & year >= 2022L ~ "absent",
      site_id == 11L ~ "reported_positive",
      site_id == 12L & year == 2021L ~ "absent",
      site_id == 12L & year == 2022L ~ "reported_na",
      site_id == 12L ~ "reported_positive",
      site_id == 13L & year == 2021L ~ "reported_na",
      site_id == 13L ~ "reported_positive",
      TRUE ~ "reported_positive"
    ),
    matched_event_count = 0L
  )
annual_return_sequence_result <- suppressMessages(
  derive_site_group_prefix_missing_flags(
    annual_return_sequence_fixture,
    base_year = 2021L,
    cutoff_years = 2020:2023,
    include_annual_return_sequence = TRUE
  )
)
assert_true(
  annual_return_sequence_result |>
    filter(site_id == 10L, cutoff_year == 2021L) |>
    pull(annual_returns_na_then_absent),
  "A site with pre-transaction annual-return NA and a later absent year must be flagged."
)
assert_true(
  !annual_return_sequence_result |>
    filter(site_id == 10L, cutoff_year == 2022L) |>
    pull(annual_returns_na_then_absent),
  "A site already absent at the transaction cutoff must not be flagged."
)
assert_true(
  !any(annual_return_sequence_result |>
    filter(site_id == 11L) |>
    pull(annual_returns_na_then_absent)),
  "A site without annual-return NA must not be flagged."
)
assert_true(
  !any(annual_return_sequence_result |>
    filter(site_id == 12L) |>
    pull(annual_returns_na_then_absent)),
  "A site with absence before annual-return NA must not be flagged."
)
assert_true(
  !any(annual_return_sequence_result |>
    filter(site_id == 13L) |>
    pull(annual_returns_na_then_absent)),
  "A site without a later absent year must not be flagged."
)
# AE5, first half: the sequence flag is a strict refinement of the reported_na
# prefix, so it can never fire on a Site Group-cutoff the Stage-2 verdict does
# not already call unknown. This is what makes the hedonic's manual exclusion
# redundant rather than merely coincidental on today's data.
annual_return_sequence_atoms <- suppressMessages(
  derive_site_group_prefix_missing_flags(
    annual_return_sequence_fixture,
    base_year = 2021L,
    cutoff_years = 2020:2023,
    include_annual_return_sequence = TRUE,
    include_atomic_evidence_flags = TRUE
  )
)
assert_true(
  any(annual_return_sequence_atoms$annual_returns_na_then_absent) &&
    all(
      annual_return_sequence_atoms$annual_returns_na[
        annual_return_sequence_atoms$annual_returns_na_then_absent
      ]
    ),
  paste(
    "annual_returns_na_then_absent = TRUE must imply annual_returns_na = TRUE,",
    "the flag the Stage-2 radius-grain verdict masks on."
  )
)
sequence_same_site_metrics <- data.table(
  transaction_id = "001",
  site_id = c(10L, 11L),
  distance_m = c(100, 200),
  site_missing = FALSE,
  annual_returns_na_then_absent = c(TRUE, FALSE),
  spill_hrs = c(1, 2),
  spill_count = c(1, 2)
)
sequence_radius_result <- prior_exposure_reduce_radius(
  sequence_same_site_metrics, "001", c(100L, 250L)
)
assert_true(
  all(sequence_radius_result$annual_returns_na_then_absent),
  "A radius must retain a TRUE sequence flag once the same qualifying site enters it."
)
sequence_mixed_site_metrics <- data.table(
  transaction_id = "001",
  site_id = c(10L, 11L),
  distance_m = c(100, 200),
  site_missing = FALSE,
  annual_returns_na_then_absent = c(FALSE, FALSE),
  spill_hrs = c(1, 2),
  spill_count = c(1, 2)
)
assert_true(
  !any(prior_exposure_reduce_radius(
    sequence_mixed_site_metrics, "001", c(100L, 250L)
  )$annual_returns_na_then_absent),
  "A radius must not combine annual-return NA and later absence from different sites."
)

# The event-evidence verdict accumulates the same way the published flags do:
# any contributing Site Group inside the radius raises it, in distance order.
unknown_evidence_metrics <- data.table(
  transaction_id = "001",
  site_id = c(10L, 11L),
  distance_m = c(100, 200),
  site_missing = FALSE,
  site_unknown_evidence = c(FALSE, TRUE),
  annual_returns_na_then_absent = FALSE,
  spill_hrs = c(1, 2),
  spill_count = c(1, 2)
)
unknown_evidence_result <- prior_exposure_reduce_radius(
  unknown_evidence_metrics, "001", c(100L, 250L)
)
setorder(unknown_evidence_result, radius)
assert_identical(
  unknown_evidence_result$has_unknown_evidence,
  c(FALSE, TRUE),
  paste(
    "A Site Group with unknown evidence must turn only the radii that contain",
    "it unknown, leaving the nearer radius known."
  )
)
assert_true(
  !any(unknown_evidence_result$has_missing_site),
  "The widened verdict must not leak into has_missing_site."
)

for (invalid_count in list(NA_real_, -1, 1.5, "invalid")) {
  invalid_evidence_fixture <- evidence_state_fixture
  invalid_evidence_fixture$matched_event_count[1] <- invalid_count
  assert_error_contains(
    derive_site_group_prefix_missing_flags(
      invalid_evidence_fixture,
      base_year = 2023L,
      cutoff_years = 2023L
    ),
    "matched_event_count",
    "Invalid matched_event_count values must fail before evidence classification."
  )
}

write_evidence_output_fixture <- function(root) {
  dir.create(file.path(root, "transactions"), recursive = TRUE, showWarnings = FALSE)
  dir.create(file.path(root, "proximity"), recursive = TRUE, showWarnings = FALSE)
  event_dir <- file.path(root, "spills", "matched_events")
  dir.create(event_dir, recursive = TRUE, showWarnings = FALSE)

  transaction_times <- as.POSIXct(
    c("2023-01-01 00:00:00", "2024-01-01 00:00:00"),
    tz = "UTC"
  )
  arrow::write_parquet(
    tibble(
      house_id = c("001", "002"),
      price = c(100000L, 200000L),
      date_of_transfer = transaction_times
    ),
    file.path(root, "transactions", "sales.parquet")
  )
  arrow::write_parquet(
    tibble(
      rental_id = c("001", "002"),
      listing_price = c(1000, 2000),
      rented_est = as.Date(transaction_times)
    ),
    file.path(root, "transactions", "rentals.parquet")
  )

  lookup <- tidyr::expand_grid(transaction_id = c("001", "002"), site_id = 10:15) |>
    mutate(distance_m = 100)
  arrow::write_parquet(
    transmute(
      lookup,
      house_id = .data$transaction_id,
      site_id = as.integer(.data$site_id),
      distance_m = as.double(.data$distance_m)
    ),
    file.path(root, "proximity", "sales_site_group_pairs_within_10km.parquet")
  )
  arrow::write_parquet(
    transmute(
      lookup,
      rental_id = .data$transaction_id,
      site_id = as.integer(.data$site_id),
      distance_m = as.double(.data$distance_m)
    ),
    file.path(root, "proximity", "rentals_site_group_pairs_within_10km.parquet")
  )

  crosswalk <- tidyr::expand_grid(site_id = 10:15, year = 2021:2024) |>
    mutate(
      water_company = "Test Water",
      annual_status = case_when(
        .data$year < 2023L ~ "reported_zero",
        .data$site_id %in% c(10L, 11L) ~ "reported_zero",
        .data$site_id %in% c(12L, 13L) ~ "reported_positive",
        .data$site_id == 14L ~ "reported_na",
        TRUE ~ "absent"
      ),
      matched_event_count = case_when(
        .data$year < 2023L ~ 0L,
        .data$site_id %in% c(11L, 12L, 14L, 15L) ~ 1L,
        TRUE ~ 0L
      )
    )
  arrow::write_parquet(
    crosswalk,
    file.path(event_dir, "site_group_crosswalk.parquet")
  )

  event_sites <- c(11L, 12L, 14L, 15L)
  arrow::write_parquet(
    tibble(
      site_id = event_sites,
      start_time = as.POSIXct("2023-01-10 00:00:00", tz = "UTC"),
      end_time = as.POSIXct("2023-01-10 02:00:00", tz = "UTC"),
      year = 2023L
    ),
    file.path(event_dir, "spill_events_matched.parquet")
  )

  invisible(root)
}

evidence_output_root <- tempfile("prior-exposure-evidence-output-")
dir.create(evidence_output_root, recursive = TRUE)
write_evidence_output_fixture(evidence_output_root)
evidence_output_results <- list()
evidence_producer_specs <- list(
  sale_site = list(
    path = file.path("scripts", "R", "06_analysis_datasets", "house_spill_prior_to_sale.R"),
    id = "house_id", result = "create_prior_to_sale_db"
  ),
  rental_site = list(
    path = file.path("scripts", "R", "06_analysis_datasets", "rental_spill_prior_to_rental.R"),
    id = "rental_id", result = "create_prior_to_rental_db"
  )
)
for (label in c("sale_site", "rental_site")) {
  spec <- evidence_producer_specs[[label]]
  producer_env <- source_prior_exposure_producer(spec$path)
  producer_env$CONFIG$processed_dir <- evidence_output_root
  producer_env$CONFIG$site_group_crosswalk_path <- file.path(
    evidence_output_root, "spills", "matched_events", "site_group_crosswalk.parquet"
  )
  producer_env$CONFIG$radius_thresholds <- 250L
  data <- producer_env$load_data()
  result <- collect_prior_exposure_fixture(producer_env, data)
  evidence_output_results[[label]] <- result

  raw_metrics <- c("spill_count", "spill_hrs")
  rate_metrics <- c(
    "spill_count_daily_avg", "spill_hrs_daily_avg",
    "spill_count_weekly_avg", "spill_hrs_weekly_avg"
  )
  all_metrics <- c(raw_metrics, rate_metrics)
  assert_true(
    all(result[get(spec$id) == "001", !is.na(spill_count)]),
    paste(label, "must not let a future 2023 evidence gap mask a 2022 cutoff")
  )
  assert_true(
    all(result[get(spec$id) == "002" & site_id == 10L, spill_count] == 0),
    paste(label, "must retain reported_zero without events as observed zero")
  )
  assert_true(
    all(result[get(spec$id) == "002" & site_id %in% c(11L, 12L), spill_count] == 1),
    paste(label, "must use detailed events for event-bearing zero and positive years")
  )
  unknown_rows <- result[get(spec$id) == "002" & site_id %in% c(13L, 14L, 15L)]
  assert_true(
    all(vapply(unknown_rows[, ..all_metrics], function(column) all(is.na(column)), logical(1))),
    paste(label, "must keep all six final metrics unknown after zero-fill and rate calculation")
  )
  assert_true(
    all(!unknown_rows[site_id %in% c(13L, 14L), site_missing]) &&
      all(unknown_rows[site_id == 15L, site_missing]),
    paste(label, "must keep site_missing independent from evidence completeness")
  )
  assert_true(
    !"has_unknown_event_evidence" %in% names(result) && ncol(result) == 13L,
    paste(label, "must keep the internal evidence flag out of the public schema")
  )
}
assert_identical(
  evidence_output_results$sale_site$spill_count,
  evidence_output_results$rental_site$spill_count,
  "The isomorphic sale and rental evidence fixtures must have spill-count parity."
)

# Shared safe-publication regression scope -------------------------------------

publisher_schema <- arrow::schema(
  id = arrow::int32(),
  generation = arrow::int32(),
  site_missing = arrow::bool(),
  radius = arrow::int32()
)
publication_candidate <- function(ids, generation, radii) {
  tibble(
    id = as.integer(ids),
    generation = as.integer(generation),
    site_missing = FALSE,
    radius = as.integer(radii)
  )
}
read_publication <- function(path) {
  arrow::open_dataset(path) |>
    collect() |>
    arrange(.data$id, .data$radius)
}

publication_root <- tempfile("prior-exposure-publication-")
dir.create(publication_root, recursive = TRUE)
canonical_path <- file.path(publication_root, "canonical")
first_generation <- publication_candidate(1:2, 1L, c(250L, 500L))
second_generation <- publication_candidate(3L, 2L, 250L)
publish_prior_exposure_dataset(
  first_generation, canonical_path, publisher_schema, c(250L, 500L)
)
publish_prior_exposure_dataset(
  second_generation, canonical_path, publisher_schema, 250L
)
assert_identical(
  read_publication(canonical_path),
  second_generation,
  "A second publication must replace the complete generation and remove stale radii."
)
assert_identical(
  sort(list.dirs(canonical_path, recursive = FALSE, full.names = FALSE)),
  "radius=250",
  "The canonical dataset must contain only the configured Hive radius partition."
)
assert_true(
  !dir.exists(paste0(canonical_path, ".prev")),
  "Successful replacement must remove the temporary .prev backup."
)

restored_path <- file.path(publication_root, "restored")
publish_prior_exposure_dataset(
  first_generation, restored_path, publisher_schema, c(250L, 500L)
)
promotion_failure <- function(from, to) {
  if (grepl(".stage-", basename(from), fixed = TRUE) &&
      identical(to, restored_path)) {
    return(FALSE)
  }
  file.rename(from, to)
}
restored_error <- tryCatch(
  publish_prior_exposure_dataset(
    second_generation, restored_path, publisher_schema, 250L,
    rename_path = promotion_failure
  ),
  error = identity
)
assert_true(inherits(restored_error, "error"), "Injected promotion failure must stop publication.")
assert_identical(
  read_publication(restored_path),
  first_generation,
  "A failed promotion must restore the exact prior canonical generation."
)

recoverable_path <- file.path(publication_root, "recoverable")
publish_prior_exposure_dataset(
  first_generation, recoverable_path, publisher_schema, c(250L, 500L)
)
promotion_and_restore_failure <- function(from, to) {
  if (identical(to, recoverable_path)) return(FALSE)
  file.rename(from, to)
}
recoverable_error <- tryCatch(
  publish_prior_exposure_dataset(
    second_generation, recoverable_path, publisher_schema, 250L,
    rename_path = promotion_and_restore_failure
  ),
  error = identity
)
recoverable_prev <- paste0(recoverable_path, ".prev")
assert_true(
  inherits(recoverable_error, "error") &&
    grepl(recoverable_prev, conditionMessage(recoverable_error), fixed = TRUE),
  "Failed promotion and restoration must report the exact recoverable .prev path."
)
assert_identical(
  read_publication(recoverable_prev),
  first_generation,
  "Failed restoration must leave the prior generation readable at .prev."
)

interrupted_path <- file.path(publication_root, "interrupted")
interrupted_prev <- paste0(interrupted_path, ".prev")
arrow::write_dataset(first_generation, interrupted_prev, partitioning = "radius")
interrupted_error <- tryCatch(
  publish_prior_exposure_dataset(
    second_generation, interrupted_path, publisher_schema, 250L
  ),
  error = identity
)
assert_true(
  inherits(interrupted_error, "error") &&
    grepl(interrupted_prev, conditionMessage(interrupted_error), fixed = TRUE),
  "Canonical-absent/.prev-present state must stop and report the recoverable path."
)
assert_identical(
  read_publication(interrupted_prev),
  first_generation,
  "Interrupted-state detection must not delete or move the recoverable generation."
)

empty_error <- tryCatch(
  publish_prior_exposure_dataset(
    first_generation[0, ], file.path(publication_root, "empty"),
    publisher_schema, c(250L, 500L)
  ),
  error = identity
)
assert_true(
  inherits(empty_error, "error") &&
    grepl("empty", conditionMessage(empty_error), ignore.case = TRUE),
  "The publisher must reject an empty candidate before writing."
)

producer_specs <- list(
  sale_site = list(
    path = file.path("scripts", "R", "06_analysis_datasets", "house_spill_prior_to_sale.R"),
    id = "house_id", transaction = "house_dt", result = "create_prior_to_sale_db",
    missing = "site_missing", grain = c("house_id", "site_id", "radius")
  ),
  rental_site = list(
    path = file.path("scripts", "R", "06_analysis_datasets", "rental_spill_prior_to_rental.R"),
    id = "rental_id", transaction = "rental_dt", result = "create_prior_to_rental_db",
    missing = "site_missing", grain = c("rental_id", "site_id", "radius")
  ),
  sale_radius = list(
    path = file.path("scripts", "R", "06_analysis_datasets", "cross_section_prior_to_sale.R"),
    id = "house_id", transaction = "house_dt", result = "create_prior_to_sale_db",
    missing = "has_missing_site", grain = c("house_id", "radius")
  ),
  rental_radius = list(
    path = file.path("scripts", "R", "06_analysis_datasets", "cross_section_prior_to_rental.R"),
    id = "rental_id", transaction = "rental_dt", result = "create_prior_to_rental_db",
    missing = "has_missing_site", grain = c("rental_id", "radius")
  )
)

prefix_root <- tempfile("prior-exposure-prefix-")
dir.create(prefix_root, recursive = TRUE)
write_prefix_fixture(
  prefix_root,
  c(
    "2021-01-01 00:00:00",
    "2022-06-01 00:00:00",
    "2024-06-01 00:00:00",
    "2025-01-01 00:00:00"
  )
)

prefix_results <- list()
for (label in names(producer_specs)) {
  spec <- producer_specs[[label]]
  producer_env <- source_prior_exposure_producer(spec$path)
  producer_env$CONFIG$processed_dir <- prefix_root
  producer_env$CONFIG$site_group_crosswalk_path <- file.path(
    prefix_root, "spills", "matched_events", "site_group_crosswalk.parquet"
  )
  data <- producer_env$load_data()

  assert_identical(
    data[[spec$transaction]]$cutoff_year,
    c(2022L, 2024L, 2024L),
    paste(label, "must derive the integer exclusive cutoff year")
  )
  assert_identical(
    key(data$site_missing_dt),
    c("site_id", "cutoff_year"),
    paste(label, "must key prefix flags on both join columns")
  )
  assert_identical(
    sort(unique(data$site_missing_dt$cutoff_year)),
    c(2022L, 2024L),
    paste(label, "must return only transaction-relevant completeness prefixes")
  )
  assert_true(
    !data$site_missing_dt[site_id == 10L & cutoff_year == 2022L, site_missing] &&
      data$site_missing_dt[site_id == 10L & cutoff_year == 2024L, site_missing],
    paste(label, "must keep early prefixes observed and propagate the later gap")
  )

  joined <- producer_env$create_joined_events(sprintf("%03d", 1:4), data)
  expected_pairs <- data$spill_lookup_dt[
    get(spec$id) %in% sprintf("%03d", 1:4),
    c(spec$id, "site_id", "distance_m"),
    with = FALSE
  ]
  actual_pairs <- joined$lookup_chunk[, c(spec$id, "site_id", "distance_m"), with = FALSE]
  setorderv(expected_pairs, c(spec$id, "site_id", "distance_m"))
  setorderv(actual_pairs, c(spec$id, "site_id", "distance_m"))
  setkey(expected_pairs, NULL)
  setkey(actual_pairs, NULL)
  assert_identical(
    actual_pairs,
    expected_pairs,
    paste(label, "must conserve the exact transaction-Site Group lookup pairs")
  )
  assert_true(
    !"cutoff_year" %in% names(joined$lookup_chunk),
    paste(label, "must remove cutoff_year before reducers")
  )

  result <- collect_prior_exposure_fixture(producer_env, data)
  prefix_results[[label]] <- result
  price_column <- if (grepl("^sale", label)) "price" else "listing_price"
  expected_columns <- if (grepl("site$", label)) {
    c(
      spec$id, price_column, "n_days_in_window", "site_id", "radius",
      "distance_m", "spill_hrs", "spill_count", "site_missing",
      "spill_count_daily_avg", "spill_hrs_daily_avg",
      "spill_count_weekly_avg", "spill_hrs_weekly_avg"
    )
  } else {
    c(
      spec$id, price_column, "n_days_in_window", "radius", "spill_hrs",
      "n_spill_sites", "spill_count", "mean_distance", "min_distance",
      "has_missing_site", "annual_returns_na_then_absent",
      "spill_count_daily_avg", "spill_hrs_daily_avg",
      "spill_count_weekly_avg", "spill_hrs_weekly_avg"
    )
  }
  expected_types <- if (grepl("site$", label)) {
    c(
      "character", "double", "integer", "integer", "double", "double",
      "double", "double", "logical", rep("double", 4L)
    )
  } else {
    c(
      "character", "double", "integer", "double", "double", "integer",
      "double", "double", "double", "logical", "logical", rep("double", 4L)
    )
  }
  assert_identical(names(result), expected_columns, paste(label, "must preserve its exact schema"))
  assert_identical(
    unname(vapply(result, typeof, character(1))),
    expected_types,
    paste(label, "must preserve its exact column types")
  )
  assert_true(
    !"cutoff_year" %in% names(result),
    paste(label, "must not publish cutoff_year")
  )
  assert_true(
    !anyDuplicated(result[, spec$grain, with = FALSE]),
    paste(label, "must preserve its unique public grain")
  )
  if (grepl("site$", label)) {
    assert_true(
      all(!result[get(spec$id) == "002" & site_id == 10L, get(spec$missing)]),
      paste(label, "must not let the future 2023 gap mask a 2022 transaction")
    )
    assert_true(
      all(result[get(spec$id) == "003" & site_id == 10L, get(spec$missing)]),
      paste(label, "must mark a 2024 transaction after the 2023 gap")
    )
    assert_true(
      all(result[get(spec$id) == "002" & site_id == 20L, get(spec$missing)]),
      paste(label, "must conservatively mark an entirely absent Site Group")
    )
  } else {
    assert_true(
      !result[get(spec$id) == "002" & radius == 250, get(spec$missing)],
      paste(label, "must keep missingness outside 250m from invalidating 250m")
    )
    assert_true(
      result[get(spec$id) == "002" & radius == 500, get(spec$missing)] &&
        result[get(spec$id) == "002" & radius == 1000, get(spec$missing)],
      paste(label, "must propagate missingness only through containing radii")
    )
  }
}

assert_identical(
  prefix_results$sale_site$site_missing,
  prefix_results$rental_site$site_missing,
  "Isomorphic sale and rental site-level fixtures must have missingness parity"
)
assert_identical(
  prefix_results$sale_radius$has_missing_site,
  prefix_results$rental_radius$has_missing_site,
  "Isomorphic sale and rental radius-level fixtures must have missingness parity"
)

unsupported_root <- tempfile("prior-exposure-unsupported-")
dir.create(unsupported_root, recursive = TRUE)
write_prefix_fixture(unsupported_root, "2025-06-01 00:00:00")
for (label in names(producer_specs)) {
  spec <- producer_specs[[label]]
  producer_env <- source_prior_exposure_producer(spec$path)
  producer_env$CONFIG$processed_dir <- unsupported_root
  producer_env$CONFIG$site_group_crosswalk_path <- file.path(
    unsupported_root, "spills", "matched_events", "site_group_crosswalk.parquet"
  )
  error <- tryCatch(producer_env$load_data(), error = identity)
  assert_true(inherits(error, "error"), paste(label, "must reject an unsupported later year"))
  assert_true(grepl("2025", conditionMessage(error)), paste(label, "must name unsupported 2025"))
}

# Shared eligibility characterization -----------------------------------------

variant_schema_signatures <- list(
  sale_site = c(
    house_id = "string", price = "int32", n_days_in_window = "int32",
    site_id = "int32", distance_m = "double", spill_hrs = "double",
    spill_count = "double", site_missing = "bool",
    spill_count_daily_avg = "double", spill_hrs_daily_avg = "double",
    spill_count_weekly_avg = "double", spill_hrs_weekly_avg = "double",
    radius = "int32"
  ),
  rental_site = c(
    rental_id = "string", listing_price = "double",
    n_days_in_window = "int32", site_id = "int32", distance_m = "double",
    spill_hrs = "double", spill_count = "double", site_missing = "bool",
    spill_count_daily_avg = "double", spill_hrs_daily_avg = "double",
    spill_count_weekly_avg = "double", spill_hrs_weekly_avg = "double",
    radius = "int32"
  ),
  sale_radius = c(
    house_id = "string", price = "int32", n_days_in_window = "int32",
    spill_hrs = "double", n_spill_sites = "int32", spill_count = "double",
    mean_distance = "double", min_distance = "double",
    has_missing_site = "bool",
    annual_returns_na_then_absent = "bool",
    spill_count_daily_avg = "double",
    spill_hrs_daily_avg = "double", spill_count_weekly_avg = "double",
    spill_hrs_weekly_avg = "double", radius = "int32"
  ),
  rental_radius = c(
    rental_id = "string", listing_price = "double",
    n_days_in_window = "int32", spill_hrs = "double",
    n_spill_sites = "int32", spill_count = "double", mean_distance = "double",
    min_distance = "double", has_missing_site = "bool",
    annual_returns_na_then_absent = "bool",
    spill_count_daily_avg = "double", spill_hrs_daily_avg = "double",
    spill_count_weekly_avg = "double", spill_hrs_weekly_avg = "double",
    radius = "int32"
  )
)

for (label in names(variant_schema_signatures)) {
  axes <- strsplit(label, "_", fixed = TRUE)[[1]]
  record_expected_contract_failure(
    paste(label, "literal public schema"),
    assert_identical(
      prior_exposure_schema_signature(prior_exposure_public_schema(axes[1], axes[2])),
      variant_schema_signatures[[label]],
      paste(label, "must resolve to its exact literal reopened Arrow schema")
    )
  )
}
assert_error_contains(
  prior_exposure_public_schema("other", "site"),
  "sale, rental",
  "The schema resolver must reject an unsupported market."
)
assert_error_contains(
  prior_exposure_public_schema("sale", "other"),
  "site, radius",
  "The schema resolver must reject an unsupported grain."
)
assert_error_contains(
  prior_exposure_load_data(
    list(processed_dir = "must-not-be-read"), "other", "site"
  ),
  "sale, rental",
  "An unsupported engine variant must fail before attempting input loading."
)

prior_utility_lines <- readLines(here::here(
  "scripts", "R", "utils", "prior_exposure_utils.R"
))
assert_true(
  !any(grepl("^count_spills <- function", prior_utility_lines)),
  "The shared prior-exposure module must not reimplement count_spills()."
)
count_boundary <- as.POSIXct("2024-01-01 00:00:00", tz = "UTC")
assert_identical(
  count_spills(
    c(count_boundary, count_boundary + 12 * 60 * 60),
    c(count_boundary + 60, count_boundary + 12 * 60 * 60 + 60)
  ),
  2,
  "The existing count_spills() interface must retain its excluded 12-hour endpoint boundary."
)

write_eligibility_fixture <- function(root, transaction_times) {
  dir.create(file.path(root, "transactions"), recursive = TRUE, showWarnings = FALSE)
  dir.create(file.path(root, "proximity"), recursive = TRUE, showWarnings = FALSE)
  event_dir <- file.path(root, "spills", "matched_events")
  dir.create(event_dir, recursive = TRUE, showWarnings = FALSE)

  transaction_times <- as.POSIXct(transaction_times, tz = "UTC")
  transaction_positions <- seq_along(transaction_times)
  transaction_ids <- sprintf("%03d", transaction_positions)
  arrow::write_parquet(
    tibble(
      house_id = transaction_ids,
      price = as.integer(transaction_positions * 100000),
      date_of_transfer = transaction_times
    ),
    file.path(root, "transactions", "sales.parquet")
  )
  arrow::write_parquet(
    tibble(
      rental_id = transaction_ids,
      listing_price = as.double(transaction_positions * 1000),
      rented_est = transaction_times
    ),
    file.path(root, "transactions", "rentals.parquet")
  )
  arrow::write_parquet(
    tibble(house_id = character(), site_id = integer(), distance_m = double()),
    file.path(root, "proximity", "sales_site_group_pairs_within_10km.parquet")
  )
  arrow::write_parquet(
    tibble(rental_id = character(), site_id = integer(), distance_m = double()),
    file.path(root, "proximity", "rentals_site_group_pairs_within_10km.parquet")
  )
  arrow::write_parquet(
    tibble(
      site_id = 10L,
      year = 2021L,
      water_company = "Test Water",
      annual_status = "reported_zero",
      matched_event_count = 0L
    ),
    file.path(event_dir, "site_group_crosswalk.parquet")
  )
  arrow::write_parquet(
    tibble(
      site_id = integer(),
      start_time = as.POSIXct(character(), tz = "UTC"),
      end_time = as.POSIXct(character(), tz = "UTC"),
      year = integer()
    ),
    file.path(event_dir, "spill_events_matched.parquet")
  )

  invisible(root)
}

eligibility_root <- tempfile("prior-exposure-eligibility-")
dir.create(eligibility_root, recursive = TRUE)
write_eligibility_fixture(
  eligibility_root,
  c("2021-01-30 23:59:00", "2021-01-31 00:00:00")
)
for (label in names(producer_specs)) {
  spec <- producer_specs[[label]]
  producer_env <- source_prior_exposure_producer(spec$path)
  producer_env$CONFIG$processed_dir <- eligibility_root
  producer_env$CONFIG$site_group_crosswalk_path <- file.path(
    eligibility_root, "spills", "matched_events", "site_group_crosswalk.parquet"
  )
  data <- producer_env$load_data()
  transaction_dt <- data[[spec$transaction]]
  metadata <- if (identical(spec$id, "house_id")) {
    producer_env$get_house_metadata(transaction_dt)
  } else {
    producer_env$get_rental_metadata(transaction_dt)
  }
  record_expected_contract_failure(
    paste(label, "30-complete-day eligibility"),
    {
      assert_identical(
        metadata[[spec$id]],
        "002",
        paste(label, "must exclude 29d23h59m and retain exactly 30 complete days")
      )
      assert_identical(
        metadata$n_days_in_window,
        30L,
        paste(label, "must expose the exact 30-day integer denominator")
      )
    }
  )
}

# Empty eligible cohorts must fail before any output stage exists.
ineligible_root <- tempfile("prior-exposure-ineligible-")
dir.create(ineligible_root, recursive = TRUE)
write_eligibility_fixture(
  ineligible_root,
  c("2021-01-02 00:00:00", "2021-01-30 23:59:00")
)
for (label in names(producer_specs)) {
  spec <- producer_specs[[label]]
  producer_env <- source_prior_exposure_producer(spec$path)
  producer_env$CONFIG$processed_dir <- ineligible_root
  producer_env$CONFIG$site_group_crosswalk_path <- file.path(
    ineligible_root, "spills", "matched_events", "site_group_crosswalk.parquet"
  )
  stage_sentinel <- file.path(ineligible_root, paste0(label, ".stage"))
  error <- tryCatch(producer_env$load_data(), error = identity)
  input_name <- if (identical(spec$id, "house_id")) {
    "sales.parquet"
  } else {
    "rentals.parquet"
  }
  record_expected_contract_failure(
    paste(label, "empty eligible cohort"),
    {
      assert_true(inherits(error, "error"), paste(label, "must reject an all-ineligible input"))
      error_message <- conditionMessage(error)
      for (term in c(input_name, "2021-01-01", "30", "2")) {
        assert_true(
          grepl(term, error_message, fixed = TRUE),
          paste(label, "empty-cohort error must name", term)
        )
      }
      assert_true(
        !dir.exists(stage_sentinel),
        paste(label, "must reject the cohort before staging")
      )
    }
  )
}

# Transaction identifiers must fail closed before chunk construction.
rewrite_transaction_ids <- function(root, market, ids, value_name = NULL) {
  times <- as.POSIXct(rep("2021-03-01 00:00:00", length(ids)), tz = "UTC")
  if (identical(market, "sale")) {
    if (is.null(value_name)) value_name <- "price"
    values <- list(
      house_id = ids,
      value = as.integer(seq_along(ids) * 100000),
      date_of_transfer = times
    )
    names(values)[2] <- value_name
    arrow::write_parquet(tibble::as_tibble(values), file.path(root, "transactions", "sales.parquet"))
  } else {
    if (is.null(value_name)) value_name <- "listing_price"
    values <- list(
      rental_id = ids,
      value = as.double(seq_along(ids) * 1000),
      rented_est = times
    )
    names(values)[2] <- value_name
    arrow::write_parquet(
      tibble::as_tibble(values),
      file.path(root, "transactions", "rentals.parquet")
    )
  }
}

for (id_case in c("missing", "duplicate", "numeric")) {
  for (label in names(producer_specs)) {
    spec <- producer_specs[[label]]
    market <- if (identical(spec$id, "house_id")) "sale" else "rental"
    id_root <- tempfile(paste0("prior-exposure-id-", id_case, "-"))
    dir.create(id_root, recursive = TRUE)
    write_eligibility_fixture(id_root, rep("2021-03-01 00:00:00", 2L))
    ids <- switch(
      id_case,
      missing = c("001", NA_character_),
      duplicate = c("001", "001"),
      numeric = 1:2
    )
    rewrite_transaction_ids(id_root, market, ids)
    producer_env <- source_prior_exposure_producer(spec$path)
    producer_env$CONFIG$processed_dir <- id_root
    producer_env$CONFIG$site_group_crosswalk_path <- file.path(
      id_root, "spills", "matched_events", "site_group_crosswalk.parquet"
    )
    error <- tryCatch(producer_env$load_data(), error = identity)
    record_expected_contract_failure(
      paste(label, id_case, "transaction identifier"),
      {
        assert_true(inherits(error, "error"), paste(label, "must reject", id_case, "IDs"))
        assert_true(
          grepl(spec$id, conditionMessage(error), fixed = TRUE),
          paste(label, "identifier error must name", spec$id)
        )
      }
    )
  }
}

# Content-stable string IDs, including leading zeros, must survive loading.
for (label in names(producer_specs)) {
  spec <- producer_specs[[label]]
  market <- if (identical(spec$id, "house_id")) "sale" else "rental"
  id_root <- tempfile("prior-exposure-character-id-")
  dir.create(id_root, recursive = TRUE)
  write_eligibility_fixture(id_root, rep("2021-03-01 00:00:00", 2L))
  leading_ids <- c("01leadingzero", "02stablehash")
  rewrite_transaction_ids(id_root, market, leading_ids)
  producer_env <- source_prior_exposure_producer(spec$path)
  producer_env$CONFIG$processed_dir <- id_root
  producer_env$CONFIG$site_group_crosswalk_path <- file.path(
    id_root, "spills", "matched_events", "site_group_crosswalk.parquet"
  )
  data <- producer_env$load_data()
  assert_identical(
    data$transaction_dt$transaction_id,
    leading_ids,
    paste(label, "must preserve character transaction IDs including leading zeros")
  )
}

# Rental inputs must use the established value name, never a phantom `price`.
wrong_rental_value_root <- tempfile("prior-exposure-rental-value-")
dir.create(wrong_rental_value_root, recursive = TRUE)
write_eligibility_fixture(wrong_rental_value_root, "2021-03-01 00:00:00")
rewrite_transaction_ids(wrong_rental_value_root, "rental", "001", value_name = "price")
for (label in c("rental_site", "rental_radius")) {
  spec <- producer_specs[[label]]
  producer_env <- source_prior_exposure_producer(spec$path)
  producer_env$CONFIG$processed_dir <- wrong_rental_value_root
  producer_env$CONFIG$site_group_crosswalk_path <- file.path(
    wrong_rental_value_root, "spills", "matched_events", "site_group_crosswalk.parquet"
  )
  assert_error_contains(
    producer_env$load_data(),
    "listing_price",
    paste(label, "must reject a rental input with `price` instead of `listing_price`")
  )
}

# Site-empty prototypes must bind losslessly with a later populated chunk.
empty_then_populated_root <- tempfile("prior-exposure-empty-then-populated-")
dir.create(empty_then_populated_root, recursive = TRUE)
write_eligibility_fixture(
  empty_then_populated_root,
  c("2021-03-01 00:00:00", "2021-03-02 00:00:00")
)
arrow::write_parquet(
  tibble(house_id = "002", site_id = 10L, distance_m = 100),
  file.path(empty_then_populated_root, "proximity", "sales_site_group_pairs_within_10km.parquet")
)
arrow::write_parquet(
  tibble(rental_id = "002", site_id = 10L, distance_m = 100),
  file.path(empty_then_populated_root, "proximity", "rentals_site_group_pairs_within_10km.parquet")
)
for (label in c("sale_site", "rental_site")) {
  spec <- producer_specs[[label]]
  producer_env <- source_prior_exposure_producer(spec$path)
  producer_env$CONFIG$processed_dir <- empty_then_populated_root
  producer_env$CONFIG$site_group_crosswalk_path <- file.path(
    empty_then_populated_root, "spills", "matched_events", "site_group_crosswalk.parquet"
  )
  data <- producer_env$load_data()
  empty_chunk <- producer_env$process_chunk("001", data)
  populated_chunk <- producer_env$process_chunk("002", data)
  record_expected_contract_failure(
    paste(label, "typed empty site chunk"),
    {
      assert_identical(nrow(empty_chunk), 0L, paste(label, "first site chunk must be empty"))
      assert_identical(
        names(empty_chunk), names(populated_chunk),
        paste(label, "empty and populated site chunks must have identical fields")
      )
      assert_identical(
        unname(vapply(empty_chunk, typeof, character(1))),
        unname(vapply(populated_chunk, typeof, character(1))),
        paste(label, "empty and populated site chunks must have identical R types")
      )
    }
  )
}

# Radius grain retains a complete zero-site grid for the empty first chunk.
for (label in c("sale_radius", "rental_radius")) {
  spec <- producer_specs[[label]]
  producer_env <- source_prior_exposure_producer(spec$path)
  producer_env$CONFIG$processed_dir <- empty_then_populated_root
  producer_env$CONFIG$site_group_crosswalk_path <- file.path(
    empty_then_populated_root, "spills", "matched_events", "site_group_crosswalk.parquet"
  )
  producer_env$CONFIG$radius_thresholds <- c(250L, 500L, 1000L)
  producer_env$CONFIG$chunk_size <- 1L
  data <- producer_env$load_data()
  result <- collect_prior_exposure_fixture(producer_env, data)
  empty_rows <- result[get(spec$id) == "001"]
  assert_identical(
    empty_rows$radius,
    c(250L, 500L, 1000L),
    paste(label, "no-site transaction must retain every configured radius")
  )
  assert_true(
    all(empty_rows$spill_count == 0) && all(empty_rows$spill_hrs == 0) &&
      all(empty_rows$n_spill_sites == 0L),
    paste(label, "no-site radius rows must contain zero metrics")
  )
  assert_true(
    all(is.na(empty_rows$mean_distance)) && all(is.na(empty_rows$min_distance)) &&
      all(!empty_rows$has_missing_site) &&
      all(!empty_rows$annual_returns_na_then_absent),
    paste(label, "no-site radius rows must have missing distances and false indicators")
  )
}

# Radius reducers must preserve the legacy distance-ordered accumulation. This
# is observably different from summing an expanded radius table for large and
# small floating-point values, despite being mathematically equivalent.
accumulation_fixture <- data.table(
  transaction_id = rep("001", 3L),
  site_id = 1:3,
  distance_m = c(300, 100, 200),
  site_missing = FALSE,
  has_unknown_event_evidence = FALSE,
  spill_hrs = c(1e16, 1, 1),
  spill_count = c(1, 1, 1)
)
accumulation_result <- prior_exposure_reduce_radius(
  accumulation_fixture, "001", 500
)
assert_identical(
  accumulation_result$spill_hrs,
  c(1e16 + 2),
  "Radius reduction must accumulate spill hours in ascending distance order"
)

stable_contract <- prior_exposure_variant("sale", "radius")
stable_lookup <- data.table(
  transaction_id = c("001", "002"), site_id = c(10L, 10L), distance_m = 100,
  site_missing = FALSE, has_unknown_event_evidence = FALSE
)
stable_events <- data.table(
  house_id = c("002", "001", "001"), site_id = 10L,
  start_time = as.POSIXct(c(
    "2021-01-01 03:00:00", "2021-01-01 02:00:00", "2021-01-01 01:00:00"
  ), tz = "UTC"),
  end_time = as.POSIXct(c(
    "2021-01-01 04:00:00", "2021-01-01 03:00:00", "2021-01-01 02:00:00"
  ), tz = "UTC"),
  clipped_start = as.POSIXct(c(
    "2021-01-01 03:00:00", "2021-01-01 02:00:00", "2021-01-01 01:00:00"
  ), tz = "UTC"),
  clipped_end = as.POSIXct(c(
    "2021-01-01 04:00:00", "2021-01-01 03:00:00", "2021-01-01 02:00:00"
  ), tz = "UTC"),
  event_hours = c(1e16, 1, 1)
)
stable_full <- prior_exposure_transaction_site_metrics(
  list(internal_lookup = stable_lookup, events_dt = stable_events),
  stable_contract
)[transaction_id == "001"]
stable_isolated <- prior_exposure_transaction_site_metrics(
  list(
    internal_lookup = stable_lookup[transaction_id == "001"],
    events_dt = stable_events[house_id == "001"][2:1]
  ),
  stable_contract
)
assert_identical(
  stable_full$spill_hrs,
  stable_isolated$spill_hrs,
  "Event-hour accumulation must be independent of row and cohort composition"
)

# Public candidates must reopen with the literal schemas and reject drift.
public_contract_candidate <- function(label) {
  radii <- c(250L, 500L, 1000L)
  common_rates <- list(
    spill_count_daily_avg = c(0, 0.5, 1),
    spill_hrs_daily_avg = c(0, 1, 2),
    spill_count_weekly_avg = c(0, 3.5, 7),
    spill_hrs_weekly_avg = c(0, 7, 14),
    radius = radii
  )
  candidate <- switch(
    label,
    sale_site = c(list(
      house_id = rep("01leadingzero", 3L), price = rep(100000L, 3L),
      n_days_in_window = rep(60L, 3L), site_id = rep(10L, 3L),
      distance_m = rep(100, 3L), spill_hrs = c(0, 60, 120),
      spill_count = c(0, 30, 60), site_missing = rep(FALSE, 3L)
    ), common_rates),
    rental_site = c(list(
      rental_id = rep("01leadingzero", 3L), listing_price = rep(1200, 3L),
      n_days_in_window = rep(60L, 3L), site_id = rep(10L, 3L),
      distance_m = rep(100, 3L), spill_hrs = c(0, 60, 120),
      spill_count = c(0, 30, 60), site_missing = rep(FALSE, 3L)
    ), common_rates),
    sale_radius = c(list(
      house_id = rep("01leadingzero", 3L), price = rep(100000L, 3L),
      n_days_in_window = rep(60L, 3L), spill_hrs = c(0, 60, 120),
      n_spill_sites = c(0L, 1L, 2L), spill_count = c(0, 30, 60),
      mean_distance = c(NA_real_, 100, 200), min_distance = c(NA_real_, 100, 100),
      has_missing_site = rep(FALSE, 3L),
      annual_returns_na_then_absent = rep(FALSE, 3L)
    ), common_rates),
    rental_radius = c(list(
      rental_id = rep("01leadingzero", 3L), listing_price = rep(1200, 3L),
      n_days_in_window = rep(60L, 3L), spill_hrs = c(0, 60, 120),
      n_spill_sites = c(0L, 1L, 2L), spill_count = c(0, 30, 60),
      mean_distance = c(NA_real_, 100, 200), min_distance = c(NA_real_, 100, 100),
      has_missing_site = rep(FALSE, 3L),
      annual_returns_na_then_absent = rep(FALSE, 3L)
    ), common_rates)
  )
  data.table::as.data.table(candidate)
}

for (label in names(variant_schema_signatures)) {
  axes <- strsplit(label, "_", fixed = TRUE)[[1]]
  schema <- prior_exposure_public_schema(axes[1], axes[2])
  candidate <- public_contract_candidate(label)
  path <- tempfile(paste0("prior-exposure-public-", label, "-"))
  publish_prior_exposure_dataset(candidate, path, schema, c(250L, 500L, 1000L))
  reopened <- arrow::open_dataset(path)
  assert_identical(
    prior_exposure_schema_signature(reopened$schema),
    variant_schema_signatures[[label]],
    paste(label, "must reopen with its exact schema")
  )

  drift_cases <- list(
    missing_field = candidate[, setdiff(names(candidate), "spill_hrs"), with = FALSE],
    extra_field = data.table::copy(candidate)[, unexpected := 1],
    reordered_fields = candidate[, rev(names(candidate)), with = FALSE]
  )
  if (grepl("^rental", label)) {
    wrong_value <- data.table::copy(candidate)
    data.table::setnames(wrong_value, "listing_price", "price")
    drift_cases$wrong_rental_value_name <- wrong_value
  }
  for (drift_label in names(drift_cases)) {
    drift_path <- tempfile(paste0("prior-exposure-drift-", label, "-"))
    drift_error <- tryCatch(
      publish_prior_exposure_dataset(
        drift_cases[[drift_label]], drift_path, schema, c(250L, 500L, 1000L)
      ),
      error = identity
    )
    assert_true(
      inherits(drift_error, "error"),
      paste(label, "must reject", drift_label)
    )
  }

  key_columns <- if (grepl("site$", label)) {
    c(names(candidate)[1], "site_id", "radius")
  } else {
    c(names(candidate)[1], "radius")
  }
  duplicate_candidate <- data.table::rbindlist(list(candidate, candidate[1]))
  duplicate_path <- tempfile(paste0("prior-exposure-duplicate-", label, "-"))
  duplicate_error <- tryCatch(
    publish_prior_exposure_dataset(
      duplicate_candidate, duplicate_path, schema, c(250L, 500L, 1000L)
    ),
    error = identity
  )
  record_expected_contract_failure(
    paste(label, "duplicate public key"),
    {
      assert_true(
        inherits(duplicate_error, "error"),
        paste(label, "must reject duplicate key", paste(key_columns, collapse = "/"))
      )
    }
  )

  missing_id_candidate <- data.table::copy(candidate)
  missing_id_candidate[1, (names(candidate)[1]) := NA_character_]
  missing_id_path <- tempfile(paste0("prior-exposure-missing-id-", label, "-"))
  missing_id_error <- tryCatch(
    publish_prior_exposure_dataset(
      missing_id_candidate, missing_id_path, schema, c(250L, 500L, 1000L)
    ),
    error = identity
  )
  record_expected_contract_failure(
    paste(label, "missing public transaction identifier"),
    {
      assert_true(
        inherits(missing_id_error, "error"),
        paste(label, "must reject a missing public transaction identifier")
      )
    }
  )
}

# Streaming stages must preserve chunk-local contracts without accumulation.
assert_true(
  assert_streaming_seam_exists,
  "The shared utility must expose the streaming orchestration seam."
)
streaming_results <- list()
for (label in names(producer_specs)) {
  spec <- producer_specs[[label]]
  axes <- strsplit(label, "_", fixed = TRUE)[[1]]
  producer_env <- source_prior_exposure_producer(spec$path)
  producer_env$CONFIG$processed_dir <- empty_then_populated_root
  producer_env$CONFIG$site_group_crosswalk_path <- file.path(
    empty_then_populated_root, "spills", "matched_events", "site_group_crosswalk.parquet"
  )
  producer_env$CONFIG$radius_thresholds <- c(250L, 500L)
  producer_env$CONFIG$chunk_size <- 1L
  data <- producer_env$load_data()
  output_path <- tempfile(paste0("prior-exposure-stream-", label, "-"))
  written_chunks <- integer()
  observing_writer <- function(chunk, stage_path, chunk_index) {
    written_chunks <<- c(written_chunks, as.integer(chunk_index))
    prior_exposure_write_chunk(chunk, stage_path, chunk_index)
  }
  prior_exposure_stream(
    data, output_path,
    profile = prior_exposure_public_stream_profile(write = observing_writer)
  )
  reopened <- arrow::open_dataset(output_path)
  result <- reopened |>
    dplyr::collect() |>
    data.table::as.data.table()
  data.table::setorderv(result, spec$grain)
  streaming_results[[label]] <- result

  expected_written_chunks <- if (grepl("site$", label)) 2L else c(1L, 2L)
  assert_identical(
    written_chunks,
    expected_written_chunks,
    paste(label, "must write no fragment for an empty site chunk and every radius chunk")
  )
  assert_identical(
    prior_exposure_schema_signature(reopened$schema),
    variant_schema_signatures[[label]],
    paste(label, "streaming output must reopen with the literal public schema")
  )
  assert_identical(
    sort(unique(result$radius)),
    c(250L, 500L),
    paste(label, "streaming output must preserve exact integer radii")
  )
  expected_rows <- if (grepl("site$", label)) 2L else 4L
  assert_identical(
    nrow(result), expected_rows,
    paste(label, "streaming output must conserve its exact row total")
  )
  if (grepl("site$", label)) {
    assert_identical(
      unique(result[[spec$id]]), "002",
      paste(label, "must preserve the populated chunk after an empty first chunk")
    )
  } else {
    assert_identical(
      sort(unique(result[[spec$id]])), c("001", "002"),
      paste(label, "must preserve two same-radius chunk key sets without overwrite")
    )
    zero_rows <- result[get(spec$id) == 1L]
    assert_true(
      all(zero_rows$spill_count == 0) && all(zero_rows$spill_hrs == 0) &&
        all(zero_rows$n_spill_sites == 0L) &&
        all(is.na(zero_rows$mean_distance)) && all(is.na(zero_rows$min_distance)) &&
        all(!zero_rows$has_missing_site),
      paste(label, "no-site first chunk must write its complete zero grid")
    )
  }
}

local({
  diagnostic_lines <- character()
  logger::log_appender(function(lines) {
    diagnostic_lines <<- c(diagnostic_lines, as.character(lines))
  })
  on.exit(logger::log_appender(logger::appender_console), add = TRUE)
  diagnostic_env <- source_prior_exposure_producer(producer_specs$sale_radius$path)
  diagnostic_env$CONFIG$processed_dir <- empty_then_populated_root
  diagnostic_env$CONFIG$site_group_crosswalk_path <- file.path(
    empty_then_populated_root,
    "spills", "matched_events",
    "site_group_crosswalk.parquet"
  )
  diagnostic_env$CONFIG$radius_thresholds <- c(250L, 500L)
  diagnostic_env$CONFIG$chunk_size <- 1L
  diagnostic_data <- diagnostic_env$load_data()
  prior_exposure_stream(
    diagnostic_data,
    tempfile("prior-exposure-stream-diagnostics-")
  )
  diagnostics <- paste(diagnostic_lines, collapse = "\n")
  for (term in c(
      "transactions=", "lookup_pairs=", "joined_events=", "output_rows=",
      "elapsed_seconds=", "stage="
  )) {
    assert_true(
      grepl(term, diagnostics, fixed = TRUE),
      paste("Streaming diagnostics must include", term)
    )
  }
  assert_true(
    !any(vapply(
      c("transaction_id=", "house_id=", "rental_id=", "site_id="),
      grepl, logical(1), x = diagnostics, fixed = TRUE
    )),
    "Streaming diagnostics must not log row-level identifiers."
  )
})

# Failures after a completed write and during stage validation must leave the
# last-known-good canonical generation untouched and avoid the promotion seam.
failure_env <- source_prior_exposure_producer(producer_specs$sale_radius$path)
failure_env$CONFIG$processed_dir <- empty_then_populated_root
failure_env$CONFIG$site_group_crosswalk_path <- file.path(
  empty_then_populated_root, "spills", "matched_events", "site_group_crosswalk.parquet"
)
failure_env$CONFIG$radius_thresholds <- c(250L, 500L)
failure_env$CONFIG$chunk_size <- 1L
failure_data <- failure_env$load_data()
failure_canonical <- tempfile("prior-exposure-stream-failure-")
prior_exposure_stream(failure_data, failure_canonical)
read_failure_publication <- function(path) {
  arrow::open_dataset(path) |>
    dplyr::collect() |>
    dplyr::arrange(.data$house_id, .data$radius)
}
failure_baseline <- read_failure_publication(failure_canonical)

failed_stage <- NA_character_
publisher_called <- FALSE
observing_first_write <- function(chunk, stage_path, chunk_index) {
  failed_stage <<- stage_path
  prior_exposure_write_chunk(chunk, stage_path, chunk_index)
}
fail_second_chunk <- function(transaction_ids, data, joined) {
  if (identical(transaction_ids, "002")) stop("injected second-chunk failure", call. = FALSE)
  prior_exposure_process_joined_chunk(transaction_ids, data, joined)
}
unreached_publisher <- function(...) {
  publisher_called <<- TRUE
  stop("publisher must not be reached", call. = FALSE)
}
after_write_error <- tryCatch(
  prior_exposure_stream(
    failure_data, failure_canonical,
    profile = prior_exposure_public_stream_profile(
      process = fail_second_chunk,
      write = observing_first_write,
      publish = unreached_publisher
    )
  ),
  error = identity
)
assert_true(
  inherits(after_write_error, "error") &&
    grepl("second-chunk", conditionMessage(after_write_error), fixed = TRUE) &&
    !publisher_called && !dir.exists(failed_stage),
  "A failure after the first write must clean the stage and never invoke publication."
)
assert_identical(
  read_failure_publication(failure_canonical), failure_baseline,
  "A failure after the first write must not alter the canonical generation."
)

promotion_calls <- 0L
rename_spy <- function(from, to) {
  promotion_calls <<- promotion_calls + 1L
  file.rename(from, to)
}
validating_publisher <- function(
    data, output_path, expected_schema, expected_radii, stage_path, expected_rows) {
  publish_prior_exposure_dataset(
    data, output_path, expected_schema, expected_radii,
    rename_path = rename_spy, stage_path = stage_path,
    expected_rows = expected_rows
  )
}
corrupt_stage_days <- function(stage_path) {
  fragment <- list.files(
    stage_path, pattern = "[.]parquet$", recursive = TRUE, full.names = TRUE
  )[[1L]]
  rows <- arrow::read_parquet(fragment)
  rows$n_days_in_window[[1L]] <- 29L
  arrow::write_parquet(rows, fragment)
}
validation_error <- tryCatch(
  prior_exposure_stream(
    failure_data, failure_canonical,
    before_publish = corrupt_stage_days,
    profile = prior_exposure_public_stream_profile(publish = validating_publisher)
  ),
  error = identity
)
assert_true(
  inherits(validation_error, "error") && promotion_calls == 0L,
  "Stage validation failure must occur before any canonical promotion rename."
)
assert_identical(
  read_failure_publication(failure_canonical), failure_baseline,
  "Stage validation failure must not alter the canonical generation."
)

# Chunk-local drift must fail before promotion.
assert_stream_mutation_fails <- function(label, mutate_result, expected_message) {
  promotion_reached <- FALSE
  mutate_chunk <- function(transaction_ids, data, joined) {
    result <- prior_exposure_process_joined_chunk(transaction_ids, data, joined)
    mutate_result(result)
  }
  error <- tryCatch(
    prior_exposure_stream(
      failure_data,
      tempfile(paste0("prior-exposure-stream-invalid-", label, "-")),
      profile = prior_exposure_public_stream_profile(
        process = mutate_chunk,
        publish = function(...) {
          promotion_reached <<- TRUE
          invisible(NULL)
        }
      )
    ),
    error = identity
  )
  assert_true(
    inherits(error, "error") &&
      grepl(expected_message, conditionMessage(error), fixed = TRUE) &&
      !promotion_reached,
    paste("Streaming must reject", label, "before promotion")
  )
}
assert_stream_mutation_fails(
  "duplicate chunk key",
  function(result) data.table::rbindlist(list(result, result[1L])),
  "duplicate public keys"
)
assert_stream_mutation_fails(
  "missing chunk key", function(result) result[-1L], "expected keys"
)
assert_stream_mutation_fails(
  "wrong radius",
  function(result) {
    result$radius[[1L]] <- 999L
    result
  },
  "expected keys"
)
for (invalid_rate in c(NaN, Inf, -Inf)) {
  assert_stream_mutation_fails(
    paste("invalid rate", invalid_rate),
    function(result) {
      result$spill_count_daily_avg[[1L]] <- invalid_rate
      result
    },
    "finite or NA"
  )
}
assert_stream_mutation_fails(
  "sub-30-day row",
  function(result) {
    result$n_days_in_window[[1L]] <- 29L
    result
  },
  "at least 30 complete days"
)

# All established outputs preserve finite rates and weekly = daily * seven.
for (label in names(prefix_results)) {
  result <- prefix_results[[label]]
  rate_columns <- c(
    "spill_count_daily_avg", "spill_hrs_daily_avg",
    "spill_count_weekly_avg", "spill_hrs_weekly_avg"
  )
  record_expected_contract_failure(
    paste(label, "finite-or-NA rates"),
    assert_true(
      all(vapply(
        result[, ..rate_columns],
        function(column) all(is.na(column) | is.finite(column)),
        logical(1)
      )),
      paste(label, "rates must be finite or NA")
    )
  )
  assert_true(
    all(
      is.na(result$spill_count_daily_avg) |
        result$spill_count_weekly_avg == result$spill_count_daily_avg * 7
    ) &&
      all(
        is.na(result$spill_hrs_daily_avg) |
          result$spill_hrs_weekly_avg == result$spill_hrs_daily_avg * 7
      ),
    paste(label, "weekly rates must equal daily rates times seven")
  )
}

# U2: shared measurement core -------------------------------------------------

# AE2 at truth-table level. One Site Group-year per atomic condition, plus the
# site-year the crosswalk never mentions, which only exists once the universe
# has been expanded around it.
core_evidence_rows <- tibble(
  site_id = c(1L, 1L, 1L, 1L),
  year = c(2021L, 2022L, 2024L, 2025L),
  annual_status = c(
    "absent", "reported_na", "reported_positive", "reported_positive"
  ),
  matched_event_count = c(0L, 0L, 0L, 3L)
)

core_universe <- expand_site_year_universe(
  core_evidence_rows,
  site_ids = 1L,
  years = 2021:2025
)
assert_identical(
  core_universe$annual_status,
  c(
    "absent", "reported_na", "absent",
    "reported_positive", "reported_positive"
  ),
  "An unmentioned Site Group-year must be filled as absent by the universe."
)
assert_identical(
  core_universe$matched_event_count,
  c(0L, 0L, 0L, 0L, 3L),
  "A filled Site Group-year must carry no matched events."
)

core_flags <- classify_annual_returns_evidence(core_universe)
assert_identical(
  core_flags$annual_returns_absent,
  c(TRUE, FALSE, TRUE, FALSE, FALSE),
  "annual_returns_absent must cover status absent and the missing site-year."
)
assert_identical(
  core_flags$annual_returns_na,
  c(FALSE, TRUE, FALSE, FALSE, FALSE),
  "annual_returns_na must cover status reported_na alone."
)
assert_identical(
  core_flags$reported_positive_without_matched_events,
  c(FALSE, FALSE, FALSE, TRUE, FALSE),
  "Only reported_positive with zero matched events must raise the third flag."
)

# A caller that does not read matched_event_count must leave the third flag
# unknown rather than falsely FALSE, so a verdict that ORs it is loud.
assert_true(
  all(is.na(
    classify_annual_returns_evidence(
      dplyr::select(core_universe, -"matched_event_count")
    )$reported_positive_without_matched_events[
      core_universe$annual_status == "reported_positive"
    ]
  )),
  "Without matched_event_count the third flag must be NA, not FALSE."
)

core_prefix <- reduce_evidence_flags_to_prefix(core_flags)
assert_identical(
  core_prefix$cutoff_year,
  2021:2025,
  "The prefix reducer must keep one row per cutoff year, in year order."
)
assert_identical(
  core_prefix$annual_returns_absent,
  c(TRUE, TRUE, TRUE, TRUE, TRUE),
  "A flag raised at the first year must stay raised at every later cutoff."
)
assert_identical(
  core_prefix$annual_returns_na,
  c(FALSE, TRUE, TRUE, TRUE, TRUE),
  "The prefix reducer must accumulate reported_na from the year it appears."
)
assert_identical(
  core_prefix$reported_positive_without_matched_events,
  c(FALSE, FALSE, FALSE, TRUE, TRUE),
  "The prefix reducer must accumulate the matched-event flag from 2024."
)

# The prefix reducer accumulates within a Site Group, never across two.
core_two_sites <- expand_site_year_universe(
  tibble(
    site_id = c(1L, 1L, 2L, 2L),
    year = c(2021L, 2022L, 2021L, 2022L),
    annual_status = c(
      "absent", "reported_zero", "reported_zero", "reported_zero"
    ),
    matched_event_count = c(0L, 0L, 0L, 0L)
  ),
  site_ids = c(1L, 2L), years = 2021:2022
)
assert_identical(
  reduce_evidence_flags_to_prefix(
    classify_annual_returns_evidence(core_two_sites)
  )$annual_returns_absent,
  c(TRUE, TRUE, FALSE, FALSE),
  "One Site Group's absence must not leak into another's prefix."
)

# Clipping, with per-row window bounds: the prior engine gives every
# transaction its own endpoint. The fixture straddles both window edges.
core_window_start <- as.POSIXct("2021-01-01 00:00:00", tz = "UTC")
core_clip_events <- data.table(
  event_id = 1:6,
  start_time = as.POSIXct(
    c(
      "2020-12-31 12:00:00", "2021-01-02 00:00:00", "2021-01-04 18:00:00",
      "2020-12-20 00:00:00", "2021-01-06 00:00:00", "2020-12-31 00:00:00"
    ),
    tz = "UTC"
  ),
  end_time = as.POSIXct(
    c(
      "2021-01-01 06:00:00", "2021-01-03 00:00:00", "2021-01-06 06:00:00",
      "2020-12-25 00:00:00", "2021-01-07 00:00:00", "2021-01-01 00:00:00"
    ),
    tz = "UTC"
  )
)
core_endpoints <- as.POSIXct(
  rep("2021-01-05 00:00:00", 6), tz = "UTC"
)
core_clipped <- clip_events_to_window(
  core_clip_events, core_window_start, core_endpoints
)
assert_identical(
  core_clipped$event_id,
  c(1L, 2L, 3L),
  paste(
    "Clipping must drop events wholly outside the window and the event that",
    "only touches window_start."
  )
)
assert_identical(
  core_clipped$event_hours,
  c(6, 24, 6),
  "Clipped hours must measure the overlap with the window only."
)
assert_identical(
  core_clipped$clipped_start,
  as.POSIXct(
    c("2021-01-01 00:00:00", "2021-01-02 00:00:00", "2021-01-04 18:00:00"),
    tz = "UTC"
  ),
  "Clipping must clamp an early start up to window_start."
)
assert_identical(
  core_clipped$clipped_end,
  as.POSIXct(
    c("2021-01-01 06:00:00", "2021-01-03 00:00:00", "2021-01-05 00:00:00"),
    tz = "UTC"
  ),
  "Clipping must clamp a late end down to that row's own window_end."
)

# The scalar and per-row paths must agree when every row shares one bound.
assert_identical(
  clip_events_to_window(
    core_clip_events, core_window_start, core_endpoints[1L]
  ),
  core_clipped,
  "A scalar window bound must match the same bound repeated per row."
)

# Per-row bounds must stay attached to their own event across the filter.
core_row_bounds <- clip_events_to_window(
  core_clip_events,
  core_window_start,
  as.POSIXct(
    c(
      "2021-01-01 03:00:00", "2021-01-05 00:00:00", "2021-01-05 00:00:00",
      "2021-01-05 00:00:00", "2021-01-05 00:00:00", "2021-01-05 00:00:00"
    ),
    tz = "UTC"
  )
)
assert_identical(
  core_row_bounds$event_id,
  c(1L, 2L, 3L),
  "A per-row window must not change which events survive here."
)
assert_identical(
  core_row_bounds$event_hours,
  c(3, 24, 6),
  "Each surviving event must be clipped by its own row's window_end."
)

assert_true(
  !any(c("clipped_start", "event_hours") %in% names(core_clip_events)),
  "Clipping must not add columns to the caller's own event table."
)

# The shared collapse must reproduce the prior engine's per-transaction,
# per-site totals. Hand-computed: site 7 has two overlapping events inside one
# 12-hour block, so the 12/24 rule counts them as one spill.
core_collapse_events <- data.table(
  transaction_id = c("t1", "t1", "t1", "t2"),
  site_id = c(7L, 7L, 8L, 7L),
  start_time = as.POSIXct(
    c(
      "2021-01-01 00:00:00", "2021-01-01 04:00:00",
      "2021-01-02 00:00:00", "2021-01-03 00:00:00"
    ),
    tz = "UTC"
  ),
  end_time = as.POSIXct(
    c(
      "2021-01-01 02:00:00", "2021-01-01 07:00:00",
      "2021-01-02 03:00:00", "2021-01-03 01:00:00"
    ),
    tz = "UTC"
  )
)
# Replicate the prior engine's inline clipping verbatim, so the equivalence
# checks below never lean on the very function they are meant to corroborate.
prior_engine_clip <- function(events, window_start) {
  clipped <- copy(events)
  clipped <- clipped[start_time < date_of_transfer & end_time >= window_start]
  endpoint <- clipped$date_of_transfer
  clipped[, `:=`(
    clamped_start = pmax(start_time, window_start),
    clamped_end = pmin(end_time, endpoint)
  )]
  clipped[, event_hours := as.numeric(difftime(
    clamped_end, clamped_start, units = "hours"
  ))]
  clipped[event_hours > 0]
}

core_collapse_events[, `:=`(
  house_id = transaction_id,
  date_of_transfer = as.POSIXct("2021-01-10 00:00:00", tz = "UTC")
)]
core_engine_clipped <- prior_engine_clip(
  core_collapse_events, core_window_start
)

# Clip equivalence against the engine still in place, not against hand values.
core_shared_clipped <- clip_events_to_window(
  core_collapse_events, core_window_start, core_collapse_events$date_of_transfer
)
assert_identical(
  core_shared_clipped$event_hours,
  core_engine_clipped$event_hours,
  "The shared clip must reproduce the prior engine's clipped hours exactly."
)
assert_identical(
  core_shared_clipped$clipped_start,
  core_engine_clipped$clamped_start,
  "The shared clip must reproduce the prior engine's clamped starts exactly."
)
assert_identical(
  core_shared_clipped$clipped_end,
  core_engine_clipped$clamped_end,
  "The shared clip must reproduce the prior engine's clamped ends exactly."
)

# Collapse equivalence: both sides start from the engine's own clipped events,
# so this compares the collapses alone. The prior engine passes its fuller sort
# key and na.rm = TRUE, matching what it does today.
# The engine now consumes the core's column names; the replicated historical
# clip above still uses the old ones, which is what makes it an independent
# check rather than a restatement of the new code.
core_engine_clipped <- copy(core_engine_clipped)[, `:=`(
  clipped_start = clamped_start, clipped_end = clamped_end
)]
core_collapsed <- collapse_events_by_group(
  core_engine_clipped,
  by = c("transaction_id", "site_id"),
  order_by = c("clipped_start", "clipped_end", "start_time", "end_time"),
  na.rm = TRUE
)
setkeyv(core_collapsed, c("transaction_id", "site_id"))

# Hand-computed: site 7 under t1 has two events inside one 12-hour block, so
# the 12/24 rule counts them as one spill across five spilling hours.
assert_identical(
  core_collapsed[.("t1", 7L), .(spill_hrs, spill_count)],
  data.table(spill_hrs = 5, spill_count = 1),
  "Two events inside one 12-hour block must collapse to one counted spill."
)
assert_identical(
  core_collapsed[.("t1", 8L), .(spill_hrs, spill_count)],
  data.table(spill_hrs = 3, spill_count = 1),
  "A second site under the same transaction must collapse separately."
)
assert_identical(
  core_collapsed[.("t2", 7L), .(spill_hrs, spill_count)],
  data.table(spill_hrs = 1, spill_count = 1),
  "The same site under a second transaction must collapse separately."
)

core_equivalence_lookup <- data.table(
  transaction_id = c("t1", "t1", "t2"),
  site_id = c(7L, 8L, 7L),
  distance_m = c(100, 200, 100),
  site_missing = FALSE,
  has_unknown_event_evidence = FALSE
)
core_engine_totals <- as.data.table(prior_exposure_calculate_metrics(
  core_equivalence_lookup, core_engine_clipped,
  market = "sale", grain = "site", radii = 1000L
))[, .(house_id, site_id, spill_hrs, spill_count)]
setkeyv(core_engine_totals, c("house_id", "site_id"))
assert_identical(
  core_engine_totals$spill_hrs,
  core_collapsed$spill_hrs,
  "The shared collapse must reproduce the prior engine's spill hours."
)
assert_identical(
  core_engine_totals$spill_count,
  core_collapsed$spill_count,
  "The shared collapse must reproduce the prior engine's spill counts."
)

# na.rm is the caller's call: the study family relies on an NA total reaching
# its own guard, so the default must not absorb one silently.
core_na_hours <- data.table(
  site_id = 1L,
  clipped_start = as.POSIXct(c("2021-01-01", "2021-01-03"), tz = "UTC"),
  clipped_end = as.POSIXct(c("2021-01-02", "2021-01-04"), tz = "UTC"),
  event_hours = c(24, NA_real_)
)
assert_true(
  is.na(collapse_events_by_group(core_na_hours, by = "site_id")$spill_hrs),
  "A missing event hour must propagate by default rather than be dropped."
)
assert_identical(
  collapse_events_by_group(
    core_na_hours, by = "site_id", na.rm = TRUE
  )$spill_hrs,
  24,
  "na.rm = TRUE must drop a missing event hour, as the prior engine does."
)

# The rate helper owns both formulas, and the weekly one is defined through
# the daily one so the two cannot drift apart.
core_rates <- spill_window_rates(c(10, 0, NA_real_), 100L)
assert_identical(
  core_rates$daily_avg,
  c(0.1, 0, NA_real_),
  "The daily average must be the window total over its length in days."
)
assert_identical(
  core_rates$weekly_avg,
  core_rates$daily_avg * 7,
  "The weekly average must be the daily average times seven, bit for bit."
)
assert_true(
  isTRUE(all.equal(core_rates$weekly_avg, c(0.7, 0, NA_real_))),
  "The weekly average must be seven times the daily rate in magnitude."
)
assert_identical(
  spill_window_rates(c(10, 20), c(100L, 40L))$daily_avg,
  c(0.1, 0.5),
  "The rate helper must accept one window length per row."
)

# U3: the unmasked measurement tables ------------------------------------------

# Schema pins. These tables stay off the public enumerated list, so the tests
# are what catch field drift.
measurement_schema_signatures <- list(
  sale = c(
    house_id = "string", site_id = "int32", distance_m = "double",
    spill_hrs = "double", spill_count = "double",
    annual_returns_absent = "bool", annual_returns_na = "bool",
    reported_positive_without_matched_events = "bool",
    annual_returns_na_then_absent = "bool"
  ),
  rental = c(
    rental_id = "string", site_id = "int32", distance_m = "double",
    spill_hrs = "double", spill_count = "double",
    annual_returns_absent = "bool", annual_returns_na = "bool",
    reported_positive_without_matched_events = "bool",
    annual_returns_na_then_absent = "bool"
  )
)
for (market in names(measurement_schema_signatures)) {
  assert_identical(
    prior_exposure_schema_signature(prior_exposure_measurement_schema(market)),
    measurement_schema_signatures[[market]],
    paste(market, "measurement schema must match its pin exactly")
  )
  assert_true(
    !"radius" %in% prior_exposure_measurement_schema(market)$names,
    paste(market, "measurement table must carry no radius column")
  )
  for (field in c("price", "listing_price", "n_days_in_window",
                  "spill_count_daily_avg", "site_missing",
                  "has_unknown_event_evidence")) {
    assert_true(
      !field %in% prior_exposure_measurement_schema(market)$names,
      paste(market, "measurement table must not store", field)
    )
  }
}
assert_error_contains(
  prior_exposure_measurement_schema("both"),
  "market must be exactly one of",
  "The measurement schema must reject an unsupported market."
)

# The measurement tables stay off the public surface: the only way to reach a
# published prior-exposure schema is the four-variant switch, and "measurement"
# is not one of its grains.
assert_error_contains(
  prior_exposure_public_schema("sale", "measurement"),
  "grain must be exactly one of",
  "The public schema switch must not resolve the measurement grain."
)
assert_error_contains(
  prior_exposure_variant("rental", "measurement"),
  "grain must be exactly one of",
  "The public variant switch must not resolve the measurement grain."
)
for (market in c("sale", "rental")) {
  assert_identical(
    prior_exposure_measurement_contract(market)$grain,
    "measurement",
    paste(market, "measurement contract must declare its own grain")
  )
}

# A fixture with three transactions: 001 has two nearby Site Groups, 002 has
# one, and 003 has none at all. Site 20 is absent from the crosswalk entirely.
# Site 30 carries every positive evidence case inside the 2021-2023 lookback
# window at once: a reported_positive year with no matched events (2021), a
# reported_na year (2022), and an absent year (2024) that falls after the
# window, which is what the na-then-absent sequence requires.
write_measurement_fixture <- function(root) {
  dir.create(file.path(root, "transactions"), recursive = TRUE, showWarnings = FALSE)
  dir.create(file.path(root, "proximity"), recursive = TRUE, showWarnings = FALSE)
  event_dir <- file.path(root, "spills", "matched_events")
  dir.create(event_dir, recursive = TRUE, showWarnings = FALSE)

  ids <- c("001", "002", "003")
  endpoints <- as.POSIXct(rep("2023-06-01 00:00:00", 3L), tz = "UTC")
  arrow::write_parquet(
    tibble(
      house_id = ids, price = c(100000L, 200000L, 300000L),
      date_of_transfer = endpoints
    ),
    file.path(root, "transactions", "sales.parquet")
  )
  arrow::write_parquet(
    tibble(
      rental_id = ids, listing_price = c(1000, 2000, 3000),
      rented_est = endpoints
    ),
    file.path(root, "transactions", "rentals.parquet")
  )

  lookup <- tibble(
    transaction_id = c("001", "001", "002"),
    site_id = c(10L, 20L, 30L),
    distance_m = c(100, 400, 300)
  )
  arrow::write_parquet(
    transmute(
      lookup, house_id = .data$transaction_id, site_id = .data$site_id,
      distance_m = .data$distance_m
    ),
    file.path(root, "proximity", "sales_site_group_pairs_within_10km.parquet")
  )
  arrow::write_parquet(
    transmute(
      lookup, rental_id = .data$transaction_id, site_id = .data$site_id,
      distance_m = .data$distance_m
    ),
    file.path(root, "proximity", "rentals_site_group_pairs_within_10km.parquet")
  )

  crosswalk <- tidyr::expand_grid(site_id = c(10L, 30L), year = 2021:2024) |>
    mutate(
      water_company = "Test Water",
      annual_status = case_when(
        .data$site_id == 30L & .data$year == 2022L ~ "reported_na",
        .data$site_id == 30L & .data$year == 2024L ~ "absent",
        TRUE ~ "reported_positive"
      ),
      matched_event_count = if_else(
        .data$annual_status == "reported_positive" &
          !(.data$site_id == 30L & .data$year == 2021L),
        1L, 0L
      )
    )
  arrow::write_parquet(
    crosswalk, file.path(event_dir, "site_group_crosswalk.parquet")
  )
  arrow::write_parquet(
    tibble(
      site_id = c(10L, 10L),
      start_time = as.POSIXct(
        c("2021-06-01 00:00:00", "2022-01-01 00:00:00"), tz = "UTC"
      ),
      end_time = as.POSIXct(
        c("2021-06-02 00:00:00", "2022-01-01 06:00:00"), tz = "UTC"
      ),
      year = c(2021L, 2022L)
    ),
    file.path(event_dir, "spill_events_matched.parquet")
  )
  invisible(root)
}

measurement_config <- function(root, market, output_path) {
  list(
    market = market,
    processed_dir = root,
    output_path = output_path,
    radius_thresholds = c(250, 500),
    base_year = 2021,
    window_start = as.POSIXct("2021-01-01 00:00:00", tz = "UTC"),
    chunk_size = 1L,
    site_group_crosswalk_path = file.path(
      root, "spills", "matched_events", "site_group_crosswalk.parquet"
    )
  )
}

measurement_root <- tempfile("prior-exposure-measurement-")
dir.create(measurement_root, recursive = TRUE)
write_measurement_fixture(measurement_root)

for (market in c("sale", "rental")) {
  id_column <- if (market == "sale") "house_id" else "rental_id"
  output_path <- tempfile(paste0("measurement-", market, "-"))
  prior_exposure_build_measurement(
    measurement_config(measurement_root, market, output_path), market
  )

  reopened <- arrow::open_dataset(output_path)
  assert_identical(
    prior_exposure_schema_signature(reopened$schema),
    measurement_schema_signatures[[market]],
    paste(market, "measurement table must reopen with its pinned schema")
  )
  published <- data.table::as.data.table(dplyr::collect(reopened))
  data.table::setorderv(published, c(id_column, "site_id"))

  # Transaction 003 has no nearby Site Group at all, so it contributes no row.
  assert_identical(
    published[[id_column]],
    c("001", "001", "002"),
    paste(
      market,
      "must carry only real pairs inside the maximum radius, and no row for a",
      "transaction with no nearby Site Group"
    )
  )
  assert_identical(
    published$site_id, c(10L, 20L, 30L),
    paste(market, "must key on the actual nearby Site Groups")
  )
  assert_identical(
    published$distance_m, c(100, 400, 300),
    paste(market, "must carry each pair's own distance, not a radius")
  )
  assert_true(
    !anyNA(published[[id_column]]) && !anyNA(published$site_id),
    paste(market, "must contain no NA keys")
  )

  # Site 10 spills 24 hours in 2021 and 6 hours on 2022-01-01, both inside the
  # window ending at the 2023-06-01 endpoint: 30 hours. The 24-hour event
  # counts twice under the 12/24 rule, opening a 12-hour block and running one
  # 24-hour block past it, and the 6-hour event opens a third block.
  assert_identical(
    published[site_id == 10L, .(spill_hrs, spill_count)],
    data.table(spill_hrs = 30, spill_count = 3),
    paste(market, "must store window-clipped hours and 12/24 spill counts")
  )
  # Site 20 is absent from the crosswalk, so it has no events and reads absent.
  assert_identical(
    published[site_id == 20L, .(spill_hrs, spill_count)],
    data.table(spill_hrs = 0, spill_count = 0),
    paste(market, "must record a measured zero for a pair with no events")
  )
  # Site 30 has no events of its own, so it is a measured zero too.
  assert_identical(
    published[site_id == 30L, .(spill_hrs, spill_count)],
    data.table(spill_hrs = 0, spill_count = 0),
    paste(market, "must record a measured zero for an evidence-flagged pair")
  )

  # R3: each of the first three flags is true when its condition holds in at
  # least one year of the lookback window, and false otherwise. Site 30's
  # absent year is 2024, outside the 2021-2023 window, so it stays unflagged
  # as absent while still raising the na-then-absent sequence.
  assert_identical(
    published$annual_returns_absent, c(FALSE, TRUE, FALSE),
    paste(market, "must flag a Site Group missing from the crosswalk as absent")
  )
  assert_identical(
    published$annual_returns_na, c(FALSE, FALSE, TRUE),
    paste(market, "must flag a reported_na year inside the lookback window")
  )
  assert_identical(
    published$reported_positive_without_matched_events, c(FALSE, FALSE, TRUE),
    paste(
      market,
      "must flag an eventless reported_positive year inside the lookback window"
    )
  )
  assert_identical(
    published$annual_returns_na_then_absent, c(FALSE, FALSE, TRUE),
    paste(
      market,
      "must raise the sequence flag on reported_na followed by a later absent"
    )
  )

  # AE8: a duplicated lookup pair must stop publication by name, with no
  # silent min(distance_m) collapse anywhere (R13).
  duplicate_root <- tempfile("prior-exposure-measurement-duplicate-")
  dir.create(duplicate_root, recursive = TRUE)
  write_measurement_fixture(duplicate_root)
  lookup_file <- if (market == "sale") {
    file.path(duplicate_root, "proximity", "sales_site_group_pairs_within_10km.parquet")
  } else {
    file.path(duplicate_root, "proximity", "rentals_site_group_pairs_within_10km.parquet")
  }
  duplicated_lookup <- arrow::read_parquet(lookup_file)
  arrow::write_parquet(
    dplyr::bind_rows(duplicated_lookup, duplicated_lookup[1, ]), lookup_file
  )
  duplicate_output <- tempfile(paste0("measurement-duplicate-", market, "-"))
  assert_error_contains(
    prior_exposure_build_measurement(
      measurement_config(duplicate_root, market, duplicate_output), market
    ),
    "duplicate transaction-site pair",
    paste(market, "must reject a duplicated transaction-site pair")
  )
  duplicate_error <- tryCatch(
    prior_exposure_build_measurement(
      measurement_config(duplicate_root, market, duplicate_output), market
    ),
    error = conditionMessage
  )
  assert_true(
    grepl("site_id=10", duplicate_error, fixed = TRUE) &&
      grepl(paste0(id_column, "=001"), duplicate_error, fixed = TRUE),
    paste(market, "must name the duplicate key it rejected")
  )
  assert_true(
    !dir.exists(duplicate_output),
    paste(market, "must publish nothing when the pair gate fails")
  )
}

# The stage gate is what catches a duplicate pair split across two fragments,
# which the chunk-local gate cannot see. It streams row groups rather than
# collecting the stage, so it needs its own fixtures.
measurement_stage_contract <- prior_exposure_measurement_contract("sale")
write_measurement_stage <- function(fragments) {
  stage <- tempfile("measurement-stage-")
  dir.create(stage, recursive = TRUE)
  for (index in seq_along(fragments)) {
    arrow::write_parquet(
      fragments[[index]],
      file.path(stage, sprintf("chunk-%010d-0.parquet", index))
    )
  }
  stage
}
measurement_stage_row <- function(id, site_id) {
  tibble(
    house_id = id, site_id = as.integer(site_id), distance_m = 100,
    spill_hrs = 1, spill_count = 1,
    annual_returns_absent = FALSE, annual_returns_na = FALSE,
    reported_positive_without_matched_events = FALSE,
    annual_returns_na_then_absent = FALSE
  )
}

clean_stage <- write_measurement_stage(list(
  measurement_stage_row("001", 10L), measurement_stage_row("002", 20L)
))
assert_true(
  isTRUE(prior_exposure_validate_measurement_stage(
    clean_stage, prior_exposure_measurement_schema("sale"), 2,
    measurement_stage_contract
  )),
  "A clean measurement stage must validate across fragments."
)

split_duplicate_stage <- write_measurement_stage(list(
  measurement_stage_row("001", 10L), measurement_stage_row("001", 10L)
))
assert_error_contains(
  prior_exposure_validate_measurement_stage(
    split_duplicate_stage, prior_exposure_measurement_schema("sale"), 2,
    measurement_stage_contract
  ),
  "duplicate transaction-site pair",
  "The stage gate must catch a duplicate pair split across two fragments."
)
assert_error_contains(
  prior_exposure_validate_measurement_stage(
    clean_stage, prior_exposure_measurement_schema("sale"), 3,
    measurement_stage_contract
  ),
  "row count mismatch",
  "The streaming scan must conserve rows against the expected total."
)
assert_error_contains(
  prior_exposure_validate_measurement_stage(
    write_measurement_stage(list(
      dplyr::mutate(measurement_stage_row("001", 10L), spill_hrs = NULL)
    )),
    prior_exposure_measurement_schema("sale"), 1, measurement_stage_contract
  ),
  "schema mismatch",
  "The stage gate must reject a staged fragment that drifts from the schema."
)

# U4: the derivation layer over measurement rows ------------------------------

# AE2 at derivation level. One transaction per evidence case, all at 100m:
# t1 status absent, t2 a site-year row the crosswalk never mentions (which
# arrives at the measurement grain as annual_returns_absent, exactly like t1),
# t3 reported_na, t4 reported_positive with zero matched events, t5
# reported_positive with matched events. t6 is in the ledger but has no nearby
# Site Group at all.
derivation_case_flags <- data.table(
  transaction_id = sprintf("t%d", 1:5),
  annual_returns_absent = c(TRUE, TRUE, FALSE, FALSE, FALSE),
  annual_returns_na = c(FALSE, FALSE, TRUE, FALSE, FALSE),
  reported_positive_without_matched_events = c(FALSE, FALSE, FALSE, TRUE, FALSE)
)
derivation_measurement <- data.table(
  house_id = derivation_case_flags$transaction_id,
  site_id = 10L + seq_len(5L),
  distance_m = 100,
  spill_hrs = as.double(1:5),
  spill_count = as.double(1:5),
  annual_returns_absent = derivation_case_flags$annual_returns_absent,
  annual_returns_na = derivation_case_flags$annual_returns_na,
  reported_positive_without_matched_events =
    derivation_case_flags$reported_positive_without_matched_events,
  annual_returns_na_then_absent = c(FALSE, FALSE, TRUE, FALSE, FALSE)
)
derivation_ledger <- data.table(
  transaction_id = sprintf("t%d", 1:6),
  transaction_value = as.double(1:6) * 100000,
  n_days_in_window = 100L
)
setkey(derivation_ledger, transaction_id)
derivation_data <- function(grain) {
  list(
    contract = prior_exposure_variant("sale", grain),
    config = list(radius_thresholds = c(250, 500)),
    transaction_dt = derivation_ledger
  )
}

derivation_site <- prior_exposure_derive_site_grain(
  derivation_measurement, sprintf("t%d", 1:6), derivation_data("site")
)
setorderv(derivation_site, c("house_id", "site_id", "radius"))
assert_identical(
  sort(unique(derivation_site$house_id)),
  sprintf("t%d", 1:5),
  "The site-grain derivation must omit a transaction with no nearby Site Group."
)
assert_identical(
  derivation_site[radius == 250, is.na(spill_hrs)],
  c(TRUE, TRUE, TRUE, TRUE, FALSE),
  paste(
    "The site-grain derivation must mask absent, crosswalk-missing,",
    "reported_na, and unmatched-positive cases, and keep the matched case."
  )
)
assert_identical(
  derivation_site[radius == 250, is.na(spill_count)],
  derivation_site[radius == 250, is.na(spill_hrs)],
  "The site-grain verdict must mask both spill measures together."
)
assert_identical(
  derivation_site[radius == 250, site_missing],
  c(TRUE, TRUE, FALSE, FALSE, FALSE),
  paste(
    "The published site_missing column must be annual_returns_absent renamed,",
    "not the masking verdict."
  )
)
assert_true(
  !any(c(
    "annual_returns_absent", "annual_returns_na",
    "reported_positive_without_matched_events", "annual_returns_na_then_absent"
  ) %in% names(derivation_site)),
  "The site-grain derivation must not publish the atomic evidence flags."
)
assert_identical(
  derivation_site[house_id == "t5", spill_hrs_daily_avg],
  c(0.05, 0.05),
  "The site-grain derivation must attach rates through the shared helper."
)
assert_true(
  all(is.na(derivation_site[house_id == "t1", spill_hrs_daily_avg])),
  "A masked site-grain row must carry unknown rates."
)

derivation_radius <- prior_exposure_derive_radius_grain(
  derivation_measurement, sprintf("t%d", 1:6), derivation_data("radius")
)
setorderv(derivation_radius, c("house_id", "radius"))
assert_identical(
  sort(unique(derivation_radius$house_id)),
  sprintf("t%d", 1:6),
  paste(
    "The radius-grain derivation must re-enumerate the transaction universe",
    "from the ledger, including a transaction with no nearby Site Group."
  )
)
assert_identical(
  derivation_radius[radius == 250, has_missing_site],
  c(TRUE, TRUE, FALSE, FALSE, FALSE, FALSE),
  paste(
    "has_missing_site must keep publishing annual_returns_absent alone after",
    "the Stage-2 mask widens."
  )
)
# AE3 at fixture level: the radius grain moves onto the three-flag verdict, so
# t3 (reported_na) and t4 (unmatched positive) join the two absence cases as
# masked rows, and nothing else moves.
stage1_radius_masked <- c(TRUE, TRUE, FALSE, FALSE, FALSE, FALSE)
stage2_radius_masked <- derivation_radius[radius == 250, is.na(spill_hrs)]
assert_identical(
  stage2_radius_masked,
  c(TRUE, TRUE, TRUE, TRUE, FALSE, FALSE),
  paste(
    "The radius-grain derivation must mask the absent, crosswalk-missing,",
    "reported_na, and unmatched-positive cases on the event-evidence verdict."
  )
)
assert_identical(
  derivation_radius[radius == 250, is.na(spill_count)],
  stage2_radius_masked,
  "The radius-grain verdict must mask both spill measures together."
)
assert_identical(
  derivation_radius[radius == 250, house_id][
    stage2_radius_masked & !stage1_radius_masked
  ],
  c("t3", "t4"),
  paste(
    "The rows that newly turn unknown must be exactly the ones the two added",
    "flags predict."
  )
)
assert_identical(
  derivation_radius[radius == 250, spill_hrs][!stage2_radius_masked],
  c(5, 0),
  "No radius-grain value outside the new mask may move."
)
assert_true(
  all(is.na(derivation_radius[house_id == "t4", spill_hrs_weekly_avg])),
  "A newly masked radius-grain row must carry unknown rates."
)
assert_identical(
  derivation_radius[radius == 250, annual_returns_na_then_absent],
  c(FALSE, FALSE, TRUE, FALSE, FALSE, FALSE),
  "The radius-grain derivation must carry the sequence flag through unchanged."
)
# AE5, second half: with the implication above holding at the Site Group grain,
# every radius-grain row the sequence flag marks is already unknown under the
# Stage-2 verdict. The hedonic's manual `!annual_returns_na_then_absent` filter
# therefore removed nothing its `!is.na(...)` filters did not already remove,
# which is what licenses deleting it.
radius_exposure_columns <- c(
  "spill_hrs", "spill_count",
  "spill_count_daily_avg", "spill_hrs_daily_avg",
  "spill_count_weekly_avg", "spill_hrs_weekly_avg"
)
sequence_flagged_radius <- derivation_radius[annual_returns_na_then_absent == TRUE]
assert_true(
  nrow(sequence_flagged_radius) > 0L,
  "The redundancy proof needs at least one sequence-flagged radius-grain row."
)
assert_true(
  all(vapply(
    radius_exposure_columns,
    function(column) all(is.na(sequence_flagged_radius[[column]])),
    logical(1)
  )),
  paste(
    "annual_returns_na_then_absent = TRUE must imply unknown spill_hrs,",
    "spill_count, and all four averages at the radius grain, so dropping the",
    "hedonic's manual exclusion cannot change its estimation sample."
  )
)
assert_identical(
  derivation_radius[house_id == "t6", .(spill_hrs, spill_count, n_spill_sites)],
  data.table(
    spill_hrs = c(0, 0), spill_count = c(0, 0), n_spill_sites = c(0L, 0L)
  ),
  "A no-site transaction must keep its complete zero radius grid."
)
assert_identical(
  derivation_radius[house_id == "t5", spill_count_weekly_avg],
  rep(5 / 100 * 7, 2L),
  "The radius-grain derivation must attach rates through the shared helper."
)

if (length(expected_contract_failures) > 0L) {
  stop(
    "Expected not-yet-implemented prior-exposure contracts:\n- ",
    paste(expected_contract_failures, collapse = "\n- "),
    call. = FALSE
  )
}

message("Prior-exposure producer contract tests passed")
