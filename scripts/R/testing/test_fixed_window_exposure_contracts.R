# ==============================================================================
# Fixed-Window Exposure Contract Tests
# ==============================================================================
#
# Focused, deterministic contracts for the fixed-window exposure builder on
# small in-memory and on-disk fixtures. Run from the repository root with
# plain Rscript.
#
# ==============================================================================

suppressPackageStartupMessages({
  library(arrow)
  library(data.table)
  library(dplyr)
  library(here)
  library(tibble)
})

source(here::here("scripts", "R", "utils", "spill_aggregation_utils.R"))
source(here::here("scripts", "R", "utils", "site_group_utils.R"))
source(here::here("scripts", "R", "utils", "dataset_publication_utils.R"))
source(here::here("scripts", "R", "utils", "prior_exposure_utils.R"))
source(here::here("scripts", "R", "utils", "fixed_window_exposure_utils.R"))

logger::log_threshold(logger::WARN)
options(warn = 2)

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

utc <- function(x) as.POSIXct(x, tz = "UTC")
data_start <- utc("2021-01-01 00:00:00")

# Window start and day cap -----------------------------------------------------

ledger <- data.table(
  transaction_id = c("a", "b"),
  transaction_value = c(1, 2),
  transaction_endpoint = data_start + c(400, 200) * 86400
)
ledger[, n_days_in_window := prior_exposure_complete_days(transaction_endpoint, data_start)]
ledger[, cutoff_year := as.integer(format(transaction_endpoint - 1, "%Y", tz = "UTC"))]

windowed <- fixed_window_transactions(ledger, data_start, 365L)
assert_identical(
  windowed$window_start,
  utc(c("2021-02-05", "2021-01-01")),
  "A long transaction opens 365 days before its endpoint and a short one at the data start."
)
assert_identical(
  windowed$n_days_in_window, c(365L, 200L),
  "n_days_in_window must be capped at the window length."
)
assert_identical(windowed$start_year, c(2021L, 2021L), "start_year is the UTC year of the window start.")

uncapped <- fixed_window_transactions(ledger, data_start, Inf)
assert_identical(
  uncapped$window_start, rep(data_start, 2),
  "An uncapped window opens at the data start for every transaction."
)
assert_identical(
  uncapped$n_days_in_window, ledger$n_days_in_window,
  "An uncapped window leaves n_days_in_window unchanged."
)

# Clipping and the 12/24 count -------------------------------------------------

window_open <- utc("2022-03-01 00:00:00")
clip_pairs <- data.table(
  transaction_id = "t", site_id = 1L,
  window_start = window_open, transaction_endpoint = utc("2023-03-01")
)
clip_events <- data.table(
  site_id = 1L,
  start_time = window_open + c(-48, -11, 11.5) * 3600,
  end_time = window_open + c(-40, 1, 12) * 3600
)
setkey(clip_events, site_id)
clip_totals <- fixed_window_pair_measures(clip_pairs, clip_events)
assert_true(
  isTRUE(all.equal(clip_totals$spill_hrs, 1.5)),
  "A straddling event is clipped to the window start and an earlier event contributes nothing."
)
assert_identical(
  clip_totals$spill_count, 1,
  "The 12/24 count runs on the clipped events, restarting its blocks at the window start."
)
assert_identical(
  count_spills(clip_events$start_time[2:3], clip_events$end_time[2:3]), 2,
  "The unclipped events would count twice, so the fixture separates the two counts."
)
empty_totals <- fixed_window_pair_measures(
  clip_pairs, clip_events[start_time > utc("2030-01-01")]
)
assert_identical(
  c(empty_totals$spill_hrs, empty_totals$spill_count), c(0, 0),
  "A pair without events in its window is a measured zero."
)

# Completeness over the window years -------------------------------------------

flag_crosswalk <- tidyr::expand_grid(site_id = 1:6, year = 2021:2024) |>
  mutate(
    annual_status = case_when(
      site_id %in% c(1L, 2L, 6L) & year == 2021L ~ "absent",
      site_id == 2L & year == 2022L ~ "reported_na",
      site_id %in% c(5L, 6L) & year == 2023L ~ "absent",
      site_id == 5L & year == 2022L ~ "reported_zero",
      TRUE ~ "reported_positive"
    ),
    matched_event_count = if_else(
      (site_id == 3L & year == 2022L) | annual_status != "reported_positive",
      0L, 2L
    )
  )
site_year_flags <- fixed_window_site_year_flags(flag_crosswalk, 2021:2024)

mid_2023 <- fixed_window_transactions(
  data.table(
    transaction_id = "m", transaction_value = 1,
    transaction_endpoint = utc("2023-06-15"),
    n_days_in_window = prior_exposure_complete_days(utc("2023-06-15"), data_start),
    cutoff_year = 2023L
  ),
  data_start, 365L
)
assert_identical(mid_2023$start_year, 2022L, "A mid-2023 window opens in 2022.")
mid_pairs <- mid_2023[rep(1L, 7L)][, site_id := c(1:6, 99L)]
mid_flags <- fixed_window_pair_flags(mid_pairs, site_year_flags)
unknown <- with(mid_flags, annual_returns_absent | annual_returns_na |
  reported_positive_without_matched_events)
assert_identical(
  unknown, c(FALSE, TRUE, TRUE, FALSE, TRUE, TRUE, TRUE),
  paste(
    "A 2021 absence must not mask a mid-2023 window, while a 2022 reported_na,",
    "a 2022 reported_positive without matched events, a 2023 absence, a 2023 absence after a 2021 absence,",
    "and a Site Group missing from the crosswalk must."
  )
)
assert_identical(
  mid_flags$annual_returns_absent[7], TRUE,
  "A Site Group missing from the crosswalk reads as absent."
)

new_year <- fixed_window_transactions(
  data.table(
    transaction_id = "n", transaction_value = 1,
    transaction_endpoint = utc("2023-01-01"),
    n_days_in_window = prior_exposure_complete_days(utc("2023-01-01"), data_start),
    cutoff_year = 2022L
  ),
  data_start, 365L
)
assert_identical(
  c(new_year$start_year, new_year$cutoff_year), c(2022L, 2022L),
  "A window ending on 1 January 2023 touches 2022 only."
)
new_year_flags <- fixed_window_pair_flags(
  new_year[rep(1L, 2L)][, site_id := c(1L, 5L)], site_year_flags
)
assert_identical(
  new_year_flags$annual_returns_absent, c(FALSE, FALSE),
  "A window ending on 1 January 2023 needs the 2022 record only."
)

# Uncapped equivalence with the prior engine -----------------------------------

write_engine_fixture <- function(root) {
  dir.create(file.path(root, "transactions"), recursive = TRUE, showWarnings = FALSE)
  dir.create(file.path(root, "proximity"), recursive = TRUE, showWarnings = FALSE)
  event_dir <- file.path(root, "spills", "matched_events")
  dir.create(event_dir, recursive = TRUE, showWarnings = FALSE)
  arrow::write_parquet(
    tibble(
      house_id = sprintf("%03d", 1:7),
      price = c(100000L, 200000L, 300000L, 400000L, 500000L, 600000L, 700000L),
      date_of_transfer = utc(c(
        "2021-03-01", "2022-06-15", "2023-01-01", "2023-06-15",
        "2024-02-01", "2021-01-10", "2023-09-01"
      ))
    ),
    file.path(root, "transactions", "sales.parquet")
  )
  arrow::write_parquet(
    tibble(
      house_id = c("001", "002", "003", "004", "005", "002", "004", "005", "005", "003"),
      site_id = c(10L, 10L, 10L, 10L, 10L, 20L, 20L, 30L, 40L, 50L),
      distance_m = c(100, 100, 100, 100, 100, 200, 200, 240, 400, 150)
    ),
    file.path(root, "proximity", "sales_site_group_pairs_within_10km.parquet")
  )
  event_starts <- utc(c(
    "2021-02-01 10:00:00", "2021-12-31 20:00:00", "2022-06-14 22:00:00",
    "2022-12-31 23:00:00", "2023-03-01 06:00:00", "2023-06-14 12:00:00",
    "2022-03-01 00:00:00", "2022-03-01 13:00:00", "2023-02-01 05:00:00",
    "2023-05-01 00:00:00", "2024-01-15 09:00:00", "2021-07-01 00:00:00"
  ))
  event_ends <- event_starts + c(4, 12, 5, 3, 30, 2, 1, 2, 6, 50, 3, 8) * 3600
  arrow::write_parquet(
    tibble(
      site_id = c(rep(10L, 6), 20L, 20L, 30L, 40L, 40L, 50L),
      start_time = event_starts,
      end_time = event_ends,
      year = as.integer(format(event_starts, "%Y", tz = "UTC"))
    ),
    file.path(event_dir, "spill_events_matched.parquet")
  )
  arrow::write_parquet(
    tidyr::expand_grid(site_id = c(10L, 20L, 30L, 40L), year = 2021:2024) |>
      mutate(
        water_company = "Test Water",
        annual_status = case_when(
          site_id == 20L & year == 2021L ~ "absent",
          site_id == 30L & year == 2022L ~ "reported_na",
          TRUE ~ "reported_positive"
        ),
        matched_event_count = if_else(
          annual_status != "reported_positive" | (site_id == 40L & year == 2023L),
          0L, 1L
        )
      ),
    file.path(event_dir, "site_group_crosswalk.parquet")
  )
  invisible(root)
}

fixture_root <- tempfile("fixed-window-contract-")
write_engine_fixture(fixture_root)
fixture_config <- function(window_days, output_path = NULL) {
  list(
    market = "sale",
    processed_dir = fixture_root,
    output_path = output_path,
    site_output_path = if (!is.null(output_path)) paste0(output_path, "_site_group_pairs"),
    radius_thresholds = c(250, 500),
    base_year = 2021,
    window_start = data_start,
    window_days = window_days,
    chunk_size = 2,
    site_group_crosswalk_path = file.path(
      fixture_root, "spills", "matched_events", "site_group_crosswalk.parquet"
    )
  )
}
fixture_crosswalk <- as.data.frame(arrow::read_parquet(
  fixture_config(Inf)$site_group_crosswalk_path
))

suppressMessages({
  engine_data <- prior_exposure_load_data(fixture_config(Inf), "sale", "radius")
})
engine_chunk <- prior_exposure_process_chunk(
  engine_data$transaction_dt$transaction_id, engine_data
) |>
  prior_exposure_prepare_public("sale", "radius")

uncapped_data <- fixed_window_prepare(engine_data, fixture_crosswalk, fixture_config(Inf))
assert_identical(
  sort(uncapped_data$transaction_dt$transaction_id),
  c("001", "002", "003", "004", "005"),
  "The ledger keeps eligible transactions with a Site Group within the largest radius."
)
uncapped_chunk <- fixed_window_radius_chunk(
  fixed_window_pairs(uncapped_data$transaction_dt$transaction_id, uncapped_data), uncapped_data
)
shared_columns <- intersect(names(uncapped_chunk), names(engine_chunk))
assert_identical(
  shared_columns, uncapped_data$schema$names,
  "Every fixed-window column is a prior-engine column."
)
engine_shared <- engine_chunk[house_id %in% uncapped_chunk$house_id, ..shared_columns]
setorder(engine_shared, house_id, radius)
uncapped_sorted <- copy(uncapped_chunk)
setorder(uncapped_sorted, house_id, radius)
assert_true(
  isTRUE(all.equal(
    as.data.frame(uncapped_sorted), as.data.frame(engine_shared),
    tolerance = 1e-12, check.attributes = FALSE
  )),
  "With window_days = Inf the chunk must reproduce prior_exposure_process_chunk()."
)
assert_true(
  any(is.na(engine_shared$spill_count)) && any(!is.na(engine_shared$spill_count)),
  "The fixture must exercise both masked and unmasked prior rows."
)

complete_crosswalk_path <- file.path(fixture_root, "complete_crosswalk.parquet")
arrow::write_parquet(
  tidyr::expand_grid(site_id = c(10L, 20L, 30L, 40L, 50L), year = 2021:2024) |>
    mutate(
      water_company = "Test Water", annual_status = "reported_positive",
      matched_event_count = 1L
    ),
  complete_crosswalk_path
)
complete_config <- fixture_config(Inf)
complete_config$site_group_crosswalk_path <- complete_crosswalk_path
suppressMessages({
  complete_data <- prior_exposure_load_data(complete_config, "sale", "radius")
})
complete_engine <- prior_exposure_process_chunk(
  complete_data$transaction_dt$transaction_id, complete_data
) |>
  prior_exposure_prepare_public("sale", "radius")
complete_engine <- complete_engine[house_id %in% uncapped_chunk$house_id, ..shared_columns]
setorder(complete_engine, house_id, radius)
complete_fixed <- fixed_window_prepare(
  complete_data, as.data.frame(arrow::read_parquet(complete_crosswalk_path)),
  complete_config
)
complete_chunk <- fixed_window_radius_chunk(
  fixed_window_pairs(complete_fixed$transaction_dt$transaction_id, complete_fixed), complete_fixed
)
setorder(complete_chunk, house_id, radius)
assert_true(
  !anyNA(complete_engine$spill_count) && all(complete_engine$spill_count > 0),
  "The complete-record fixture must leave every prior row measured and positive."
)
assert_true(
  isTRUE(all.equal(
    as.data.frame(complete_chunk), as.data.frame(complete_engine),
    tolerance = 1e-12, check.attributes = FALSE
  )),
  "With window_days = Inf and complete records the chunk must reproduce the engine's measured values."
)

# Twelve-month build and publication -------------------------------------------

output_path <- file.path(tempfile("fixed-window-publish-"), "prior_12_months_to_sale")
dir.create(dirname(output_path))
suppressMessages(build_fixed_window_exposure(fixture_config(365L, output_path)))
published <- arrow::open_dataset(output_path) |>
  collect() |>
  as.data.frame() |>
  as.data.table()
assert_identical(
  sort(names(published)), sort(fixed_window_public_schema("sale")$names),
  "The published dataset carries exactly the fixed-window schema."
)
assert_identical(nrow(published), 10L, "One row per transaction and radius.")
assert_true(
  !any(grepl("[.](stage|prev)", list.files(dirname(output_path), all.files = TRUE))),
  "Publication leaves no stage or backup sibling."
)
setorder(published, house_id, radius)
p250 <- published[radius == 250L]
assert_identical(
  p250$n_days_in_window, c(59L, 365L, 365L, 365L, 365L),
  "Transactions from 2022 onward have exactly 365 days."
)
engine_250 <- engine_shared[radius == 250L]
short <- p250$n_days_in_window < 365L
assert_identical(
  p250$spill_count[short], engine_250$spill_count[short],
  "Transactions with fewer than 365 days keep the prior exposure."
)
assert_true(
  is.na(engine_250[house_id == "004"]$spill_count) &&
    !is.na(p250[house_id == "004"]$spill_count),
  "A 2021 absence masks the prior measure but not a mid-2023 twelve-month window."
)
assert_true(
  is.na(p250[house_id == "002"]$spill_count),
  "A 2021 absence still masks a window that opens in 2021."
)
assert_true(
  is.na(p250[house_id == "003"]$spill_count),
  "A Site Group missing from the crosswalk masks every window."
)
assert_true(
  all(!is.na(p250$spill_count[!is.na(engine_250$spill_count)])),
  "Completeness over the window is weakly looser than over the prefix."
)
p500 <- published[radius == 500L]
assert_true(
  is.na(p500[house_id == "005"]$spill_count),
  "A reported_positive year with no matched events inside the window masks it."
)

published_sites <- arrow::open_dataset(paste0(output_path, "_site_group_pairs")) |>
  collect() |>
  as.data.frame() |>
  as.data.table()
assert_identical(
  sort(names(published_sites)), sort(prior_exposure_public_schema("sale", "site")$names),
  "The published site dataset carries exactly the prior site schema."
)
site_totals <- published_sites[, .(
  spill_count = sum(spill_count), spill_hrs = sum(spill_hrs), n_spill_sites = .N
), keyby = .(house_id, radius)]
assert_true(
  isTRUE(all.equal(
    as.data.frame(site_totals),
    as.data.frame(published[, .(house_id, radius, spill_count, spill_hrs, n_spill_sites)]),
    tolerance = 1e-12, check.attributes = FALSE
  )),
  "Site rows sum to the radius dataset, with one masked site masking the total."
)

narrow_data <- uncapped_data
narrow_data$config$radius_thresholds <- c(50, 250)
narrow_chunk <- fixed_window_radius_chunk(
  fixed_window_pairs(narrow_data$transaction_dt$transaction_id, narrow_data), narrow_data
)
assert_identical(
  narrow_chunk$radius, rep(250L, 5),
  "Each radius keeps only transactions with a Site Group within it."
)

cat("Fixed-window exposure contract tests passed.\n")
