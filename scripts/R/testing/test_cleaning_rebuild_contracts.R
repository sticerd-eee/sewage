# ==============================================================================
# Cleaning Rebuild Contract Tests
# ==============================================================================

# Runnable standalone via plain Rscript; exits non-zero on the first failure.

assert_true <- function(condition, message) {
  if (!isTRUE(condition)) stop(message, call. = FALSE)
}

assert_identical <- function(actual, expected, message) {
  if (!identical(actual, expected)) {
    stop(
      paste0(
        message,
        "\nExpected: ", paste(capture.output(str(expected)), collapse = " "),
        "\nActual: ", paste(capture.output(str(actual)), collapse = " ")
      ),
      call. = FALSE
    )
  }
}

assert_error_matching <- function(expr, pattern, message) {
  err <- tryCatch({ force(expr); NULL }, error = identity)
  assert_true(
    inherits(err, "error") && grepl(pattern, conditionMessage(err), ignore.case = TRUE),
    paste0(
      message,
      if (inherits(err, "error")) paste0("\nGot error: ", conditionMessage(err)) else "\nNo error was raised."
    )
  )
}

suppressPackageStartupMessages({
  library(arrow)
  library(dplyr)
  library(here)
  library(tibble)
})

cleaner_env <- new.env(parent = globalenv())
sys.source(
  here::here("scripts", "R", "02_data_cleaning", "clean_lr_house_price_data.R"),
  envir = cleaner_env
)

zoopla_env <- new.env(parent = globalenv())
sys.source(
  here::here("scripts", "R", "02_data_cleaning", "clean_zoopla_data.R"),
  envir = zoopla_env
)

test_dir <- tempfile("cleaning-rebuild-contracts-")
dir.create(test_dir, recursive = TRUE)
on.exit(unlink(test_dir, recursive = TRUE), add = TRUE)

years <- 2014:2024
raw_dir <- file.path(test_dir, "raw")
dir.create(raw_dir)

# The year-to-source manifest lists both split parts for 1995-2013 and exactly
# the complete annual file for 2014-2024; a coexisting split file for a
# complete year is never listed, and a year cannot be served by both kinds.
manifest_years <- cleaner_env$LR_EXPECTED_YEARS
assert_identical(manifest_years, c(1995:2013, 2014:2024), "The locked long-run window must be 1995-2024.")
manifest <- cleaner_env$lr_source_manifest(raw_dir, manifest_years)
assert_identical(nrow(manifest), 19L * 2L + 11L, "The manifest must list two parts per split year and one complete file per recent year.")
assert_identical(
  manifest$file[manifest$year == 1995L],
  c("pp-1995-part1.csv", "pp-1995-part2.csv"),
  "Split years must list part1 and part2."
)
assert_identical(manifest$file[manifest$year == 2014L], "pp-2014.csv", "Complete years must list only the complete annual file.")
assert_true(!any(grepl("pp-201[4-7]-part", manifest$file)), "Overlapping 2014-2017 split files must never be in the manifest.")
assert_error_matching(
  cleaner_env$lr_source_manifest(raw_dir, 2014:2024),
  "exact 1995-2024",
  "The LR cleaner must not silently shrink its locked long-run window."
)

# Input discovery must name the missing source before any file is read.
invisible(file.create(manifest$path[-1]))
assert_error_matching(
  cleaner_env$validate_expected_lr_files(raw_dir, manifest_years),
  "pp-1995-part1.csv",
  "A missing split part must be named before loading starts."
)
invisible(file.create(manifest$path[1]))
validated <- cleaner_env$validate_expected_lr_files(raw_dir, manifest_years)
assert_identical(validated$file, manifest$file, "Validated input discovery must return the manifest in configured order.")
unlink(manifest$path[manifest$file == "pp-2020.csv"])
assert_error_matching(
  cleaner_env$validate_expected_lr_files(raw_dir, manifest_years),
  "pp-2020.csv",
  "A missing complete annual file must be named."
)
invisible(file.create(manifest$path[manifest$file == "pp-2020.csv"]))

# Per-source validation: wrong-year dates and duplicated ids name the source.
lr_csv_row <- function(id, date, postcode = "AB1 2CD", price = "100000") {
  paste0(
    sprintf('"%s","%s","%s","%s"', id, price, date, postcode),
    ',"T","N","F","1","","HIGH STREET","","TOWN","DISTRICT","COUNTY","A","A"'
  )
}
source_dir <- file.path(test_dir, "sources")
dir.create(source_dir)
writeLines(c(lr_csv_row("{S1}", "1995-01-05 00:00"), lr_csv_row("{S2}", "1995-06-05 00:00")), file.path(source_dir, "pp-1995-part1.csv"))
writeLines(c(lr_csv_row("{S3}", "1995-12-31 00:00")), file.path(source_dir, "pp-1995-part2.csv"))
source_manifest <- cleaner_env$lr_source_manifest(source_dir, manifest_years)
year_1995 <- cleaner_env$load_manifest_year(source_manifest, 1995L)
assert_identical(nrow(year_1995), 3L, "Both parts of a split year must be stacked once.")
assert_identical(year_1995$transaction_id, c("{S1}", "{S2}", "{S3}"), "Split parts must load in manifest order.")
assert_true(inherits(year_1995$date_of_transfer, "POSIXct"), "Cleaned transfer dates must be POSIXct.")
writeLines(c(lr_csv_row("{S4}", "1996-03-01 00:00"), lr_csv_row("{S5}", "1995-03-01 00:00")), file.path(source_dir, "pp-1996-part1.csv"))
writeLines(c(lr_csv_row("{S6}", "1996-07-01 00:00")), file.path(source_dir, "pp-1996-part2.csv"))
assert_error_matching(
  cleaner_env$load_manifest_year(source_manifest, 1996L),
  "pp-1996-part1.*outside its manifest year 1996",
  "A source with a wrong-year date must fail naming that source."
)
writeLines(c(lr_csv_row("{S7}", "1997-03-01 00:00"), lr_csv_row("{S7}", "1997-04-01 00:00")), file.path(source_dir, "pp-1997-part1.csv"))
writeLines(c(lr_csv_row("{S8}", "1997-07-01 00:00")), file.path(source_dir, "pp-1997-part2.csv"))
assert_error_matching(
  cleaner_env$load_manifest_year(source_manifest, 1997L),
  "pp-1997-part1 contains 1 duplicated",
  "A duplicated id within one source must fail naming that source."
)
writeLines(c(lr_csv_row("{S9}", "1998-03-01 00:00")), file.path(source_dir, "pp-1998-part1.csv"))
writeLines(c(lr_csv_row("{S9}", "1998-07-01 00:00")), file.path(source_dir, "pp-1998-part2.csv"))
assert_error_matching(
  cleaner_env$load_manifest_year(source_manifest, 1998L),
  "1998.*share 1 transaction_id",
  "Split parts sharing an id must fail."
)
writeLines(c(sub(',"A","A"$', ',"A"', lr_csv_row("{S13}", "1999-03-01 00:00"))), file.path(source_dir, "pp-1999-part1.csv"))
writeLines(c(lr_csv_row("{S14}", "1999-07-01 00:00")), file.path(source_dir, "pp-1999-part2.csv"))
assert_error_matching(
  cleaner_env$load_manifest_year(source_manifest, 1999L),
  "1999 has 15 columns; expected 16",
  "A source with a malformed schema must fail naming the year and column count."
)
writeLines(c(lr_csv_row("{S10}", "2014-03-01 00:00")), file.path(source_dir, "pp-2014.csv"))
writeLines(c(lr_csv_row("{S11}", "2014-03-01 00:00")), file.path(source_dir, "pp-2014-part1.csv"))
writeLines(c(lr_csv_row("{S12}", "2014-03-01 00:00")), file.path(source_dir, "pp-2014-part2.csv"))
year_2014 <- cleaner_env$load_manifest_year(source_manifest, 2014L)
assert_identical(year_2014$transaction_id, "{S10}", "A complete year must read only its complete file even when split files coexist.")
scan <- cleaner_env$scan_manifest_postcodes(source_manifest[source_manifest$year %in% c(1995L, 2014L), ])
assert_identical(unname(scan$source_row_counts), c(2, 1, 1), "The postcode scan must count rows per source.")
assert_identical(scan$postcodes, "AB12CD", "The postcode scan must return distinct space-free postcodes.")

raw_fixture <- tibble(
  transaction_id = c("{A}", "{B}", "{C}"),
  price = c(100000, 120000, 130000),
  date_of_transfer = as.POSIXct(
    c("2014-02-01 00:00:00", "2021-07-15 00:00:00", "2024-12-31 00:00:00"),
    tz = "UTC"
  ),
  postcode = c("AB12CD", "AB12CD", "XY98ZT"),
  property_type = c("T", "T", "F"),
  old_new = "N",
  duration = "F",
  paon = c("1", "1", "2"),
  saon = NA_character_,
  street = c("HIGH STREET", "HIGH STREET", "LOW STREET"),
  locality = "",
  town_city = "TOWN",
  district = "DISTRICT",
  county = "COUNTY",
  ppd_category = "A",
  record_status = "A",
  qtr_id = c(-27, 3, 16),
  month_id = c(-83, 7, 48)
)

assert_error_matching(
  cleaner_env$validate_lr_transactions(bind_rows(raw_fixture, raw_fixture[1, ]), years),
  "duplicate",
  "Duplicate transaction_id values must abort before outputs are built."
)
missing_id <- raw_fixture
missing_id$transaction_id[1] <- NA_character_
assert_error_matching(
  cleaner_env$validate_lr_transactions(missing_id, years),
  "missing",
  "Missing transaction_id values must abort."
)
empty_id <- raw_fixture
empty_id$transaction_id[1] <- ""
assert_error_matching(
  cleaner_env$validate_lr_transactions(empty_id, years),
  "empty",
  "Empty transaction_id values must abort."
)
outside_window <- raw_fixture
outside_window$date_of_transfer[1] <- as.POSIXct("2013-12-31", tz = "UTC")
assert_error_matching(
  cleaner_env$validate_lr_transactions(outside_window, years),
  "2014.*2024",
  "Dates outside the configured long-run window must abort."
)

postcode_lookup <- tibble(
  postcode = c("AB12CD", "XY98ZT"),
  longitude = c(-1, -2),
  latitude = c(51, 52)
)
assert_error_matching(
  cleaner_env$enrich_lr_postcodes(raw_fixture, bind_rows(postcode_lookup, postcode_lookup[1, ])),
  "duplicate",
  "Postcode enrichment must reject a non-unique lookup."
)

enriched <- cleaner_env$enrich_lr_postcodes(raw_fixture, postcode_lookup)
assert_identical(nrow(enriched), nrow(raw_fixture), "Postcode enrichment must preserve LR row count.")

pair <- cleaner_env$build_lr_output_pair(
  enriched,
  long_run_years = years,
  study_years = 2021:2024
)
assert_identical(nrow(pair$long_run), 3L, "The long-run output must retain every valid LR row.")
assert_identical(nrow(pair$study), 2L, "The study output must be a 2021-2024 filter of the long-run output.")
assert_true(!("transaction_id" %in% names(pair$long_run)), "transaction_id must be absent from the long-run schema.")
assert_true(!("transaction_id" %in% names(pair$study)), "transaction_id must be absent from the study schema.")
assert_true(all(grepl("^[0-9a-f]{16}$", pair$long_run$house_id)), "house_id must be lowercase xxhash64 hex.")
assert_identical(
  pair$long_run$house_id,
  cleaner_env$hash_transaction_id(raw_fixture$transaction_id),
  "house_id must be the deterministic hash of source transaction_id."
)
assert_identical(
  pair$study$house_id,
  pair$long_run$house_id[pair$long_run$house_id %in% pair$study$house_id],
  "Study rows must carry the house_id assigned in the superset."
)
assert_identical(
  pair$study,
  filter(pair$long_run, lubridate::year(.data$date_of_transfer) %in% 2021:2024),
  "The study output must equal a pure filter of the long-run output."
)

# Candidate publication must refuse canonical-looking paths and stamp both files
# with one shared run identifier.
assert_error_matching(
  cleaner_env$write_cleaning_candidate(pair$study, file.path(test_dir, "sales.parquet"), list()),
  "candidate",
  "The cleaner must refuse writes to canonical output paths."
)

run_stamp <- "2026-08-14T12:34:56Z"

assert_identical(
  select(pair$study, -"house_id"),
  select(enriched[2:3, ], -"transaction_id"),
  "The study output must preserve every non-identity field for the two eligible sales."
)

# A corrected transfer date moves a sale outside the study window without changing its ID.
corrected <- raw_fixture[2, ] |>
  select(-"qtr_id", -"month_id") |>
  mutate(date_of_transfer = as.POSIXct("2020-12-31", tz = "UTC")) |>
  cleaner_env$clean_data(2020L) |>
  cleaner_env$enrich_lr_postcodes(postcode_lookup) |>
  cleaner_env$build_lr_output_pair(years, 2021:2024)
assert_identical(corrected$long_run$house_id, pair$long_run$house_id[2], "A date correction must preserve the sale ID.")
assert_true(corrected$long_run$qtr_id == 0 && corrected$long_run$month_id == 0, "December 2020 must precede the study periods.")
assert_identical(nrow(corrected$study), 0L, "A sale corrected to 2020 must leave the study sample.")

# Streaming candidate writers: yearly tables are cast to the persisted schema,
# appended in order, the study file mirrors the study years, and a row-count
# shortfall against the manifest refuses to publish the candidates.
full_lookup <- tibble(
  postcode = c("AB12CD", "XY98ZT"),
  quality = 1L, easting = c(400000L, 401000L), northing = c(300000L, 301000L),
  longitude = c(-1, -2), latitude = c(51, 52),
  country = "England", nhs_ha = NA_character_, region = "R",
  lsoa = c("E01", "E02"), msoa = c("E02A", "E02B"),
  admin_county = NA_character_, admin_ward = "W"
)
full_enriched <- cleaner_env$enrich_lr_postcodes(raw_fixture, full_lookup)
full_pair <- cleaner_env$build_lr_output_pair(full_enriched, years, 2021:2024)
cast_table <- cleaner_env$cast_lr_output(full_pair$long_run)
assert_identical(names(cast_table$schema), names(cleaner_env$lr_output_schema()), "Cast tables must follow the persisted column order.")
assert_identical(cast_table$schema$price$type$ToString(), "int32", "price must be persisted as int32.")
assert_error_matching(
  cleaner_env$cast_lr_output(pair$long_run),
  "missing: quality",
  "A frame lacking persisted columns must be refused by name."
)
stream_long <- file.path(test_dir, "stream_long_run_candidate.parquet")
stream_study <- file.path(test_dir, "stream_candidate.parquet")
writers <- cleaner_env$open_lr_candidate_writers(stream_long, stream_study, source_row_count = 3, run_stamp = run_stamp)
by_year <- split(full_enriched, lubridate::year(full_enriched$date_of_transfer))
for (year in names(by_year)) {
  writers$write_year(cleaner_env$build_lr_output_pair(by_year[[year]], as.integer(year), 2021:2024), as.integer(year))
}
streamed <- writers$close()
assert_identical(unname(streamed$row_counts), c(3, 2), "Streaming writers must count long-run and study rows.")
stream_long_table <- arrow::read_parquet(stream_long, as_data_frame = FALSE)
stream_study_table <- arrow::read_parquet(stream_study, as_data_frame = FALSE)
assert_identical(stream_long_table$num_rows, 3L, "The streamed long-run candidate must hold every year.")
assert_identical(stream_study_table$num_rows, 2L, "The streamed study candidate must hold the study years only.")
assert_identical(stream_long_table$metadata$cleaning_run_stamp, run_stamp, "Streamed candidates must carry the cleaning metadata.")
assert_identical(stream_long_table$metadata$cleaning_year_min, "1995", "Streamed long-run metadata must declare the 1995 start.")
assert_identical(stream_long_table$metadata$cleaning_source_row_count, "3", "Streamed metadata must carry the manifest source row count.")
assert_identical(stream_study_table$metadata$cleaning_parent_role, "long_run", "The streamed study candidate must declare derivation from the superset.")
assert_identical(
  as.data.frame(stream_study_table)$house_id,
  as.data.frame(stream_long_table)$house_id[lubridate::year(as.data.frame(stream_long_table)$date_of_transfer) %in% 2021:2024],
  "The streamed study candidate must be the study-year filter of the streamed superset."
)
long_table <- stream_long_table
study_table <- stream_study_table
required_metadata <- c(
  "cleaning_manifest_version", "cleaning_run_stamp", "cleaning_market",
  "cleaning_artifact_role", "cleaning_year_min", "cleaning_year_max",
  "cleaning_source_row_count", "cleaning_parent_role"
)
assert_true(all(required_metadata %in% names(long_table$metadata)), "The LR superset must carry the cleaning metadata contract.")
assert_true(all(required_metadata %in% names(study_table$metadata)), "The LR subset must carry the cleaning metadata contract.")
assert_identical(study_table$metadata$cleaning_run_stamp, run_stamp, "Superset and subset must share one run stamp.")
assert_identical(long_table$metadata$cleaning_artifact_role, "long_run", "The superset metadata must declare its role.")
short_writers <- cleaner_env$open_lr_candidate_writers(
  file.path(test_dir, "short_long_run_candidate.parquet"),
  file.path(test_dir, "short_candidate.parquet"),
  source_row_count = 4, run_stamp = run_stamp
)
short_writers$write_year(cleaner_env$build_lr_output_pair(by_year[["2014"]], 2014L, 2021:2024), 2014L)
assert_error_matching(
  short_writers$close(),
  "differ from the manifest source rows",
  "A row-count shortfall against the manifest must refuse to publish the candidates."
)
assert_true(!file.exists(file.path(test_dir, "short_long_run_candidate.parquet")), "A refused candidate must not exist on disk.")

message("Cleaning rebuild contract tests passed (LR/U2 slice).")

# Zoopla/U3: rented_est is the sole window field, exact duplicates disappear
# before identity assignment, and the study candidate is a pure superset filter.
zoopla_raw <- tibble(
  zp.Address1 = c("1 HIGH STREET", "1 HIGH STREET", "2 LOW STREET", "3 OLD ROAD", "4 NEW ROAD"),
  zp.Address2 = c(NA, NA, "FLAT A", NA, NA),
  zp.Address3 = NA_character_,
  zp.Postcode = c("AB1 2CD", "AB1 2CD", "XY9 8ZT", "ZZ1 1ZZ", "XY9 8ZT"),
  zp.PropertyType = c("Terraced", "Terraced", "Flat", "Detached", "Flat"),
  zp.Bedrooms = c(2, 2, 1, 3, 2),
  zp.Bathrooms = 1,
  zp.Receptions = 1,
  zp.Floors = 1,
  zp.ListingCreated = as.Date(c("2020-12-01", "2020-12-01", "2020-11-01", "2014-01-01", "2023-01-01")),
  zp.ListingPageViews = c(10, 10, 20, 30, 40),
  zp.ListingPrice = c(1000, 1000, 1100, 900, 1200),
  zp.LatestToRent = as.Date(c("2020-12-31", "2020-12-31", "2021-01-05", "2014-02-01", NA)),
  zp.Rented = as.Date(c("2021-01-02", "2021-01-02", "2020-12-30", NA, "2023-03-01")),
  epc.EnergyEfficiency = c(70, 70, 65, 60, 75),
  epc.EnergyRating = c("C", "C", "D", "D", "C")
)

zoopla_cleaned <- zoopla_env$clean_zoopla_data(
  zoopla_raw,
  years = 2014:2023,
  track_raw_origin = TRUE
)
assert_identical(
  lubridate::year(zoopla_cleaned$rented_est),
  c(2021, 2021, 2020, 2014, 2023),
  "Zoopla long-run selection must be based exclusively on coalesce(rented, latest_to_rent)."
)
assert_identical(
  zoopla_cleaned$rented_est,
  dplyr::coalesce(zoopla_cleaned$rented, zoopla_cleaned$latest_to_rent),
  "rented_est must retain the existing coalesce(rented, latest_to_rent) rule exactly."
)

deduped <- zoopla_env$deduplicate_zoopla_transactions(zoopla_cleaned, zoopla_raw)
assert_identical(deduped$removed_count, 1L, "Zoopla exact-duplicate removal must report removed rows.")
assert_identical(deduped$duplicate_group_count, 1L, "Zoopla exact-duplicate removal must report duplicate groups.")
assert_identical(nrow(deduped$data), 4L, "Zoopla exact duplicates must be removed before ID assignment.")
assert_true(!(".raw_origin_row" %in% names(deduped$data)), "Raw-origin helper columns must not leak into outputs.")
assert_true(
  nrow(deduped$origin_spot_check) == 2L &&
    identical(deduped$origin_spot_check$.raw_origin_row, c(1L, 2L)),
  "The duplicate report must retain a raw-origin spot check for one duplicate group."
)

zoopla_lookup <- tibble(
  postcode = c("AB12CD", "XY98ZT", "ZZ11ZZ"),
  longitude = c(-1, -2, -3),
  latitude = c(51, 52, 53)
)
assert_error_matching(
  zoopla_env$enrich_zoopla_postcodes(
    deduped$data,
    bind_rows(zoopla_lookup, zoopla_lookup[1, ])
  ),
  "duplicate",
  "Zoopla postcode enrichment must reject a non-unique lookup."
)
zoopla_enriched <- zoopla_env$enrich_zoopla_postcodes(deduped$data, zoopla_lookup)
assert_identical(nrow(zoopla_enriched), nrow(deduped$data), "Zoopla postcode enrichment must preserve row count.")

zoopla_pair <- zoopla_env$build_zoopla_output_pair(
  zoopla_enriched,
  long_run_years = 2014:2023,
  study_years = 2021:2023
)
assert_identical(nrow(zoopla_pair$long_run), 4L, "The Zoopla superset must retain every valid deduplicated row.")
assert_identical(nrow(zoopla_pair$study), 2L, "The Zoopla study output must use rented_est, not the old OR filter.")
assert_true(all(grepl("^[0-9a-f]{16}$", zoopla_pair$long_run$rental_id)), "rental_id must be lowercase xxhash64 hex.")
assert_true(!anyDuplicated(zoopla_pair$long_run$rental_id), "The long-run rental_id must be unique.")
assert_true(all(zoopla_pair$study$qtr_id > 0), "The 2021-2023 study candidate cannot contain negative qtr_id values.")
assert_identical(
  zoopla_pair$study,
  filter(zoopla_pair$long_run, lubridate::year(.data$rented_est) %in% 2021:2023),
  "The Zoopla study output must equal a pure filter of the long-run output."
)
assert_identical(
  zoopla_pair$long_run$rental_id,
  zoopla_env$hash_rental_identity(zoopla_pair$long_run),
  "rental_id must hash the locked seven-field post-cleaning composite."
)
assert_true(
  any(is.na(zoopla_pair$long_run$rented)) && any(is.na(zoopla_pair$long_run$latest_to_rent)),
  "The rental identity fixture must exercise both missing date fields."
)
second_pair <- zoopla_env$build_zoopla_output_pair(zoopla_enriched, 2014:2023, 2021:2023)
assert_identical(
  second_pair$long_run$rental_id,
  zoopla_pair$long_run$rental_id,
  "Two Zoopla builds must produce byte-identical rental_id vectors."
)

composite_collision <- bind_rows(
  zoopla_enriched,
  zoopla_enriched[1, ] |> mutate(property_type = "F")
)
assert_error_matching(
  zoopla_env$build_zoopla_output_pair(composite_collision, 2014:2023, 2021:2023),
  "composite",
  "A non-unique seven-field rental identity composite must abort."
)

original_hash_function <- zoopla_env$hash_rental_identity
zoopla_env$hash_rental_identity <- function(data) rep("0000000000000000", nrow(data))
assert_error_matching(
  zoopla_env$build_zoopla_output_pair(zoopla_enriched, 2014:2023, 2021:2023),
  "hash",
  "A rental_id hash collision must abort independently of composite uniqueness."
)
zoopla_env$hash_rental_identity <- original_hash_function

zoopla_long_path <- file.path(test_dir, "rentals_long_run_candidate.parquet")
zoopla_study_path <- file.path(test_dir, "rentals_candidate.parquet")
zoopla_run_stamp <- "2026-08-14T12:35:57Z"
zoopla_env$write_zoopla_candidates(
  zoopla_pair,
  zoopla_long_path,
  zoopla_study_path,
  run_stamp = zoopla_run_stamp,
  source_row_count = nrow(zoopla_raw),
  removed_duplicate_count = deduped$removed_count
)
zoopla_long_table <- arrow::read_parquet(zoopla_long_path, as_data_frame = FALSE)
zoopla_study_table <- arrow::read_parquet(zoopla_study_path, as_data_frame = FALSE)
assert_identical(zoopla_long_table$metadata$cleaning_run_stamp, zoopla_run_stamp, "The Zoopla superset run stamp must round-trip.")
assert_identical(zoopla_study_table$metadata$cleaning_run_stamp, zoopla_run_stamp, "Zoopla outputs must share one run stamp.")
assert_identical(zoopla_long_table$metadata$cleaning_market, "rentals", "Zoopla metadata must declare the rentals market.")
assert_identical(zoopla_study_table$metadata$cleaning_parent_role, "long_run", "The Zoopla study candidate must declare derivation from the superset.")
assert_identical(zoopla_long_table$metadata$cleaning_removed_duplicate_rows, "1", "Zoopla metadata must record the dedupe count.")

# Row 2 duplicates row 1. Row 3 has latest_to_rent in 2021 but rented in 2020.
expected_study <- zoopla_cleaned[c(1, 5), ] |>
  select(-".raw_origin_row") |>
  left_join(zoopla_lookup, by = "postcode")
assert_identical(
  select(zoopla_pair$study, -"rental_id"),
  expected_study,
  "The study output must preserve every cleaned field for the two eligible rentals."
)

message("Cleaning rebuild contract tests passed (Zoopla/U3 slice).")
