# ==============================================================================
# Repeat Transaction Pipeline Contract Tests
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
    inherits(err, "error") && grepl(pattern, conditionMessage(err)),
    paste0(
      message,
      if (inherits(err, "error")) {
        paste0("\nGot error: ", conditionMessage(err))
      } else {
        "\nNo error was raised."
      }
    )
  )
}

suppressPackageStartupMessages({
  library(arrow)
  library(data.table)
  library(here)
})

source(here::here("scripts", "R", "utils", "hash_utils.R"))
source(here::here("scripts", "R", "utils", "repeat_transactions_utils.R"))

test_dir <- tempfile("repeat-contracts-")
dir.create(test_dir, recursive = TRUE)
on.exit(unlink(test_dir, recursive = TRUE), add = TRUE)

fixture <- data.table(
  house_id = c("01abc", "02def", "03ghi"),
  postcode = c("SW1A 1AA", "SW1A 1AA", "E1 6AN"),
  paon = c("10", "10", "7"),
  saon = c(NA_character_, NA_character_, "FLAT 2"),
  street = c("ST. JOHN'S ROAD", "ST JOHNS ROAD", "BRICK LANE"),
  date_of_transfer = as.Date(c("2018-01-01", "2022-01-01", "2023-03-15")),
  price = c(100000, 120000, 450000),
  property_type = c("T", "T", "F")
)

make_config <- function(name = "base", coverage_floor = 0) {
  list(
    id_col = "house_id",
    date_col = "date_of_transfer",
    price_col = "price",
    postcode_col = "postcode",
    address_cols = c("postcode", "paon", "saon", "street"),
    primary_address_col = "paon",
    property_type_col = "property_type",
    input_path = file.path(test_dir, paste0(name, "-input.parquet")),
    output_path = file.path(test_dir, paste0(name, "-mapping.parquet")),
    large_group_review_path = file.path(test_dir, paste0(name, "-large.parquet")),
    price_ratio_review_path = file.path(test_dir, paste0(name, "-ratios.parquet")),
    same_day_review_path = file.path(test_dir, paste0(name, "-same-day.parquet")),
    market = "sales",
    log_file = file.path(test_dir, paste0(name, ".log")),
    year_min = 2014L,
    year_max = 2024L,
    key_coverage_floor = coverage_floor,
    repeat_share_floor = 0,
    large_group_size = 12L,
    extreme_annualized_price_ratio = 4
  )
}

# Shared hash serialization is deterministic and type-stable.
hash_input <- data.table(
  postcode = c("AB12CD", "AB12CD"),
  address_line_01 = c("1 HIGH STREET", "1 HIGH STREET"),
  address_line_02 = c(NA_character_, NA_character_),
  address_line_03 = c("", ""),
  listing_price = c(1200, 1200),
  latest_to_rent = as.Date(c("2022-01-03", "2022-01-03")),
  rented = as.Date(c(NA, NA))
)
hashes <- hash_rental_identity(hash_input)
assert_identical(hashes[[1]], hashes[[2]], "Equal rental composites must hash equally.")
assert_true(all(grepl("^[0-9a-f]{16}$", hashes)), "Hashes must be lowercase 16-character hex.")
expected_rental_serialization <- paste(
  "AB12CD", "1 HIGH STREET", HASH_NA_TOKEN, "", "1200", "2022-01-03",
  HASH_NA_TOKEN,
  sep = HASH_FIELD_SEPARATOR
)
assert_identical(
  serialize_hash_fields(hash_input[1], names(hash_input)),
  expected_rental_serialization,
  "Rental identity serialization is a locked public-ID preimage contract."
)
assert_identical(
  hashes[[1]],
  "61ec4f1ca85dfdb2",
  "The locked rental identity fixture must retain its xxhash64 value."
)
assert_identical(
  hash_transaction_id("{ABC}"),
  "094a16add8cb5eb0",
  "The locked Land Registry transaction fixture must retain its xxhash64 value."
)
assert_identical(
  hash_transaction_id(c("{ABC}", "{ABC}")),
  rep(hash_transaction_id("{ABC}"), 2L),
  "Transaction-id hashing must be deterministic and vectorised."
)
reserved_input <- data.table(value = paste0("unsafe", HASH_FIELD_SEPARATOR))
assert_error_matching(
  serialize_hash_fields(reserved_input, "value"),
  "reserved",
  "Hash serialization must reject reserved tokens in source fields."
)

# Numeric serialization must depend on the row alone, never on its batch.
mixed_batch <- serialize_hash_fields(data.frame(p = c(1200, 1300.5)), "p")
assert_identical(
  mixed_batch[[1]],
  serialize_hash_fields(data.frame(p = 1200), "p"),
  "A whole-valued numeric must serialize identically beside a fractional value."
)
assert_identical(
  mixed_batch[[2]],
  serialize_hash_fields(data.frame(p = 1300.5), "p"),
  "A fractional numeric must serialize identically beside a whole value."
)
fractional_hash_input <- copy(hash_input)
fractional_hash_input[2, listing_price := 1300.5]
assert_identical(
  hash_rental_identity(fractional_hash_input)[[1]],
  hash_rental_identity(fractional_hash_input[1]),
  "A rental identity hash must be recomputable from its own row alone."
)

# Happy path, punctuation normalization, missing-component handling, and singles.
base_result <- build_repeat_mapping(fixture, make_config())
assert_identical(nrow(base_result$mapping), 3L, "All keyable transactions, including singles, must be mapped.")
assert_identical(sort(unique(base_result$mapping$repeat_count)), c(1L, 2L), "Repeat counts must include groups of one and two.")
assert_identical(uniqueN(base_result$mapping$repeat_id), 2L, "Equivalent punctuated addresses must share a repeat id.")
assert_true(!grepl("NA", base_result$keyed_data$address_key[[1]], fixed = TRUE), "A missing address component must not inject literal NA into the key.")
assert_identical(
  base_result$keyed_data$repeat_id,
  hash_serialized_values(base_result$keyed_data$address_key),
  "Each repeat id must equal the hash of its normalized address key."
)
assert_identical(
  base_result$keyed_data$address_key[[1]],
  "SW1A 1AA|10||ST JOHNS ROAD",
  "The normalized repeat-address preimage is a locked contract."
)
assert_identical(
  base_result$keyed_data$repeat_id[[1]],
  "89f5f526a23b82ad",
  "The locked repeat-address fixture must retain its xxhash64 value."
)

sorted_mapping <- function(x) setorder(copy(x), house_id)[]
shuffled_result <- build_repeat_mapping(fixture[c(3, 1, 2)], make_config("shuffled"))
second_result <- build_repeat_mapping(copy(fixture), make_config("second"))
assert_identical(sorted_mapping(base_result$mapping), sorted_mapping(shuffled_result$mapping), "Row order must not affect mappings.")
assert_identical(sorted_mapping(base_result$mapping), sorted_mapping(second_result$mapping), "Repeated runs must yield value-identical mappings.")

missing_fixture <- rbind(
  fixture,
  data.table(
    house_id = "04jkl", postcode = "N1 1AA", paon = NA_character_,
    saon = NA_character_, street = "UPPER STREET",
    date_of_transfer = as.Date("2023-06-01"), price = 500000,
    property_type = "F"
  )
)
missing_result <- build_repeat_mapping(missing_fixture, make_config("missing"))
assert_identical(missing_result$metrics$excluded_count, 1L, "Exactly one missing-primary row must be excluded.")
assert_true(!("04jkl" %in% missing_result$mapping$house_id), "Rows without a primary address must not enter the mapping.")

singles <- copy(fixture)
singles[, `:=`(postcode = c("A1", "B1", "C1"), paon = c("1", "2", "3"))]
singles_result <- build_repeat_mapping(singles, make_config("singles"))
assert_true(all(singles_result$mapping$repeat_count == 1L), "Zero-repeat input must retain every single with repeat_count one.")
assert_true(all(grepl("^[0-9a-f]{16}$", singles_result$mapping$repeat_id)), "Singles must have hashed repeat ids without sentinels.")

duplicate_ids <- rbind(fixture, fixture[1])
assert_error_matching(
  build_repeat_mapping(duplicate_ids, make_config("duplicate-ids")),
  "unique",
  "Duplicate input ids must abort."
)
duplicate_rows <- rbind(fixture, fixture[1])
duplicate_rows[.N, house_id := "04jkl"]
duplicate_config <- make_config("duplicate-rows")
duplicate_config$duplicate_check_cols <- setdiff(names(fixture), "house_id")
assert_error_matching(
  build_repeat_mapping(duplicate_rows, duplicate_config),
  "exact duplicates",
  "Full-field duplicate checks must abort even when transaction ids differ."
)
assert_error_matching(
  build_repeat_mapping(missing_fixture, make_config("coverage", coverage_floor = 0.9)),
  "coverage",
  "Coverage below the configured floor must abort."
)

original_hash_serialized_values <- hash_serialized_values
assign(
  "hash_serialized_values",
  function(x) rep("0000000000000000", length(x)),
  envir = .GlobalEnv
)
assert_error_matching(
  build_repeat_mapping(fixture, make_config("collision")),
  "one-to-one",
  "Distinct address keys that collide must abort."
)
assign(
  "hash_serialized_values",
  original_hash_serialized_values,
  envir = .GlobalEnv
)

large_fixture <- fixture[rep(1, 15)]
large_fixture[, `:=`(
  house_id = sprintf("large-%02d", seq_len(.N)),
  date_of_transfer = as.Date("2010-01-01") + seq_len(.N) * 365,
  price = 100000 + seq_len(.N) * 1000
)]
large_config <- make_config("large")
large_config$year_min <- 2010L
large_config$year_max <- 2030L
large_result <- build_repeat_mapping(large_fixture, large_config)
assert_identical(nrow(large_result$large_groups), 1L, "A 15-transaction group must be routed to review without failing.")

mixed_fixture <- copy(fixture)
mixed_fixture[2, property_type := "F"]
warnings <- character()
mixed_result <- withCallingHandlers(
  build_repeat_mapping(mixed_fixture, make_config("mixed-types")),
  warning = function(w) {
    warnings <<- c(warnings, conditionMessage(w))
    invokeRestart("muffleWarning")
  }
)
assert_true(any(grepl("property type", warnings, ignore.case = TRUE)), "Mixed property types must warn rather than fail.")
assert_identical(nrow(mixed_result$mapping), 3L, "Warn-only diagnostics must not remove mapped rows.")

# Holding periods are measured in days for every supported date type. A same-day
# pair drives difftime's auto-selected unit to seconds for the whole vector, which
# silently collapsed every annualized ratio toward one on the POSIXct sales input.
posix_keyed <- data.table(
  address_key = c("K1", "K1", "K2", "K2"),
  house_id = c("posix-01", "posix-02", "posix-03", "posix-04"),
  date_of_transfer = as.POSIXct(
    c("2022-01-01", "2022-06-01", "2023-01-01", "2023-01-01"),
    tz = "UTC"
  ),
  price = c(100000, 200000, 300000, 300000)
)
posix_ratios <- build_price_ratio_review(posix_keyed, make_config("posix"))
assert_identical(
  nrow(posix_ratios), 1L,
  "A doubling over 151 days must be flagged even when a same-day pair is present."
)
assert_identical(
  posix_ratios$holding_days, 151,
  "holding_days must be measured in days, never in difftime's auto-selected unit."
)
assert_true(
  inherits(posix_ratios$date_of_transfer, "Date"),
  "Review dates must normalize to Date so both markets share one review schema."
)

# Two transactions at one address on one date are data errors. Every conflicting
# row leaves the mapping, and repeat_count is counted only over the survivors.
same_day_fixture <- rbind(
  fixture,
  data.table(
    house_id = "05mno", postcode = "SW1A 1AA", paon = "10",
    saon = NA_character_, street = "ST JOHNS ROAD",
    date_of_transfer = as.Date("2022-01-01"), price = 130000,
    property_type = "T"
  )
)
same_day_result <- build_repeat_mapping(same_day_fixture, make_config("same-day"))
assert_identical(
  nrow(same_day_result$mapping), 2L,
  "Both rows of a same-day conflict must leave the mapping."
)
assert_true(
  !any(c("02def", "05mno") %in% same_day_result$mapping$house_id),
  "Neither side of a same-day conflict may survive; these are not deduplications."
)
assert_identical(
  same_day_result$metrics$same_day_excluded_count, 2L,
  "Same-day exclusions must be counted."
)
assert_identical(
  same_day_result$metrics$mapped_count, 2L,
  "mapped_count must report the rows that actually reach the mapping."
)
assert_identical(
  same_day_result$metrics$keyed_count, 4L,
  "keyed_count must keep meaning address-key completeness, before same-day exclusion."
)
assert_identical(
  same_day_result$metrics$key_coverage, 1,
  "Same-day exclusion must not be folded into address-key coverage."
)
assert_true(
  all(same_day_result$mapping$repeat_count == 1L),
  "repeat_count must be computed after exclusion, leaving the 2018 sale a single."
)

# The excluded rows are retained for audit rather than silently dropped.
assert_identical(
  nrow(same_day_result$same_day_conflicts), 2L,
  "Every excluded row must be routed to the same-day review table."
)
assert_identical(
  sort(same_day_result$same_day_conflicts$house_id), c("02def", "05mno"),
  "The same-day review must name both conflicting transactions."
)
assert_identical(
  names(same_day_result$same_day_conflicts),
  c("house_id", "address_key", "date_of_transfer", "price", "same_day_group_size"),
  "The same-day review must carry enough context to adjudicate the conflict."
)
assert_true(
  all(same_day_result$same_day_conflicts$same_day_group_size == 2L),
  "The same-day review must record how many transactions shared the date."
)
same_day_warnings <- character()
invisible(withCallingHandlers(
  build_repeat_mapping(same_day_fixture, make_config("same-day-warn")),
  warning = function(w) {
    same_day_warnings <<- c(same_day_warnings, conditionMessage(w))
    invokeRestart("muffleWarning")
  }
))
assert_true(
  any(grepl("same-day", same_day_warnings, ignore.case = TRUE)),
  "Same-day exclusions must warn so the run log records them."
)

# Arrow integration: literal schema, review files, manifest round-trip, and first-generation log.
logs <- character()
integration_config <- make_config("integration")
arrow::write_parquet(fixture, integration_config$input_path)
run_result <- run_repeat_transactions(
  integration_config,
  log_fn = function(level, message) logs <<- c(logs, paste(level, message))
)
assert_true(any(grepl("first generation", logs, ignore.case = TRUE)), "The first run must log that manifest diffing was skipped.")
assert_true(file.exists(integration_config$output_path), "The mapping parquet must be written.")
assert_true(file.exists(integration_config$large_group_review_path), "The large-group review parquet must be written even when empty.")
assert_true(file.exists(integration_config$price_ratio_review_path), "The price-ratio review parquet must be written even when empty.")
assert_true(file.exists(integration_config$same_day_review_path), "The same-day review parquet must be written even when empty.")

written <- arrow::read_parquet(integration_config$output_path, as_data_frame = FALSE)
assert_identical(names(written), c("house_id", "repeat_id", "repeat_count"), "The mapping must have exactly the declared three columns.")
assert_identical(written$schema$field(0)$type$ToString(), "string", "The transaction id Arrow type must be utf8/string.")
assert_identical(written$schema$field(1)$type$ToString(), "string", "repeat_id Arrow type must be utf8/string.")
assert_identical(written$schema$field(2)$type$ToString(), "int32", "repeat_count Arrow type must be int32.")

manifest <- written$metadata
expected_manifest_keys <- c(
  "repeat_manifest_version", "input_path", "input_row_count", "input_mtime",
  "run_timestamp", "keyed_count", "excluded_count", "key_coverage",
  "repeat_share", "largest_group_size", "market", "repeat_count_semantics",
  "mapped_count", "same_day_excluded_count"
)
assert_true(all(expected_manifest_keys %in% names(manifest)), "Every required manifest key must round-trip through Arrow metadata.")
assert_identical(manifest$input_path, normalizePath(integration_config$input_path), "Manifest input_path must identify the production-read source.")
assert_identical(manifest$input_row_count, "3", "Manifest input row count must round-trip as text.")
assert_identical(manifest$keyed_count, "3", "Manifest keyed count must round-trip as text.")
assert_identical(manifest$excluded_count, "0", "Manifest excluded count must round-trip as text.")
assert_identical(manifest$mapped_count, "3", "Manifest mapped count must round-trip as text.")
assert_identical(manifest$same_day_excluded_count, "0", "Manifest same-day exclusion count must round-trip as text.")

rerun_logs <- character()
run_repeat_transactions(
  integration_config,
  log_fn = function(level, message) rerun_logs <<- c(rerun_logs, paste(level, message))
)
assert_true(any(grepl("manifest delta", rerun_logs, ignore.case = TRUE)), "A compatible prior manifest must produce a logged delta.")

# A manifest written before a metric existed must still diff, without shifting
# the remaining field pairs out of alignment.
legacy_fields <- list(
  market = "sales", input_row_count = "10", keyed_count = "9",
  excluded_count = "1", key_coverage = "0.90000000",
  repeat_share = "0.50000000", largest_group_size = "3"
)
legacy_delta_logs <- character()
log_manifest_delta(
  previous = legacy_fields,
  current = c(legacy_fields, list(mapped_count = "8", same_day_excluded_count = "1")),
  log_fn = function(level, message) legacy_delta_logs <<- c(legacy_delta_logs, message)
)
assert_true(
  any(grepl("largest_group_size=3->3", legacy_delta_logs, fixed = TRUE)),
  "Fields absent from an older manifest must not shift the remaining delta pairs."
)
assert_true(
  any(grepl("same_day_excluded_count=", legacy_delta_logs, fixed = TRUE)),
  "New metrics must appear in the delta even when the previous manifest lacks them."
)

# Publication: a successful run promotes its staged candidates onto the canonical
# paths, so the live datasets never depend on a manual move.
publish_config <- make_config("publish")
publish_config$output_path <- file.path(test_dir, "publish_mapping_candidate.parquet")
publish_config$large_group_review_path <- file.path(test_dir, "publish_large_candidate.parquet")
publish_config$price_ratio_review_path <- file.path(test_dir, "publish_ratios_candidate.parquet")
publish_config$same_day_review_path <- file.path(test_dir, "publish_same_day_candidate.parquet")
publish_config$previous_manifest_path <- file.path(test_dir, "publish_mapping.parquet")
publish_config$publish <- TRUE
staged_paths <- c(
  publish_config$output_path, publish_config$large_group_review_path,
  publish_config$price_ratio_review_path, publish_config$same_day_review_path
)
canonical_paths <- sub("_candidate\\.parquet$", ".parquet", staged_paths)
publish_logs <- character()
run_repeat_transactions(
  publish_config,
  data = fixture,
  log_fn = function(level, message) publish_logs <<- c(publish_logs, paste(level, message))
)
assert_true(
  all(file.exists(canonical_paths)),
  "A published run must leave every canonical output in place."
)
assert_true(
  !any(file.exists(staged_paths)),
  "A published run must consume its staged candidates rather than leaving them behind."
)
assert_true(
  any(grepl("promot", publish_logs, ignore.case = TRUE)),
  "Publication must be logged so a run records that it replaced the canonical outputs."
)
published <- arrow::read_parquet(canonical_paths[[1]], as_data_frame = FALSE)
assert_identical(
  names(published), c("house_id", "repeat_id", "repeat_count"),
  "The promoted mapping must carry the declared public schema."
)
assert_identical(
  published$metadata$mapped_count, "3",
  "The promoted mapping must carry its run's manifest."
)

# Republishing over an existing canonical generation is the normal case.
run_repeat_transactions(publish_config, data = fixture)
assert_true(
  all(file.exists(canonical_paths)) && !any(file.exists(staged_paths)),
  "A second published run must replace the previous canonical generation."
)

# Publication is opt-in: without it, the canonical paths are untouched.
unpublished_config <- make_config("unpublished")
unpublished_config$output_path <- file.path(test_dir, "unpublished_mapping_candidate.parquet")
unpublished_canonical <- file.path(test_dir, "unpublished_mapping.parquet")
run_repeat_transactions(unpublished_config, data = fixture)
assert_true(
  file.exists(unpublished_config$output_path),
  "Without publication the staged candidate must remain for inspection."
)
assert_true(
  !file.exists(unpublished_canonical),
  "Without publication no canonical output may be written."
)

# A publishing config must name candidate paths, so a mistyped path cannot
# designate an arbitrary file as a promotion target.
non_candidate_config <- make_config("non-candidate")
non_candidate_config$publish <- TRUE
assert_error_matching(
  run_repeat_transactions(non_candidate_config, data = fixture),
  "candidate",
  "Publishing a non-candidate output path must abort."
)
assert_true(
  !file.exists(non_candidate_config$output_path),
  "A rejected publication target must abort before writing any output."
)

# A run that fails its own checks must not touch the canonical datasets.
failing_config <- publish_config
failing_config$key_coverage_floor <- 0.9
assert_error_matching(
  run_repeat_transactions(failing_config, data = missing_fixture),
  "coverage",
  "A failed check battery must abort before publication."
)
assert_identical(
  arrow::read_parquet(canonical_paths[[1]], as_data_frame = FALSE)$metadata$input_row_count,
  "3",
  "A failed run must leave the previous canonical generation intact."
)

# Promotion re-reads what it wrote: a mapping that contradicts its manifest fails.
corrupt_promotion_dir <- file.path(test_dir, "corrupt-promotion")
dir.create(corrupt_promotion_dir, recursive = TRUE)
corrupt_staged <- file.path(corrupt_promotion_dir, "corrupt_mapping_candidate.parquet")
arrow::write_parquet(
  data.frame(
    house_id = "01abc", repeat_id = strrep("a", 16L), repeat_count = 1L
  ),
  corrupt_staged
)
assert_error_matching(
  promote_repeat_outputs(
    list(output_path = corrupt_staged),
    manifest = list(mapped_count = "99")
  ),
  "row count|manifest",
  "A promoted mapping whose row count contradicts its manifest must abort."
)

corrupt_manifest_path <- file.path(test_dir, "corrupt-previous.parquet")
writeBin(charToRaw("not parquet"), corrupt_manifest_path)
assert_error_matching(
  read_repeat_manifest(corrupt_manifest_path),
  "unreadable",
  "An existing unreadable repeat mapping must fail closed."
)

# Both thin entry scripts must accept an in-memory fixture and isolated outputs.
sales_env <- new.env(parent = globalenv())
sys.source(
  here::here("scripts", "R", "06_analysis_datasets", "repeat_sales.R"),
  envir = sales_env
)
sales_entry_config <- sales_env$repeat_sales_config(test_dir)
sales_entry_config$input_path <- file.path(test_dir, "sales-entry-input.parquet")
sales_entry_config$log_file <- file.path(test_dir, "sales-entry.log")
assert_identical(
  c(sales_entry_config$key_coverage_floor, sales_entry_config$repeat_share_floor),
  c(0.99, 0.35),
  "Sales production floors must remain locked below the accepted baseline."
)
assert_true(
  isTRUE(sales_entry_config$publish),
  "The repeat-sales entry must publish its outputs rather than stage them for a manual move."
)
sales_env$main(sales_entry_config, data = fixture)
assert_true(
  file.exists(repeat_canonical_path(sales_entry_config$output_path)),
  "The repeat-sales entry script must run a fixture end-to-end onto its canonical output."
)
assert_true(
  !file.exists(sales_entry_config$output_path),
  "The repeat-sales entry script must leave no staged candidate behind."
)

rentals_fixture <- data.table(
  rental_id = c("rental-01", "rental-02", "rental-03"),
  postcode = c("SW1A 1AA", "SW1A 1AA", "E1 6AN"),
  address_line_01 = c("10 High Street", "10 HIGH STREET", "7 Brick Lane"),
  address_line_02 = c(NA_character_, NA_character_, "Flat 2"),
  address_line_03 = NA_character_,
  listing_price = c(1200, 1300, 1800),
  latest_to_rent = as.Date(c("2019-01-01", "2022-01-01", "2023-01-01")),
  rented = as.Date(c("2019-01-15", "2022-01-15", "2023-01-15")),
  rented_est = as.Date(c("2019-01-15", "2022-01-15", "2023-01-15")),
  property_type = c("T", "T", "F")
)
rentals_env <- new.env(parent = globalenv())
sys.source(
  here::here("scripts", "R", "06_analysis_datasets", "repeat_rentals.R"),
  envir = rentals_env
)
rentals_entry_config <- rentals_env$repeat_rentals_config(test_dir)
rentals_entry_config$input_path <- file.path(test_dir, "rentals-entry-input.parquet")
rentals_entry_config$log_file <- file.path(test_dir, "rentals-entry.log")
assert_identical(
  c(rentals_entry_config$key_coverage_floor, rentals_entry_config$repeat_share_floor),
  c(0.99, 0.70),
  "Rental production floors must remain locked below the accepted baseline."
)
assert_true(
  isTRUE(rentals_entry_config$publish),
  "The repeat-rentals entry must publish its outputs rather than stage them for a manual move."
)
rentals_env$main(rentals_entry_config, data = rentals_fixture)
assert_true(
  file.exists(repeat_canonical_path(rentals_entry_config$output_path)),
  "The repeat-rentals entry script must run a fixture end-to-end onto its canonical output."
)
assert_true(
  !file.exists(rentals_entry_config$output_path),
  "The repeat-rentals entry script must leave no staged candidate behind."
)

# The sales mapping script must accept 1995-2024 input, stage a candidate from a
# candidate history without publishing, and default to the canonical input.
sales_env <- new.env(parent = globalenv())
sys.source(
  here::here("scripts", "R", "06_analysis_datasets", "repeat_sales.R"),
  envir = sales_env
)
default_config <- sales_env$repeat_sales_config()
assert_identical(default_config$year_min, 1995L, "The sales mapping must accept the 1995 start of the extended history.")
assert_identical(default_config$year_max, 2024L, "The sales mapping must keep its 2024 end.")
assert_true(isTRUE(default_config$publish), "The default sales configuration must publish.")
assert_identical(
  default_config$input_path,
  here::here("data", "processed", "transactions", "sales_long_run.parquet"),
  "The default sales input must remain the canonical long-run history."
)
candidate_config <- sales_env$repeat_sales_config(
  output_dir = file.path(test_dir, "sales_candidate"),
  input_path = file.path(test_dir, "sales_long_run_candidate.parquet"),
  publish = FALSE
)
assert_identical(candidate_config$publish, FALSE, "A candidate run must not publish.")
assert_true(grepl("_candidate\\.parquet$", candidate_config$output_path), "Candidate runs must still stage candidate paths.")
assert_identical(
  candidate_config$previous_manifest_path,
  file.path(test_dir, "sales_candidate", "sales_repeat_mapping.parquet"),
  "The manifest delta must still be logged against the canonical mapping."
)
early_history <- data.table(
  house_id = c("11aaa", "22bbb", "33ccc", "44ddd", "55eee"),
  postcode = c("SW1A 1AA", "SW1A 1AA", "E1 6AN", "E1 6AN", "E1 6AN"),
  paon = c("10", "10", "7", "9", "9"),
  saon = NA_character_,
  street = c("ST JOHNS ROAD", "ST JOHNS ROAD", "BRICK LANE", "BRICK LANE", "BRICK LANE"),
  date_of_transfer = as.Date(c("1995-01-01", "2022-01-01", "2013-03-15", "1996-05-05", "1996-05-05")),
  price = c(50000, 120000, 450000, 40000, 41000),
  property_type = c("T", "T", "F", "T", "T")
)
early_result <- suppressWarnings(run_repeat_transactions(candidate_config, data = early_history))
assert_identical(nrow(early_result$mapping), 3L, "A 1995 transaction must be mapped under the extended window.")
assert_identical(
  sort(early_result$same_day_conflicts$house_id),
  c("44ddd", "55eee"),
  "A same-day conflict dated before 2014 must be excluded and routed to review like a recent one."
)
assert_identical(
  sort(unique(early_result$mapping$repeat_count)),
  c(1L, 2L),
  "Full-history repeat counts must span the 1995-2024 history."
)
assert_true(
  file.exists(candidate_config$output_path) &&
    !file.exists(sub("_candidate\\.parquet$", ".parquet", candidate_config$output_path)),
  "A candidate run must stage its mapping without promoting it."
)

# The streamed builder (parquet row groups keyed in R, grouped in DuckDB) must
# reproduce the in-memory builder value for value: mapping, reviews and metrics.
set.seed(20260920)
n_stream <- 5000L
stream_history <- data.table(
  house_id = sprintf("%016x", seq_len(n_stream)),
  postcode = sprintf("SW%d %dAA", sample.int(40, n_stream, replace = TRUE), sample.int(9, n_stream, replace = TRUE)),
  paon = as.character(sample.int(30, n_stream, replace = TRUE)),
  saon = ifelse(runif(n_stream) < 0.2, "FLAT 1", NA_character_),
  street = sample(c("HIGH ST.", "high st", "Mill Lane", "", NA), n_stream, replace = TRUE),
  date_of_transfer = as.POSIXct("2014-01-01", tz = "UTC") + sample.int(365 * 11, n_stream, replace = TRUE) * 86400,
  price = as.integer(sample(c(50000L, 100000L, 250000L, 900000L), n_stream, replace = TRUE)),
  property_type = sample(c("T", "F", "D", NA), n_stream, replace = TRUE)
)
stream_history[sample.int(n_stream, 60L), postcode := ""] # unkeyed rows
stream_history[1:40, date_of_transfer := stream_history$date_of_transfer[41:80]] # some same-day pairs
stream_history[1:40, `:=`(postcode = stream_history$postcode[41:80], paon = stream_history$paon[41:80], saon = stream_history$saon[41:80], street = stream_history$street[41:80])]
stream_path <- file.path(test_dir, "stream_history.parquet")
stream_sink <- arrow::FileOutputStream$create(stream_path)
stream_table <- arrow::Table$create(as.data.frame(stream_history))
stream_writer <- arrow::ParquetFileWriter$create(stream_table$schema, stream_sink, properties = arrow::ParquetWriterProperties$create(names(stream_table)))
stream_writer$WriteTable(stream_table, chunk_size = 1200L) # several row groups
stream_writer$Close()
stream_sink$close()
assert_true(arrow::ParquetFileReader$create(stream_path)$num_row_groups > 1L, "The streamed fixture must span several row groups.")
stream_config <- make_config("stream")
stream_config$input_path <- stream_path
stream_config$year_min <- 2014L
stream_config$year_max <- 2024L
stream_config$large_group_size <- 3L
stream_config$extreme_annualized_price_ratio <- 2
stream_config$publish <- FALSE
in_memory <- suppressWarnings(build_repeat_mapping(stream_history, stream_config))
streamed <- suppressWarnings(build_repeat_mapping_streamed(stream_config))
assert_identical(
  as.data.frame(streamed$mapping),
  as.data.frame(in_memory$mapping),
  "The streamed mapping must equal the in-memory mapping row for row."
)
assert_identical(streamed$metrics, in_memory$metrics, "Streamed metrics must equal in-memory metrics.")
assert_true(in_memory$metrics$same_day_excluded_count > 0L && in_memory$metrics$excluded_count > 0L, "The fixture must exercise same-day and unkeyed exclusions.")
compare_review <- function(a, b, key_cols, label) {
  a <- as.data.frame(a); b <- as.data.frame(b)
  assert_identical(names(a), names(b), paste(label, "columns"))
  assert_identical(nrow(a), nrow(b), paste(label, "rows"))
  if (nrow(a) == 0L) return(invisible(TRUE))
  a <- a[do.call(order, a[key_cols]), , drop = FALSE]
  b <- b[do.call(order, b[key_cols]), , drop = FALSE]
  for (col in names(a)) {
    same <- if (is.numeric(a[[col]])) isTRUE(all.equal(as.numeric(a[[col]]), as.numeric(b[[col]]), tolerance = 1e-12)) else identical(as.character(a[[col]]), as.character(b[[col]]))
    assert_true(same, paste(label, "column", col, "differs between builders"))
  }
}
compare_review(streamed$same_day_conflicts, in_memory$same_day_conflicts, "house_id", "same-day review")
compare_review(streamed$price_ratio_issues, in_memory$price_ratio_issues, c("address_key", "date_of_transfer", "house_id"), "price-ratio review")
compare_review(streamed$large_groups, in_memory$large_groups, "repeat_id", "large-group review")
compare_review(streamed$property_type_issues, in_memory$property_type_issues, "repeat_id", "property-type review")
assert_true(nrow(in_memory$price_ratio_issues) > 0L && nrow(in_memory$large_groups) > 0L && nrow(in_memory$property_type_issues) > 0L, "The fixture must populate every review table.")
# A configuration with an exact-duplicate check (the rentals contract) must
# still run from a parquet input through the in-memory builder.
duplicate_config <- stream_config
duplicate_config$duplicate_check_cols <- c("postcode", "paon", "saon", "street", "date_of_transfer", "price")
duplicate_config$output_path <- file.path(test_dir, "dupcheck-mapping_candidate.parquet")
duplicate_config$large_group_review_path <- file.path(test_dir, "dupcheck-large_candidate.parquet")
duplicate_config$price_ratio_review_path <- file.path(test_dir, "dupcheck-ratios_candidate.parquet")
duplicate_config$same_day_review_path <- file.path(test_dir, "dupcheck-same-day_candidate.parquet")
assert_error_matching(
  build_repeat_mapping_streamed(duplicate_config),
  "Exact-duplicate checks are not supported",
  "The streamed builder must refuse a configuration it cannot honour."
)
dedup_history <- unique(stream_history, by = duplicate_config$duplicate_check_cols)
dedup_path <- file.path(test_dir, "dedup_history.parquet")
arrow::write_parquet(as.data.frame(dedup_history), dedup_path)
duplicate_config$input_path <- dedup_path
duplicate_run <- suppressWarnings(run_repeat_transactions(duplicate_config))
assert_identical(
  as.data.frame(duplicate_run$mapping),
  as.data.frame(suppressWarnings(build_repeat_mapping(dedup_history, duplicate_config))$mapping),
  "A parquet input with duplicate_check_cols must route to the in-memory builder and map identically."
)
streamed_run <- suppressWarnings(run_repeat_transactions(stream_config))
assert_identical(as.data.frame(streamed_run$mapping), as.data.frame(in_memory$mapping), "run_repeat_transactions() must use the streamed builder for a parquet input.")
assert_identical(streamed_run$manifest$mapped_count, as.character(in_memory$metrics$mapped_count), "The streamed manifest must carry the same mapped count.")

cat("Repeat transaction contract tests passed.\n")
