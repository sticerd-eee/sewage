# ==============================================================================
# Radius Sample Contract Tests
# ==============================================================================
#
# Synthetic transactions and exposure within a single radius, for both markets.
#
# ==============================================================================

source(here::here("scripts", "R", "09_analysis", "utils_exposure_sample.R"), local = TRUE)

write_exposure <- function(rows) {
  path <- tempfile(fileext = ".parquet")
  arrow::write_parquet(rows, path)
  path
}

expect_error <- function(expr, pattern) {
  error <- tryCatch({
    force(expr)
    NULL
  }, error = identity)
  stopifnot(inherits(error, "error"), grepl(pattern, conditionMessage(error)))
}

# Geography, periods, controls, and prices -------------------------------------
sales <- data.frame(
  house_id = sprintf("h%02d", 20:1),
  price = c(300, 100, 200, -1, 0, Inf, rep(400, 14)),
  month_id = c(1L, 13L, 48L, rep(12L, 17)),
  property_type = rep(c("T", "D"), 10),
  duration = rep(c("F", "L"), 10), old_new = rep(c("N", "Y"), 10),
  lsoa = rep(c("West 001A", "East 002B"), 10), msoa = rep(c("Z", "A"), 10),
  latitude = 51, longitude = 1, easting = 100, northing = 200
)
sales$qtr_id <- (sales$month_id - 1L) %/% 3L + 1L
sales$lsoa[7] <- NA
sales$msoa[8] <- NA
sales$latitude[9] <- Inf
sales$longitude[10] <- NaN
sales$easting[11] <- NA
sales$northing[12] <- -Inf
sales$month_id[13:15] <- c(NA, 12.5, 49)
sales$qtr_id[15] <- 17L
sales$qtr_id[16:17] <- c(NA, 2)
sales$duration[18] <- NA

exposure <- data.frame(
  house_id = sales$house_id, radius = 250L, n_spill_sites = 1L,
  count = 2L, hours = 5, price = 999, spatially_eligible = TRUE
)
exposure[19, c("count", "hours")] <- NA
exposure$n_spill_sites[20] <- 0L
file <- write_exposure(exposure)

sales_sample <- function(rows = sales, path = file, window = "prior", ...) {
  build_radius_sample(
    "sales", 250L, window, path, rows,
    exposure_columns = c("price", count = "count", hours = "hours"),
    spatial_policy = if (window == "study_period") "eligible_any_overflow" else "any_overflow",
    calendar = "month", trend = TRUE, ...
  )
}

sample <- sales_sample()
reversed <- sales_sample(
  sales[20:1, ], write_exposure(exposure[20:1, ]), join_left = "transactions"
)
stopifnot(
  identical(sample$house_id, c("h18", "h19", "h20")),
  identical(sample$house_id, reversed$house_id),
  identical(sample$log_price, log(c(200, 100, 300))),
  identical(sample$log_price, reversed$log_price),
  identical(levels(sample$property_type), c("T", "D")),
  identical(levels(sample$duration), c("F", "L")),
  identical(levels(sample$old_new), c("N", "Y")),
  identical(sample$trend, c(3.75, 1, 0)),
  identical(sales_sample(window = "prior_12m")$house_id, c("h18", "h19"))
)
for (col in c("property_type", "duration", "old_new", "lsoa", "msoa", "lad")) {
  stopifnot(is.factor(sample[[col]]), identical(sample[[col]], reversed[[col]]))
}
december <- sales
december$month_id[1] <- 12L
december$qtr_id[1] <- 4L
stopifnot(
  "h20" %in% sales_sample(december)$house_id,
  !"h20" %in% sales_sample(december, window = "prior_12m")$house_id
)
expect_error(sales_sample(transform(sales, property_type = "D")), "Missing reference")
for (market in c("sales", "rentals")) {
  types <- if (market == "sales") c("T", "O", "D", "F", "S") else c("F", "T", "D", "S", "B")
  ordered <- radius_factor(rev(types), EXPOSURE_MARKETS[[market]]$control_levels$property_type)
  stopifnot(identical(levels(ordered), types), identical(as.character(ordered), rev(types)))
}

# The bins use all eligible joined rows before the individual filters.
study <- exposure
study$spatially_eligible[1] <- FALSE
binned <- sales_sample(
  path = write_exposure(study), window = "study_period",
  before_filter = function(rows) dplyr::mutate(rows, bin_population = nrow(rows))
)
stopifnot(identical(binned$house_id, c("h18", "h19")), all(binned$bin_population == 18L))

# Exposure and quarterly joins ------------------------------------------------
quarterly <- data.frame(qtr_id = c(1, 5, 16), own = c(1, Inf, 2), other = c(NA, 1, 3))
single <- sales_sample(quarter_data = quarterly, quarter_required = "own")
joint <- sales_sample(quarter_data = quarterly, quarter_required = c("own", "other"))
stopifnot(identical(single$house_id, c("h18", "h20")), identical(joint$house_id, "h18"))
bad <- exposure
bad$hours[1] <- NA
expect_error(sales_sample(path = write_exposure(bad)), "missing together")
expect_error(sales_sample(rbind(sales, sales[1, ])), "match at most 1 row")
expect_error(sales_sample(path = write_exposure(rbind(exposure, exposure[1, ]))), "match at most 1 row")
expect_error(sales_sample(quarter_data = rbind(quarterly, quarterly[1, ])), "match at most 1 row")

# Rental history ends in December 2023.
rentals <- sales[1:3, ]
rentals$rental_id <- rentals$house_id
rentals$property_type <- c("D", "B", "F")
rentals$listing_price <- rentals$price
rentals$month_id <- c(36L, 37L, 1L)
rentals$qtr_id <- c(12L, 13L, 1L)
rentals$bedrooms <- 2L
rentals$bathrooms <- 1
rental_exposure <- exposure[1:3, ]
rental_exposure$rental_id <- rental_exposure$house_id
rent <- build_radius_sample(
  "rentals", 250L, "prior", write_exposure(rental_exposure), rentals,
  exposure_columns = c(count = "count", hours = "hours"), spatial_policy = "any_overflow"
)
stopifnot(
  identical(rent$rental_id, c("h18", "h20")),
  identical(levels(rent$property_type), c("F", "D")),
  is.numeric(rent$bedrooms), is.numeric(rent$bathrooms)
)
