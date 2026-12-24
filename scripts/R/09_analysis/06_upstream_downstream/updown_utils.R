# ==============================================================================
# Shared Upstream/Downstream Utilities
# ==============================================================================
#
# Purpose: Provide shared settings and helpers for the upstream/downstream
#          analyses of sewage spills and property values: exposure windows,
#          table layouts, data loading, and table footer rows.
#
# Calling scripts also source utils_table_formatting.R.
#
# Author: Alina Zeltikova
# Date: 2026-10-06
#
# ==============================================================================

# Maximum lateral distance (m) of properties and overflows from the river
LATERAL_DIST <- 250L

# Layouts of the spill-count tables, with the file-name and title suffix of each
COUNT_TABLES <- tibble::tribble(
  ~layout        , ~file_suffix    , ~title_suffix                      ,
  "main"         , ""              , ""                                 ,
  "lsoa"         , "_lsoa"         , ": LSOA Fixed Effects"             ,
  "district_year", "_district_year", ": District-by-Year Fixed Effects"
)

# Exposure windows, each with its pair datasets, first transaction year,
# spill-count layouts, file-name and title suffix, and table-note wording. Spill
# records start in January 2021, so the twelve-month sample starts in 2022.
WINDOWS <- list(
  full = list(
    sales_dataset = "prior_to_sale_house_site",
    rentals_dataset = "prior_to_rental_rental_site",
    first_year = 2021L,
    layouts = c("main", "lsoa", "district_year"),
    suffix = "",
    title = "",
    sample = "2021--2024 for sales and 2021--2023 for rentals (no 2024 rental data are available)",
    exposure = "from January 2021 to the transaction date"
  ),
  prior_12m = list(
    sales_dataset = "prior_12m_to_sale_house_site",
    rentals_dataset = "prior_12m_to_rental_rental_site",
    first_year = 2022L,
    layouts = "main",
    suffix = "_12m",
    title = ": Twelve-Month Exposure Window",
    sample = "2022--2024 for sales and 2022--2023 for rentals (no 2024 rental data are available), so that every transaction has a full twelve-month window",
    exposure = "over the twelve months before the transaction date"
  )
)

# Goodness of fit map for t-test tables
gof_map_ttest <- tibble::tribble(
  ~raw   , ~clean         , ~fmt ,
  "nobs" , "Observations" ,    0
)

# Sale prices, dates, property characteristics, and locations
load_sales <- function() {
  rio::import(
    here::here("data", "processed", "house_price.parquet"),
    trust = TRUE
  ) |>
    dplyr::select(
      -date_of_transfer,
      -quality,
      -paon,
      -saon,
      -street,
      -locality,
      -town_city,
      -district,
      -county,
      -ppd_category,
      -record_status
    ) |>
    dplyr::mutate(
      property_type = forcats::as_factor(property_type),
      old_new = forcats::as_factor(old_new),
      duration = forcats::as_factor(duration)
    )
}

# Asking rents, dates, property characteristics, and locations
load_rentals <- function() {
  rio::import(
    here::here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
    trust = TRUE
  ) |>
    dplyr::select(
      -postcode,
      -listing_created,
      -latest_to_rent,
      -rented,
      -rented_est,
      -address_line_01,
      -address_line_02,
      -address_line_03
    ) |>
    dplyr::mutate(
      property_type = forcats::as_factor(property_type)
    )
}

# Property-overflow pairs, with direction 1 for an upstream overflow, 0 for a
# downstream one, and missing at 0m or where there is no river distance
load_river_pairs <- function(file_name) {
  rio::import(
    here::here("data", "processed", "upstream_downstream", file_name)
  ) |>
    dplyr::mutate(
      direction = ifelse(direction == 1, 1, 0),
      dist_river_m = abs(signed_dist_m)
    )
}

# Rows added to a table: those in `rows`, each with one value per column or a
# single repeated value, then the rows naming each column's specification
footer_rows <- function(rows, layout = "main") {
  spec_rows <- spec_add_rows(layout)
  cells <- do.call(rbind, lapply(rows, rep_len, length.out = ncol(spec_rows) - 1L))
  colnames(cells) <- names(spec_rows)[-1]
  tibble::as_tibble(cells) |>
    tibble::add_column(term = names(rows), .before = 1L) |>
    dplyr::bind_rows(spec_rows)
}
