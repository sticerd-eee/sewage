############################################################
# District and Calendar Utilities
# Project: Sewage
############################################################

#' Extract the local authority district from an LSOA name
#'
#' District is taken from the LSOA name, which ends in a three-digit number and
#' a letter after the district name.
#'
#' @param lsoa Character (or factor) vector of 2011 LSOA names.
#' @return Character vector of district names.
extract_district <- function(lsoa) {
  district_pattern <- " [0-9]{3}[A-Z]$"
  lsoa <- as.character(lsoa)
  unmatched <- unique(lsoa[!grepl(district_pattern, lsoa)])
  if (length(unmatched) > 0L) {
    stop("LSOA names without a district: ", paste(unmatched, collapse = ", "),
         call. = FALSE)
  }
  sub(district_pattern, "", lsoa)
}

#' Add the local authority district, calendar year, and calendar quarter
#'
#' District is taken from the LSOA name, which ends in a three-digit number and
#' a letter after the district name. Year and quarter come from the transaction
#' month, indexed from January 2021.
#'
#' @param data Data frame with `lsoa` and `month_id` columns.
#' @return Data frame with `lad`, `year`, and `quarter` (1 to 4) added.
add_district_year <- function(data) {
  district <- extract_district(data$lsoa)
  month_index <- as.integer(data$month_id) - 1L
  data |>
    dplyr::mutate(
      lad = .env$district,
      year = 2021L + .env$month_index %/% 12L,
      quarter = (.env$month_index %% 12L) %/% 3L + 1L
    )
}

#' Add the calendar year and calendar quarter
#'
#' Year and quarter come from the transaction quarter, indexed from the first
#' quarter of `base_year`.
#'
#' @param data Data frame with a `qtr_id` column.
#' @param base_year Calendar year of the first transaction quarter.
#' @return Data frame with `year` and `quarter` (1 to 4) added.
add_calendar_quarter <- function(data, base_year = 2021L) {
  data |>
    dplyr::mutate(
      year = base_year + (.data$qtr_id - 1L) %/% 4L,
      quarter = (.data$qtr_id - 1L) %% 4L + 1L
    )
}
