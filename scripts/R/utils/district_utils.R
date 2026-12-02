############################################################
# District and Calendar Utilities
# Project: Sewage
############################################################

#' Add the local authority district, calendar year, and calendar quarter
#'
#' District is taken from the LSOA name, which ends in a three-digit number and
#' a letter after the district name. Year and quarter come from the transaction
#' month, indexed from January 2021.
#'
#' @param data Data frame with `lsoa` and `month_id` columns.
#' @return Data frame with `lad`, `year`, and `quarter` (1 to 4) added.
add_district_year <- function(data) {
  district_pattern <- " [0-9]{3}[A-Z]$"
  lsoa <- as.character(data$lsoa)
  unmatched <- unique(lsoa[!grepl(district_pattern, lsoa)])
  if (length(unmatched) > 0L) {
    stop("LSOA names without a district: ", paste(unmatched, collapse = ", "),
         call. = FALSE)
  }

  month_index <- as.integer(data$month_id) - 1L
  data |>
    dplyr::mutate(
      lad = sub(district_pattern, "", lsoa),
      year = 2021L + month_index %/% 12L,
      quarter = (month_index %% 12L) %/% 3L + 1L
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
