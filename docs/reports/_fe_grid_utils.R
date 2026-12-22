# ==============================================================================
# Shared FE-Grid Report Utilities
# ==============================================================================
#
# Purpose: Shared FE specification grids, property-ID mapping, algebraic FWL
#          variation diagnostics, and four-method SE/p-value extraction for
#          the interactive empirical HTML reports under docs/reports/.
#
# ==============================================================================

FE_GRID_LOC_TERMS <- c(
  "None" = "",
  "District" = "lad",
  "MSOA" = "msoa",
  "LSOA" = "lsoa"
)

FE_GRID_LOC_TERMS_LAD <- c(
  "None" = "",
  "LAD" = "lad",
  "MSOA" = "msoa",
  "LSOA" = "lsoa"
)

FE_GRID_TIME_TERMS_HEDONIC <- c(
  "None" = "",
  "Linear trend" = "",
  "Linear trend + calendar quarter" = "cq",
  "Year" = "year",
  "Year-quarter" = "yq",
  "Year-month" = "ym",
  "Year + calendar quarter" = "year + cq",
  "Year + calendar month" = "year + cm",
  "LAD x year" = "lad^year",
  "LAD x year-quarter" = "lad^yq",
  "LAD x year-month" = "lad^ym",
  "LAD x year + calendar quarter" = "lad^year + cq",
  "LAD x year + LAD x calendar quarter" = "lad^year + lad^cq",
  "LAD x year + LAD x calendar month" = "lad^year + lad^cm",
  "MSOA x year-quarter" = "msoa^yq"
)

FE_GRID_TIME_TERMS_ATTENTION <- c(
  "None" = "",
  "Linear trend" = "",
  "Linear trend + calendar quarter" = "cq",
  "Year" = "year",
  "Year-quarter" = "yq",
  "Year-month" = "ym",
  "Year + calendar quarter" = "year + cq",
  "Year + calendar month" = "year + cm",
  "District x year" = "lad^year",
  "District x year-quarter" = "lad^yq",
  "District x year-month" = "lad^ym",
  "District x year + calendar quarter" = "lad^year + cq",
  "District x year + District x calendar quarter" = "lad^year + lad^cq",
  "District x year + District x calendar month" = "lad^year + lad^cm",
  "District x year + year-quarter" = "lad^year + yq",
  "MSOA x year-quarter" = "msoa^yq",
  "MSOA x year + calendar quarter" = "msoa^year + cq",
  "MSOA x year + year-quarter" = "msoa^year + yq",
  "LSOA x year + calendar quarter" = "lsoa^year + cq",
  "LSOA x year + year-quarter" = "lsoa^year + yq"
)

#' Extract local authority district name from an LSOA name with format check
extract_district <- function(lsoa) {
  pattern <- " [0-9]{3}[A-Z]$"
  x <- as.character(lsoa)
  unmatched <- unique(x[!grepl(pattern, x)])
  if (length(unmatched) > 0L) {
    stop("LSOA names without a district: ", paste(unmatched, collapse = ", "),
         call. = FALSE)
  }
  sub(pattern, "", x)
}

#' Build the FE specification grid, dropping redundant area-by-time columns
#' and (by default) unrendered uncontrolled specifications with time controls.
fe_grid_specs <- function(loc_terms, time_terms, controls = c(TRUE, FALSE),
                          trend = NULL, keep_uncontrolled_time = FALSE,
                          filter_area_cols = TRUE) {
  grid_args <- list(
    controls = controls,
    time = names(time_terms),
    location = names(loc_terms),
    sorted = FALSE
  )
  if (!is.null(trend)) {
    grid_args <- c(list(trend = trend), grid_args)
  }
  specs <- do.call(data.table::CJ, grid_args)
  if (filter_area_cols) {
    area <- sub(" x .*", "", specs$time)
    keep <- !grepl(" x ", specs$time) |
      match(specs$location, names(loc_terms)) >= match(area, names(loc_terms))
    specs <- specs[keep]
  }
  if (!keep_uncontrolled_time && any(controls)) {
    specs <- specs[controls | time == "None"]
  }
  specs
}

#' Build the fixest FE string, omitting a location FE absorbed by area x time.
fe_grid_fe_str <- function(location, time, loc_terms, time_terms,
                           strip_redundant_loc = TRUE) {
  loc <- loc_terms[[location]]
  if (strip_redundant_loc && startsWith(time, paste0(location, " x "))) {
    loc <- ""
  }
  parts <- c(loc, time_terms[[time]])
  paste(parts[nzchar(parts)], collapse = " + ")
}

#' Map transaction IDs to integer property IDs using Arrow pushdown on the
#' repeat-transaction mapping; unmapped transactions get unique IDs.
fe_grid_property_ids <- function(ids, id_col, market) {
  path <- here::here(
    "data", "processed", "repeated_transactions",
    paste0("repeated_", market, ".parquet")
  )
  mapping <- arrow::open_dataset(path) |>
    dplyr::select(dplyr::all_of(c(id_col, "repeat_id"))) |>
    dplyr::filter(.data[[id_col]] %in% ids) |>
    dplyr::collect()
  stopifnot(
    !anyNA(ids), !anyDuplicated(ids),
    !anyDuplicated(mapping[[id_col]]), !anyNA(mapping$repeat_id)
  )
  idx <- if (is.character(ids) && is.character(mapping[[id_col]])) {
    data.table::chmatch(ids, mapping[[id_col]])
  } else {
    match(ids, mapping[[id_col]])
  }
  rid <- mapping$repeat_id[idx]
  key <- ifelse(is.na(rid), paste0("t", ids), paste0("r", rid))
  match(key, unique(key))
}

#' Check that fixest FE demeaning converged.
fe_grid_check_converged <- function(m) {
  stopifnot(is.null(m$iterations) || all(m$iterations < m$fixef.iter))
  invisible(TRUE)
}

#' Algebraic FWL variation diagnostics for a single coefficient of interest.
fe_grid_variation <- function(m, d, term, positive, fwl_tol = 1e-4) {
  X <- as.matrix(m$X_demeaned)[, names(stats::coef(m)), drop = FALSE]
  b <- solve(crossprod(X))[, term, drop = FALSE]
  r <- drop(X %*% (b / b[term, 1L]))
  ss <- sum(r^2)
  fwl <- drop(crossprod(r, m$y_demeaned)) / ss
  stopifnot(ss > 0, abs(fwl - stats::coef(m)[term]) < fwl_tol * fixest::se(m)[term])

  ids <- fixest::obs(m)
  pos <- positive[ids]
  mixed <- rep(TRUE, length(ids))
  for (group in m$fixef_id[grepl("lad|msoa|lsoa", names(m$fixef_id))]) {
    n <- max(group)
    both <- tabulate(group[pos], n) > 0L & tabulate(group[!pos], n) > 0L
    mixed <- mixed & both[group]
  }
  w <- rowsum(r^2, d$property[ids], reorder = FALSE)[, 1]
  data.frame(
    ss_resid = ss,
    properties = length(w),
    properties_eff = ss^2 / sum(w^2),
    properties_80 = sum(cumsum(sort(w, decreasing = TRUE)) < 0.8 * ss) + 1L,
    share_mixed = sum(r[mixed]^2) / ss
  )
}

#' Extract Conley (1 km), HC1, MSOA-clustered, and LSOA-clustered SEs and
#' two-sided t-based p-values for a single term.
fe_grid_ses <- function(m, term, coef_val = unname(stats::coef(m)[term])) {
  covs <- list(
    conley = stats::vcov(m),
    robust = stats::vcov(m, "hetero"),
    msoa = stats::vcov(m, ~msoa),
    lsoa = stats::vcov(m, ~lsoa)
  )
  out <- list()
  for (method in names(covs)) {
    V <- covs[[method]]
    se_val <- sqrt(V[term, term])
    out[[paste0("se_", method)]] <- se_val
    out[[paste0("p_", method)]] <- 2 * stats::pt(-abs(coef_val / se_val), df = attr(V, "df.t"))
  }
  as.data.frame(out)
}
