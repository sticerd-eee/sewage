############################################################
# Salience Group Utilities
# Project: Sewage
############################################################

# The table export expects utils_table_formatting.R to be sourced.

#' Select the nearest Site Group and attach its published characteristics
#'
#' @param lookup Property-Site Group pairs, a data frame or Arrow dataset, with
#'   `site_id`, `distance_m`, and the property identifier.
#' @param characteristics Published Site Group characteristics (data frame).
#' @param id_col Property identifier: `house_id` or `rental_id`.
#' @return One row per property within 2 km, ordered by property identifier.
#'   Ties use the lowest numeric Site Group ID. The `coverage` attribute audits
#'   every eligible pair, not just the nearest pair. A pair without
#'   characteristics is an error, but a missing coast distance is retained.
nearest_salience_sites <- function(lookup, characteristics, id_col) {
  if (anyNA(characteristics$site_id) || anyDuplicated(characteristics$site_id)) {
    stop("Site Group characteristics must have unique, nonmissing site_id.", call. = FALSE)
  }
  pairs <- lookup |>
    dplyr::select(dplyr::all_of(c(id_col, "site_id", "distance_m"))) |>
    dplyr::filter(!is.na(.data$distance_m), .data$distance_m <= 2000) |>
    dplyr::collect()
  if (anyNA(pairs[[id_col]]) || anyNA(pairs$site_id) || any(pairs$distance_m < 0)) {
    stop("Eligible pairs require property/site IDs and nonnegative distances.", call. = FALSE)
  }
  matched <- pairs$site_id %in% characteristics$site_id
  if (!all(matched)) {
    stop(sum(!matched), " pairs within 2 km lack Site Group characteristics.", call. = FALSE)
  }
  nearest <- pairs |>
    dplyr::arrange(.data[[id_col]], .data$distance_m, .data$site_id) |>
    dplyr::distinct(.data[[id_col]], .keep_all = TRUE) |>
    dplyr::rename(min_distance = "distance_m") |>
    dplyr::left_join(
      dplyr::select(characteristics, "site_id", "distance_to_coast_m",
                    "bath_ever_2124", "bath_unknown_2124"),
      by = "site_id", relationship = "many-to-one"
    )
  attr(nearest, "coverage") <- tibble::tibble(
    n_pairs_within_2km = nrow(pairs),
    n_pairs_with_characteristics = sum(matched),
    pair_characteristic_share = if (nrow(pairs)) mean(matched) else NA_real_,
    n_properties_within_2km = nrow(nearest),
    n_properties_with_characteristics = nrow(nearest),
    property_characteristic_share = if (nrow(nearest)) 1 else NA_real_
  )
  nearest
}

#' Classify transactions into overlapping Salience Groups
#'
#' Membership of each group is decided independently, so a positive bathing
#' association needs no coast distance. Missing evidence never establishes
#' membership.
#'
#' @param data Rows with `region`, `bath_ever_2124`, and `distance_to_coast_m`.
#' @param coast_rule_m Coast-distance threshold in metres.
#' @return `data` with logical `london`, `bathing`, `coastal`, and `inland`.
classify_salience_groups <- function(data, coast_rule_m = 2000) {
  if (length(coast_rule_m) != 1L || !is.finite(coast_rule_m) || coast_rule_m < 0) {
    stop("coast_rule_m must be one nonnegative finite distance.", call. = FALSE)
  }
  data |>
    dplyr::mutate(
      london = .data$region %in% "London",
      bathing = .data$bath_ever_2124 %in% TRUE,
      coastal = is.finite(.data$distance_to_coast_m) &
        .data$distance_to_coast_m <= .env$coast_rule_m,
      inland = is.finite(.data$distance_to_coast_m) &
        .data$distance_to_coast_m > .env$coast_rule_m
    )
}

#' Return one logical row mask per Salience Group, before the London exclusion
salience_group_masks <- function(data) {
  list(bathing = data$bathing %in% TRUE,
       coastal = data$coastal %in% TRUE,
       inland = data$inland %in% TRUE)
}

#' Count each Salience Group's sample before and after the London exclusion
#'
#' Stops when a group is empty or when a near-far comparison has an empty cell.
#'
#' @param data Output of `classify_salience_groups()`, optionally with
#'   `near_bin` and `post`.
#' @param market Market name used in the counts and in error messages.
#' @return One row per group.
audit_salience_groups <- function(data, market) {
  masks <- salience_group_masks(data)
  dplyr::bind_rows(lapply(names(masks), function(group) {
    selected <- masks[[group]]
    retained <- selected & !data$london
    if (!any(retained)) stop("Empty group: ", market, " / ", group, call. = FALSE)
    period_count <- function(near, post) {
      if (!all(c("near_bin", "post") %in% names(data))) return(NA_integer_)
      sum(retained & data$near_bin == near & data$post == post)
    }
    counts <- tibble::tibble(
      market = market, group = group, n_input = nrow(data),
      n_before_london_drop = sum(selected),
      n_after_london_drop = sum(retained), n_estimation = sum(retained),
      n_outside_all_groups = sum(!Reduce(function(x, y) x | y, masks)),
      n_near = if ("near_bin" %in% names(data)) sum(retained & data$near_bin == 1L) else NA_integer_,
      n_far = if ("near_bin" %in% names(data)) sum(retained & data$near_bin == 0L) else NA_integer_,
      n_near_pre = period_count(1L, 0L), n_near_post = period_count(1L, 1L),
      n_far_pre = period_count(0L, 0L), n_far_post = period_count(0L, 1L)
    )
    support <- if ("post" %in% names(data)) {
      unlist(counts[c("n_near_pre", "n_near_post", "n_far_pre", "n_far_post")])
    } else unlist(counts[c("n_near", "n_far")])
    if (any(support == 0L, na.rm = TRUE)) {
      stop("Insufficient near/far support: ", market, " / ", group, call. = FALSE)
    }
    counts
  }))
}

#' Collect a model's coefficients, 95% confidence intervals, and p-values
#'
#' Uses the covariance stored in the fit, so exporting never changes inference.
#'
#' @param model A fitted fixest model.
#' @return One row per coefficient.
salience_group_results <- function(model) {
  table <- model$coeftable
  df <- attr(model$cov.scaled, "df.t")
  if (is.null(df) || length(df) != 1L || !is.finite(df) || df <= 0) {
    stop("Saved inference must include positive t degrees of freedom.", call. = FALSE)
  }
  critical_value <- stats::qt(0.975, df)
  tibble::tibble(
    term = rownames(table), estimate = table[, 1L], std_error = table[, 2L],
    conf_low = table[, 1L] - critical_value * table[, 2L],
    conf_high = table[, 1L] + critical_value * table[, 2L],
    p_value = table[, 4L], nobs = model$nobs
  )
}

#' Paper-style sentences defining the Salience Groups for table notes
#'
#' @param coast_rule_m Coast-distance threshold in metres.
#' @return One character string, written in the same register as the parent
#'   table notes, to be spliced into a script's note text.
salience_group_notes <- function(coast_rule_m = 2000) {
  coast <- paste0(format(coast_rule_m, scientific = FALSE), "m")
  paste0(
    "Salience groups are defined by the property's nearest overflow. ",
    "Coastal overflows lie within ", coast, " of the coastline (tidal Mean High Water line) ",
    "and Inland overflows lie beyond ", coast, "; Bathing water overflows discharge to a ",
    "designated bathing water in at least one year over 2021--2024. ",
    "Bathing water overflows with observed coast distance also enter Coastal or Inland, so the groups overlap ",
    "and observations should not be summed across columns. ",
    "Overflows with missing coast distance enter neither the Coastal nor the Inland group, ",
    "and overflows whose designation evidence is unresolved are not classified as Bathing water. "
  )
}

#' Write the sales and rentals table with one column per Salience Group
#'
#' The footer rows describe the headline column of the Main-Table Columns, so
#' the models must use that specification.
#'
#' @param models Fitted models by market (`sales`, `rentals`), then by group.
#' @param coefficient_map Named vector of displayed coefficients.
#' @param title Table title.
#' @param notes Table note text.
#' @param path Output path, whose file name also gives the table label.
#' @param linear_trend Whether to add the Common Linear Trend row.
#' @return `path`, invisibly.
export_salience_group_table <- function(models, coefficient_map, title, notes, path,
                                        linear_trend = FALSE) {
  labels <- c(inland = "Inland", coastal = "Coastal", bathing = "Bathing water")
  ordered_models <- lapply(models[c("sales", "rentals")], function(market_models) {
    market_models[names(labels)]
  })
  panels <- lapply(ordered_models, function(market_models) {
    fitted <- lapply(market_models, function(model) {
      result <- salience_group_results(model)
      structure(list(
        tidy = data.frame(
          term = result$term, estimate = result$estimate, std.error = result$std_error,
          conf.low = result$conf_low, conf.high = result$conf_high,
          p.value = result$p_value
        ),
        glance = data.frame(nobs = model$nobs,
                            adj.r.squared = fixest::fitstat(model, "ar2")$ar2)
      ), class = "modelsummary_list")
    })
    stats::setNames(fitted, unname(labels[names(market_models)]))
  })
  names(panels) <- c("House Sales", "House Rentals")
  footer <- c(
    "Property controls" = "Yes", "Location FE" = "MSOA",
    if (linear_trend) c("Linear time trend" = "Yes"), "Time FE" = "Year"
  )
  add_rows <- data.frame(
    term = names(footer),
    matrix(footer, nrow = length(footer), ncol = 6L)
  )
  attr(add_rows, "position") <- "coef_end"
  latex <- modelsummary::modelsummary(
    panels, shape = "cbind", output = "latex", escape = FALSE,
    estimate = "{estimate}{stars}", statistic = "({std.error})",
    stars = c("*" = 0.1, "**" = 0.05, "***" = 0.01),
    fmt = fmt_table, coef_map = coefficient_map,
    gof_map = tibble::tribble(
      ~raw, ~clean, ~fmt,
      "nobs", "Observations", 0,
      "adj.r.squared", "Adj. R-squared", 3
    ),
    add_rows = add_rows, notes = " ", title = title
  )
  latex <- fit_tblr_latex(
    latex, label = paste0("tbl:", gsub("_", "-", tools::file_path_sans_ext(basename(path)))),
    colsep = "2pt", cell_font = "\\fontsize{8pt}{9pt}\\selectfont",
    notes = paste0("note{}={\\\\footnotesize{\\\\textbf{Notes:} ", notes, "}},")
  )
  dir.create(dirname(path), recursive = TRUE, showWarnings = FALSE)
  writeLines(latex, path)
  invisible(path)
}

#' Save the models, sample audit, and coefficients of one analysis
#'
#' @param result List with `counts` and `results`, saved whole as an RDS file.
#' @param output_prefix File-name prefix of the three outputs.
#' @return `result`, invisibly.
export_results <- function(result, output_prefix) {
  for (folder in c("regs", "logs")) {
    dir.create(here::here("output", folder), recursive = TRUE, showWarnings = FALSE)
  }
  saveRDS(result, here::here("output", "regs", paste0(output_prefix, ".rds")))
  utils::write.csv(result$counts, here::here(
    "output", "logs", paste0(output_prefix, "_cell_counts.csv")
  ), row.names = FALSE)
  utils::write.csv(result$results, here::here(
    "output", "logs", paste0(output_prefix, "_results.csv")
  ), row.names = FALSE)
  invisible(result)
}
