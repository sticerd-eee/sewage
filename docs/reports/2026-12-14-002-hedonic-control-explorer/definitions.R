# Fixed-effect layout and direct diagnostic checks from the November report.
time_fe <- c(
  "None" = "", "Linear trend" = "", "Linear trend + calendar quarter" = "cq",
  "Year" = "year", "Year-quarter" = "yq", "Year-month" = "ym",
  "Year + calendar quarter" = "year + cq", "Year + calendar month" = "year + cm",
  "LAD x year" = "lad^year", "LAD x year-quarter" = "lad^yq", "LAD x year-month" = "lad^ym",
  "LAD x year + calendar quarter" = "lad^year + cq",
  "LAD x year + LAD x calendar quarter" = "lad^year + lad^cq",
  "LAD x year + LAD x calendar month" = "lad^year + lad^cm",
  "MSOA x year-quarter" = "msoa^yq"
)
loc_fe <- c("None" = "", "LAD" = "lad", "MSOA" = "msoa", "LSOA" = "lsoa")

# Place an area-by-time specification in the first column it absorbs,
# omitting the redundant location effect from the model.
skip <- function(ln, tn) {
  grepl(" x ", tn) && match(ln, names(loc_fe)) < match(sub(" x .*", "", tn), names(loc_fe))
}
loc_for <- function(ln, tn) if (startsWith(tn, paste0(ln, " x "))) "" else loc_fe[[ln]]
fe_str <- function(l, t) {
  x <- c(l, t)
  x <- x[x != ""]
  if (length(x)) paste("|", paste(x, collapse = " + ")) else ""
}
v <- "spill_count_weekly_avg"

# Repeat transactions share a property ID. Keep each unmapped transaction
# as a separate property, with IDs in a different namespace.
property_ids <- function(d, id, market) {
  ids <- d[[id]]
  mapping <- open_dataset(here("data", "processed", "analysis_datasets", "repeat_transactions",
                               paste0(market, "_repeat_mapping.parquet"))) |>
    select(all_of(c(id, "repeat_id"))) |>
    filter(.data[[id]] %in% ids) |>
    collect()
  stopifnot(!anyNA(ids), !anyDuplicated(ids), !anyDuplicated(mapping[[id]]), !anyNA(mapping$repeat_id))
  rid <- mapping$repeat_id[match(ids, mapping[[id]])]
  key <- ifelse(is.na(rid), paste0("t", ids), paste0("r", rid))
  match(key, unique(key))
}

top_count <- function(weights, fraction) {
  cumulative <- cumsum(sort(weights, decreasing = TRUE))
  which(cumulative >= fraction * tail(cumulative, 1))[1]
}

variation_stats <- function(m, d, controls, fs) {
  dd <- d[obs(m), ]
  fml <- as.formula(paste("c(spill_count_weekly_avg, log_price) ~", controls, fs))
  e <- resid(feols(fml, dd, fixef.rm = "none", vcov = "iid"))
  r <- e[, 1]
  w <- r^2
  ss <- sum(w)
  # Frisch-Waugh-Lovell check on the exact sample of the price regression.
  stopifnot(nrow(e) == nobs(m), ss > 0,
            abs(sum(r * e[, 2]) / ss - coef(m)[v]) < 1e-4 * se(m)[v])
  by_property <- rowsum(w, dd$property, reorder = FALSE)[, 1]
  by_msoa <- rowsum(w, dd$msoa, reorder = FALSE)[, 1]
  spatial <- m$fixef_id[grepl("lad|msoa|lsoa", names(m$fixef_id))]
  mixed <- rep(TRUE, nrow(dd))
  positive <- dd[[v]] > 0
  for (group in spatial) {
    totals <- tabulate(group)
    exposed <- tabulate(group[positive], nbins = length(totals))
    mixed <- mixed & (exposed > 0 & exposed < totals)[group]
  }
  total <- sum((dd[[v]] - mean(dd[[v]]))^2)
  data.frame(
    ss_resid = ss, ss_total = total, share_var_left = ss / total,
    n_eff = ss^2 / sum(w^2), n_80 = top_count(w, .8), n_90 = top_count(w, .9),
    properties = length(by_property), properties_eff = ss^2 / sum(by_property^2),
    properties_80 = top_count(by_property, .8), properties_90 = top_count(by_property, .9),
    msoas = length(by_msoa), msoa_eff = ss^2 / sum(by_msoa^2),
    share_mixed = sum(w[mixed]) / ss
  )
}
