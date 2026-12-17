# Hedonic regressions of log price on to-date weekly spill exposure
# across location FE x time controls x property characteristics, with four SE types
# and the distribution of identifying variation in spill exposure.

suppressPackageStartupMessages({
  library(arrow); library(rio); library(dplyr); library(fixest); library(here)
})
source(here("scripts", "R", "09_analysis", "utils_table_formatting.R"))

args <- commandArgs(trailingOnly = TRUE)
RAD <- as.integer(match.arg(c(args, "250")[1], c("250", "500", "1000")))
# "12m" measures exposure over the 365 days before transactions from 2022 onward.
WINDOW <- match.arg(c(args[-1], "prior")[1], c("prior", "12m"))
REPORT <- here("docs", "reports", "2026-11-16-001-hedonic-fe-specifications")
# Other diagnostics read the original 250 m grid by name.
filename <- if (WINDOW == "12m") paste0("fe_grid_12m_", RAD, "m.json") else
  if (RAD == 250L) "fe_grid.json" else paste0("fe_grid_", RAD, "m.json")
OUT <- file.path(REPORT, "results", filename)

sales <- import(here("data", "processed", "house_price.parquet"), trust = TRUE) |>
  select(house_id, price, qtr_id, month_id, lsoa, msoa, property_type, old_new, duration, latitude, longitude) |>
  mutate(across(c(property_type, old_new, duration), forcats::as_factor))
rentals <- import(here("data", "processed", "zoopla", "zoopla_rentals.parquet"), trust = TRUE) |>
  select(rental_id, listing_price, qtr_id, month_id, lsoa, msoa, property_type, bedrooms, bathrooms, latitude, longitude) |>
  mutate(property_type = forcats::as_factor(property_type))

prior <- function(path, id) {
  open_dataset(path) |>
    filter(radius == RAD, n_spill_sites > 0) |>
    select(all_of(c(id, "spill_count_weekly_avg", "spill_hrs_weekly_avg"))) |>
    collect() |>
    as.data.frame()
}
if (WINDOW == "12m") {
  # Built by prior_12m_exposure.R.
  ps <- prior(file.path(REPORT, "cache", "prior_12m_to_sale.parquet"), "house_id")
  pr <- prior(file.path(REPORT, "cache", "prior_12m_to_rental.parquet"), "rental_id")
} else {
  ps <- prior(here("data", "processed", "cross_section", "sales", "prior_to_sale"), "house_id")
  pr <- prior(here("data", "processed", "cross_section", "rentals", "prior_to_rental"), "rental_id")
}

# District is the local authority district, taken from the LSOA name.
prep <- function(d) {
  mutate(d,
    lad = sub(" [0-9]{3}[A-Z]$", "", lsoa),
    year = 2021L + (qtr_id - 1L) %/% 4L,
    trend = (qtr_id - 1L) / 4,
    yq = qtr_id, ym = month_id,
    cq = (qtr_id - 1L) %% 4L + 1L, cm = (month_id - 1L) %% 12L + 1L
  )
}
ds <- ps |>
  inner_join(sales, by = "house_id") |>
  filter(!is.na(spill_count_weekly_avg), !is.na(spill_hrs_weekly_avg), !is.na(lsoa),
         !is.na(property_type), !is.na(old_new), !is.na(duration), !is.na(qtr_id)) |>
  mutate(log_price = log(price)) |>
  prep()
dr <- pr |>
  inner_join(rentals, by = "rental_id") |>
  filter(!is.na(spill_count_weekly_avg), !is.na(spill_hrs_weekly_avg), !is.na(lsoa),
         !is.na(property_type), !is.na(bedrooms), !is.na(bathrooms), !is.na(qtr_id)) |>
  mutate(log_price = log(listing_price)) |>
  prep()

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
  mapping <- open_dataset(here("data", "processed", "repeated_transactions",
                               paste0("repeated_", market, ".parquet"))) |>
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

run_panel <- function(d, ctrl, label) {
  out <- list()
  for (ctl in c(TRUE, FALSE)) for (ln in names(loc_fe)) for (tn in names(time_fe)) {
    if (skip(ln, tn)) next
    if (tn == "None") message(RAD, "m ", label, ", controls=", ctl, ", location=", ln)
    fs <- fe_str(loc_for(ln, tn), time_fe[[tn]])
    # Use the same non-FE controls for estimation and residualisation.
    terms <- c(if (ctl) ctrl, if (startsWith(tn, "Linear trend")) "trend")
    rhs <- paste(c(v, terms), collapse = " + ")
    controls <- if (length(terms)) paste(terms, collapse = " + ") else "1"
    m <- feols(as.formula(paste("log_price ~", rhs, fs)), d, vcov = spatial_vcov())
    fits <- list(conley = m, robust = summary(m, vcov = "hetero"),
                 msoa = summary(m, cluster = ~msoa), lsoa = summary(m, cluster = ~lsoa))
    out[[length(out) + 1]] <- data.frame(
      panel = label, controls = ctl, location = ln, time = tn, n = nobs(m), coef = unname(coef(m)[v]),
      se_conley = unname(se(fits$conley)[v]), p_conley = unname(pvalue(fits$conley)[v]),
      se_robust = unname(se(fits$robust)[v]), p_robust = unname(pvalue(fits$robust)[v]),
      se_msoa = unname(se(fits$msoa)[v]), p_msoa = unname(pvalue(fits$msoa)[v]),
      se_lsoa = unname(se(fits$lsoa)[v]), p_lsoa = unname(pvalue(fits$lsoa)[v]),
      variation_stats(m, d, controls, fs)
    )
  }
  do.call(rbind, out)
}

ds$property <- property_ids(ds, "house_id", "sales")
dr$property <- property_ids(dr, "rental_id", "rentals")
res <- rbind(
  run_panel(ds, "property_type + old_new + duration", "Sales"),
  run_panel(dr, "property_type + bedrooms + bathrooms", "Rentals")
)
rownames(res) <- NULL
jsonlite::write_json(res, OUT, digits = NA)
message("Wrote ", nrow(res), " specifications to ", OUT)
