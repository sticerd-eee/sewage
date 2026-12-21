# Public attention and spill intensity. One job per design, market, radius and trend.
suppressPackageStartupMessages({
  library(data.table); library(fixest); library(here)
})
source(here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
setDTthreads(1)

args <- commandArgs(trailingOnly = TRUE)
design <- match.arg(args[1], c("cross", "repeat"))
market <- match.arg(args[2], c("sales", "rentals"))
radius <- as.integer(match.arg(args[3], c("250", "500", "1000")))
NEWS <- here("scripts", "R", "09_analysis", "05_news")
with_trend <- match.arg(args[4], c("trend", "plain")) == "trend"
REPORT <- here("docs", "reports", "2026-12-19-001-public-attention-intensive-fe-specifications")
OUT <- file.path(REPORT, "results", sprintf("%s_%s_%dm_%s.json", design, market, radius, args[4]))
source(here("scripts", "R", "utils", "district_utils.R"))
source(file.path(NEWS, "attention_repeat_sample_utils.R"))
panel <- attention_repeat_panel_env
spec <- panel$MARKETS[[market]]
sales <- market == "sales"
controls <- if (sales) c("property_type", "old_new", "duration") else
  c("property_type", "bedrooms", "bathrooms")

# Use did_articles_prior.R's complete-case sample even in the uncontrolled fits.
load_sample <- function(rad) {
  path <- here("data", "processed", "cross_section", market,
               if (sales) "prior_to_sale" else "prior_to_rental")
  exposure <- arrow::open_dataset(path) |>
    dplyr::filter(radius == rad, n_spill_sites > 0L, !is.na(spill_count_weekly_avg)) |>
    dplyr::select(dplyr::all_of(spec$id), spill_count_weekly_avg,
                  has_missing_site, annual_returns_na_then_absent) |>
    dplyr::collect() |> as.data.frame()
  stopifnot(!anyDuplicated(exposure[[spec$id]]), !any(exposure$has_missing_site),
            !any(exposure$annual_returns_na_then_absent))
  cols <- c(spec$id, spec$date, spec$price, controls, "month_id", "qtr_id", "lsoa",
            "msoa", "latitude", "longitude", "easting", "northing", "country")
  transactions <- arrow::read_parquet(
    if (sales) here("data", "processed", "house_price.parquet") else
      here("data", "processed", "zoopla", "zoopla_rentals.parquet"),
    col_select = dplyr::all_of(cols)
  )
  articles <- panel$load_quarterly_articles_data(
    panel$CONFIG$articles, origin = as.Date("2021-01-01"), end = as.Date("2024-12-01")
  )
  stopifnot(identical(as.integer(articles$qtr_id), 2:16))
  last_month <- if (sales) 48L else 36L
  d <- exposure |>
    dplyr::inner_join(transactions, by = spec$id) |>
    dplyr::inner_join(articles, by = "qtr_id") |>
    dplyr::mutate(log_price = log(.data[[spec$price]])) |>
    dplyr::filter(month_id >= 1L, month_id <= last_month, is.finite(log_price),
                  is.finite(log_cumulative_articles), !is.na(lsoa),
                  !is.na(latitude), !is.na(longitude)) |>
    add_district_year() |> as.data.table()
  d <- d[complete.cases(d[, ..controls])]
  for (v in if (sales) controls else "property_type") d[, (v) := forcats::as_factor(get(v))]
  stopifnot(!anyDuplicated(d[[spec$id]]), !anyNA(d[[spec$id]]))
  d[, `:=`(date = as_transaction_date(get(spec$date)), spill = spill_count_weekly_avg,
           log_articles = log_cumulative_articles, trend = (qtr_id - 7) / 4,
           cq = quarter, cm = (month_id - 1L) %% 12L + 1L, ym = month_id, yq = qtr_id)]
  d <- panel$attach_repeat_ids(d, spec)
  d[, property := match(repeat_id, unique(repeat_id))]
  # Give every unmatched transaction a unique ID outside the repeat mapping.
  d[is.na(repeat_id), property := -.I]
  d
}

repeat_sample <- function(d) {
  d <- d[!is.na(repeat_id)]
  stopifnot(!anyNA(d$date), all(panel$geography_contradictions(d) == 0L))
  d <- d[repeat_id %chin% panel$repeat_eligible_ids(d)]
  d <- d[!repeat_id %chin% panel$changed_property_ids(d, spec$change_cols)]
  if (sales) d <- d[as.character(property_type) %chin% ATTENTION_REPEAT_SALES_TYPES]
  d[, type_fixed := as.character(property_type)]
  d <- prune_attention_repeat_sample(d)
  stopifnot(uniqueN(d$repeat_id) == length(panel$repeat_eligible_ids(d)))
  d
}

cross <- design == "cross"
# Property effects absorb every location effect in the repeat panel.
loc_terms <- if (cross) c("None" = "", "District" = "lad", "MSOA" = "msoa", "LSOA" = "lsoa") else
  c("Property" = "property")
time_terms <- c(
  "None" = "", "Linear trend" = "", "Linear trend + calendar quarter" = "cq",
  "Year" = "year", "Year-quarter" = "yq", "Year-month" = "ym",
  "Year + calendar quarter" = "year + cq", "Year + calendar month" = "year + cm",
  "District x year" = "lad^year", "District x year-quarter" = "lad^yq",
  "District x year-month" = "lad^ym", "District x year + calendar quarter" = "lad^year + cq",
  "District x year + District x calendar quarter" = "lad^year + lad^cq",
  "District x year + District x calendar month" = "lad^year + lad^cm",
  "District x year + year-quarter" = "lad^year + yq",
  "MSOA x year-quarter" = "msoa^yq", "MSOA x year + calendar quarter" = "msoa^year + cq",
  "MSOA x year + year-quarter" = "msoa^year + yq",
  "LSOA x year + calendar quarter" = "lsoa^year + cq",
  "LSOA x year + year-quarter" = "lsoa^year + yq"
)

# Place an area-by-time specification in the first column it absorbs,
# omitting the redundant location effect from the model.
specs <- CJ(trend = with_trend, controls = if (cross) c(TRUE, FALSE) else FALSE,
            time = names(time_terms), location = names(loc_terms), sorted = FALSE)
if (cross) {
  specs[, area := sub(" x .*", "", time)]
  specs <- specs[!grepl(" x ", time) | match(location, names(loc_terms)) >= match(area, names(loc_terms))]
  specs[, area := NULL]
}

# Partial out the other columns after demeaning by the same FEs on the fitted sample.
variation <- function(m, d) {
  X <- m$X_demeaned[, names(coef(m)), drop = FALSE]
  b <- solve(crossprod(X))[, "x", drop = FALSE]
  r <- drop(X %*% (b / b["x", 1L]))
  ss <- sum(r^2)
  fwl <- drop(crossprod(r, m$y_demeaned)) / ss
  stopifnot(ss > 0, abs(fwl - coef(m)["x"]) < 1e-4 * se(m)["x"])
  ids <- obs(m)
  positive <- d$spill[ids] > 0
  mixed <- rep(TRUE, length(ids))
  for (group in m$fixef_id[grepl("lad|msoa|lsoa", names(m$fixef_id))]) {
    n <- max(group)
    both <- tabulate(group[positive], n) > 0 & tabulate(group[!positive], n) > 0
    mixed <- mixed & both[group]
  }
  w <- rowsum(r^2, d$property[ids], reorder = FALSE)[, 1]
  data.frame(ss_resid = ss, properties = length(w), properties_eff = ss^2 / sum(w^2),
             properties_80 = sum(cumsum(sort(w, decreasing = TRUE)) < 0.8 * ss) + 1L,
             fwl_error = abs(unname(fwl - coef(m)["x"])), share_mixed = sum(r[mixed]^2) / ss)
}

estimate <- function(d, s) {
  loc <- loc_terms[[s$location]]
  if (cross && startsWith(s$time, paste0(s$location, " x "))) loc <- ""
  fe <- c(loc, time_terms[[s$time]])
  fs <- paste(fe[nzchar(fe)], collapse = " + ")
  # The trend button changes only the interaction. A complete set of dated
  # quarter or month effects already spans the national article series.
  rhs <- c("spill", if (!grepl("yq|ym", fs)) "log_articles", "x",
           if (s$controls) controls,
           if (startsWith(s$time, "Linear trend")) "trend", if (s$trend) "spill_trend")
  fml <- as.formula(paste("log_price ~", paste(rhs, collapse = " + "),
                         if (nzchar(fs)) paste("|", fs)))
  m <- feols(fml, d, vcov = spatial_vcov(), demeaned = TRUE, notes = FALSE)
  stopifnot(is.null(m$iterations) || all(m$iterations < m$fixef.iter))
  if (!"x" %in% names(coef(m))) {
    return(data.frame(design = design, panel = if (sales) "Sales" else "Rentals",
                      radius = radius, s, fe = fs, n = nobs(m), identified = FALSE,
                      coef = NA_real_, se_conley = NA_real_))
  }
  stopifnot(is.null(m$collin.var))
  out <- data.frame(design = design, panel = if (sales) "Sales" else "Rentals",
                    radius = radius, s, fe = fs, n = nobs(m), identified = TRUE, coef = unname(coef(m)["x"]),
                    variation(m, d))
  for (term in c("spill", "log_articles", "spill_trend", "trend")) {
    out[[paste0("coef_", term)]] <- unname(coef(m)[term])
  }
  covs <- list(conley = vcov(m), robust = vcov(m, "hetero"),
               msoa = vcov(m, ~msoa), lsoa = vcov(m, ~lsoa))
  for (method in names(covs)) {
    V <- covs[[method]]
    se_x <- sqrt(V["x", "x"])
    out[[paste0("se_", method)]] <- se_x
    out[[paste0("p_", method)]] <- 2 * pt(-abs(out$coef / se_x), df = attr(V, "df.t"))
  }
  out
}


d <- load_sample(radius)
if (!cross) d <- repeat_sample(d)
d[, `:=`(x = spill * log_articles, spill_trend = spill * trend)]
stopifnot(!anyNA(d$property), all(is.finite(d$x)), all(d$spill >= 0),
          !anyNA(d$ym), !anyNA(d$msoa), !anyNA(d$lsoa), !anyNA(d$lad),
          nrow(specs) == if (cross) 122L else 20L)
message(nrow(d), " transactions, ", uniqueN(d$property), " properties, ",
        sum(d$country == "Wales"), " Welsh transactions")
rows <- vector("list", nrow(specs))
for (i in seq_len(nrow(specs))) {
  s <- specs[i]
  rows[[i]] <- estimate(d, s)
  cat(sprintf("[%d/%d] %s %s %dm | Spill trend %s controls %s | %s | %s: %.5f (%.5f) N=%d\n",
              i, nrow(specs), design, market, radius, s$trend, s$controls,
              s$location, s$time, rows[[i]]$coef, rows[[i]]$se_conley, rows[[i]]$n))
}
jsonlite::write_json(rbindlist(rows, fill = TRUE), OUT, digits = NA, na = "null")
message("Wrote ", OUT)
