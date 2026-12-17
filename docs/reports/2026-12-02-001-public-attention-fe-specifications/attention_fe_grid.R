# How does the Near x log(Articles) estimate of the slide deck's across- and
# within-property attention tables move with the fixed effects and the Near
# radius, with and without the Near trend?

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
OUT <- here("docs", "reports", "2026-12-02-001-public-attention-fe-specifications",
            "results", paste0(design, "_", market, if (radius != 500L) paste0("_", radius, "m"), ".json"))
env <- new.env(parent = globalenv())

load_cross <- function() {
  sys.source(file.path(NEWS, "did_attention_cross_long_window.R"), envir = env, keep.source = FALSE)
  env$initialise_environment()
  w <- env$CONFIG$windows
  sel <- w$market == market & w$start_year == 2014L
  d <- env$build_window_sample(w[sel], env$load_sample_builder(), env$build_article_measures())
  d <- env$radius_sample(d, radius)
  d[, `:=`(cq = (qtr_id - 1L) %% 4L + 1L, trend = (qtr_id - env$CONFIG$peak_qtr_id) / 4,
           cm = (month_id - 1L) %% 12L + 1L, ym = month_id, yq = qtr_id)]
  # A transaction outside the repeat mapping is a property of its own.
  id <- if (market == "sales") "house_id" else "rental_id"
  ids <- d[[id]]
  mp <- as.data.frame(dplyr::collect(dplyr::filter(dplyr::select(arrow::open_dataset(
    here("data", "processed", "repeated_transactions", paste0("repeated_", market, ".parquet"))),
    dplyr::all_of(c(id, "repeat_id"))), .data[[id]] %in% ids)))
  stopifnot(!anyDuplicated(ids), !anyDuplicated(mp[[id]]), !anyNA(mp$repeat_id))
  rid <- mp$repeat_id[chmatch(ids, mp[[id]])]
  key <- ifelse(is.na(rid), paste0("t", ids), paste0("r", rid))
  d[, property := match(key, unique(key))]
  d[, (id) := NULL]
  cat(sprintf("%s: %s rows, %d not in repeat mapping, %s properties\n",
              market, format(nrow(d), big.mark = ","), sum(is.na(rid)), format(max(d$property), big.mark = ",")))
  rm(mp, rid, key, ids); gc()
  d
}

load_repeat <- function() {
  sys.source(file.path(NEWS, "did_attention_repeat_trend.R"), envir = env, keep.source = FALSE)
  panel <- env$attention_repeat_panel_env
  comparison <- list(near_min = 0L, near_max = radius, far_min = 1000L, far_max = 2000L)
  # Prune after selecting the bands. The pipeline's published counts apply only at 500 m.
  d <- env$load_attention_repeat_panel(market, comparison)
  d <- if (market == "sales") env$build_recent_sales_sample(d) else env$prune_attention_repeat_sample(d)
  if (radius == 500L) env$check_attention_repeat_sample(d, if (market == "sales") "sales_recent" else "rentals")
  peak <- panel$date_year_quarter(env$CONFIG$peak_month)
  d[, `:=`(lad = sub(" [0-9]{3}[A-Z]$", "", lsoa), cq = quarter(date), cm = month(date),
           ym = year * 12L + month(date), yq = year_quarter, trend = (year_quarter - peak) / 4,
           log_articles = log_cumulative_articles, property = match(repeat_id, unique(repeat_id)))]
  d[, near_trend := near_bin * trend]
  d
}

cross <- design == "cross"
if (cross) {
  loc_terms <- c("None" = "", "District" = "lad", "MSOA" = "msoa", "LSOA" = "lsoa")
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
} else {
  loc_terms <- c("Year" = "year", "District x year" = "lad^year",
                 "MSOA x year" = "msoa^year", "LSOA x year" = "lsoa^year")
  time_terms <- c("None" = "", "Linear trend" = "", "Calendar quarter" = "cq",
                  "Calendar month" = "cm", "Year-quarter" = "yq", "Year-month" = "ym")
}

# Place an area-by-time specification in the first column it absorbs,
# omitting the redundant location effect from the model.
specs <- CJ(trend = c(TRUE, FALSE), controls = if (cross) c(TRUE, FALSE) else FALSE,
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
  near <- d$near_bin[ids] == 1L
  mixed <- rep(TRUE, length(ids))
  for (group in m$fixef_id[grepl("lad|msoa|lsoa", names(m$fixef_id))]) {
    n <- max(group)
    both <- tabulate(group[near], n) > 0 & tabulate(group[!near], n) > 0
    mixed <- mixed & both[group]
  }
  w <- rowsum(r^2, d$property[ids], reorder = FALSE)[, 1]
  data.frame(ss_resid = ss, properties = length(w), properties_eff = ss^2 / sum(w^2),
             properties_80 = sum(cumsum(sort(w, decreasing = TRUE)) < 0.8 * ss) + 1L,
             share_mixed = sum(r[mixed]^2) / ss)
}

estimate <- function(d, s) {
  loc <- loc_terms[[s$location]]
  if (cross && startsWith(s$time, paste0(s$location, " x "))) loc <- ""
  fe <- c(if (!cross) "property", loc, time_terms[[s$time]])
  fs <- paste(fe[nzchar(fe)], collapse = " + ")
  # The trend button changes only the interaction. A complete set of dated
  # quarter or month effects already spans the national article series.
  rhs <- c(if (cross) "near_bin", if (!grepl("yq|ym", fs)) "log_articles", "x",
           if (s$controls) env$CONFIG$controls[[market]],
           if (startsWith(s$time, "Linear trend")) "trend", if (s$trend) "near_trend")
  fml <- as.formula(paste("log_price ~", paste(rhs, collapse = " + "),
                         if (nzchar(fs)) paste("|", fs)))
  m <- feols(fml, d, vcov = spatial_vcov(), demeaned = TRUE, notes = FALSE)
  stopifnot(is.null(m$iterations) || all(m$iterations < m$fixef.iter),
            "x" %in% names(coef(m)), is.null(m$collin.var))
  out <- data.frame(design = design, panel = if (market == "sales") "Sales" else "Rentals",
                    radius = radius, s, fe = fs, n = nobs(m), coef = unname(coef(m)["x"]),
                    variation(m, d))
  for (term in c("near_bin", "log_articles", "near_trend", "trend")) {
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

d <- if (cross) load_cross() else load_repeat()
d[, x := near_bin * log_articles]
stopifnot(!anyNA(d$property), !anyNA(d$near_bin), !anyNA(d$x),
          !anyNA(d$ym), !anyNA(d$msoa), !anyNA(d$lsoa), !anyNA(d$lad))
rows <- vector("list", nrow(specs))
for (i in seq_len(nrow(specs))) {
  s <- specs[i]
  rows[[i]] <- estimate(d, s)
  cat(sprintf("[%d/%d] %s %s %dm | Near trend %s controls %s | %s | %s: %.5f (%.5f) N=%d\n",
              i, nrow(specs), design, market, radius, s$trend, s$controls,
              s$location, s$time, rows[[i]]$coef, rows[[i]]$se_conley, rows[[i]]$n))
}
jsonlite::write_json(rbindlist(rows), OUT, digits = NA, na = "null")
message("Wrote ", OUT)
