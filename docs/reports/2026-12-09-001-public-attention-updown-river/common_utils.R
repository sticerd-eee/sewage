# ==============================================================================
# Shared Data Loading, 2D FE Grid, and Estimation Helpers
# Public Attention Extensions: Upstream/Downstream & River Distance
# ==============================================================================
#
# Conventions matched verbatim to the main slides & 2026-12-02 FE grid report:
#   - Windows: 2014-2024 (sales) / 2014-2023 (rentals) for both designs
#   - Attention: log cumulative LexisNexis UK articles from March 1989 through
#     the end of the quarter preceding the transaction quarter
#   - Linear trend: years since 2022 Q3 Google Trends peak, (qtr_id - 7) / 4
#   - 2D FE grid:
#       Across: Location (None, District, MSOA, LSOA) x 11 Time / Area x Time FEs
#       Within: Property FE + (Year, District/MSOA/LSOA x year) x (None, Qtr, Year-Qtr)
#   - Inference: 1 km Conley spatial standard errors (fixest::conley(cutoff = 1))
# ==============================================================================

source(here::here("scripts", "R", "utils", "script_setup.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"), local = TRUE)
source(here::here("scripts", "R", "09_analysis", "05_news", "extensive_margin_news_utils.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "repeat_transactions_utils.R"), local = TRUE)

REPORT_DIR <- here::here("docs", "reports", "2026-12-09-001-public-attention-updown-river")
CACHE_DIR <- file.path(REPORT_DIR, "cache")
RESULTS_DIR <- file.path(REPORT_DIR, "results")

configure_threads <- function() {
  nt <- suppressWarnings(as.integer(Sys.getenv("REPORT_THREADS", "2")))
  if (is.na(nt) || nt < 1L) nt <- 2L
  data.table::setDTthreads(nt)
  fixest::setFixest_nthreads(nt)
  invisible(nt)
}

COMMON_CONFIG <- list(
  base_year = 2021L,
  peak_qtr_id = 7L, # 2022 Q3
  article_start = as.Date("1989-03-01"),
  article_end = as.Date("2024-12-01"),
  article_path = here::here("data", "processed", "lexis_nexis", "monthly_search_hits.parquet"),
  nearest_site_path = here::here("data", "processed", "proximity", "coordinate_nearest_site_group_long_run.parquet"),
  rivers_shp = if (file.exists("/Users/jacopo/Library/CloudStorage/Dropbox/01_projects/sewage/upstream_downstream/data/oprvrs_essh_gb/data/WatercourseLink.shp")) {
    "/Users/jacopo/Library/CloudStorage/Dropbox/01_projects/sewage/upstream_downstream/data/oprvrs_essh_gb/data/WatercourseLink.shp"
  } else {
    here::here("data", "raw", "rivers", "OSRivers_shapefile", "WatercourseLink.shp")
  },
  markets = list(
    sales = list(
      label = "Sales",
      id_col = "house_id",
      price_col = "price",
      date_col = "date_of_transfer",
      start_year = 2014L,
      end_year = 2024L,
      controls = c("property_type", "old_new", "duration"),
      change_cols = "property_type",
      repeat_keep_types = c("D", "F", "S", "T"),
      history_path = here::here("data", "processed", "transactions", "sales_long_run.parquet"),
      mapping_path = here::here("data", "processed", "analysis_datasets", "repeat_transactions", "sales_repeat_mapping.parquet")
    ),
    rentals = list(
      label = "Rentals",
      id_col = "rental_id",
      price_col = "listing_price",
      date_col = "rented_est",
      start_year = 2014L,
      end_year = 2023L,
      controls = c("property_type", "bedrooms", "bathrooms"),
      change_cols = c("property_type", "bedrooms", "bathrooms"),
      repeat_keep_types = NULL,
      history_path = here::here("data", "processed", "transactions", "rentals_long_run.parquet"),
      mapping_path = here::here("data", "processed", "analysis_datasets", "repeat_transactions", "rentals_repeat_mapping.parquet")
    )
  )
)

month_id_of <- function(year, month) {
  (as.integer(year) - COMMON_CONFIG$base_year) * 12L + as.integer(month)
}

build_article_calendar <- function() {
  art <- as.data.table(as.data.frame(load_quarterly_articles_data(
    COMMON_CONFIG$article_path,
    origin = COMMON_CONFIG$article_start,
    end = COMMON_CONFIG$article_end,
    windows = 4L
  )))
  art <- art[, .(qtr_id = as.integer(qtr_id), log_articles = as.numeric(log_cumulative_articles))]
  stopifnot(!anyDuplicated(art$qtr_id), all(is.finite(art$log_articles)))
  art
}

# Load all England transactions for one market on its 2014-2024/2023 window,
# pre-filtered to coord_table (easting, northing) inside Arrow.
load_market_transactions <- function(market, coord_table = NULL, articles = NULL) {
  spec <- COMMON_CONFIG$markets[[market]]
  start_m <- month_id_of(spec$start_year, 1L)
  end_m <- month_id_of(spec$end_year, 12L)

  cols <- unique(c(
    spec$id_col, spec$price_col, spec$date_col,
    "country", "month_id", "qtr_id",
    "easting", "northing", "latitude", "longitude",
    "lsoa", "msoa", spec$controls
  ))

  ds <- arrow::open_dataset(spec$history_path) |>
    dplyr::select(dplyr::all_of(cols)) |>
    dplyr::filter(
      .data$month_id >= start_m,
      .data$month_id <= end_m,
      !is.na(.data$country),
      .data$country == "England",
      .data[[spec$price_col]] > 0,
      !is.na(.data$easting),
      !is.na(.data$northing),
      !is.na(.data$latitude),
      !is.na(.data$longitude),
      !is.na(.data$lsoa),
      .data$lsoa != "",
      !is.na(.data$msoa),
      .data$msoa != ""
    ) |>
    dplyr::select(-"country")

  if (!is.null(coord_table)) {
    arrow_coords <- arrow::arrow_table(as.data.frame(coord_table))
    ds <- dplyr::inner_join(ds, arrow_coords, by = c("easting", "northing"))
  }

  dt <- ds |>
    dplyr::collect() |>
    as.data.frame()
  data.table::setDT(dt)

  dt[, `:=`(
    log_price = log(as.numeric(get(spec$price_col))),
    date = as_transaction_date(get(spec$date_col)),
    easting = as.integer(easting),
    northing = as.integer(northing),
    month_id = as.integer(month_id),
    qtr_id = as.integer(qtr_id)
  )]
  dt <- dt[is.finite(log_price) & !is.na(date)]
  dt[, c(spec$price_col, spec$date_col) := NULL]

  district_pattern <- " [0-9]{3}[A-Z]$"
  stopifnot(all(grepl(district_pattern, dt$lsoa)))
  month_idx <- dt$month_id - 1L
  dt[, `:=`(
    lad = sub(district_pattern, "", lsoa),
    year = COMMON_CONFIG$base_year + month_idx %/% 12L,
    quarter = (month_idx %% 12L) %/% 3L + 1L,
    trend = (qtr_id - COMMON_CONFIG$peak_qtr_id) / 4
  )]

  if (!is.null(articles)) {
    dt[articles, on = .(qtr_id), log_articles := i.log_articles]
    stopifnot(!anyNA(dt$log_articles))
  }

  if (market == "sales") {
    dt[, `:=`(
      property_type = factor(property_type),
      old_new = factor(old_new),
      duration = factor(duration)
    )]
  } else {
    dt[, property_type := factor(property_type)]
  }

  dt
}

filter_across_sample <- function(dt, market) {
  spec <- COMMON_CONFIG$markets[[market]]
  keep <- rep(TRUE, nrow(dt))
  for (col in spec$controls) {
    keep <- keep & !is.na(dt[[col]])
  }
  dt[keep]
}

build_repeat_panel_2014 <- function(dt, market) {
  spec <- COMMON_CONFIG$markets[[market]]
  id_col <- spec$id_col
  ids <- dt[[id_col]]
  stopifnot(!anyDuplicated(ids))

  mp <- arrow::open_dataset(spec$mapping_path) |>
    dplyr::select(dplyr::all_of(c(id_col, "repeat_id"))) |>
    dplyr::filter(.data[[id_col]] %in% ids) |>
    dplyr::collect() |>
    as.data.frame()
  data.table::setDT(mp)
  stopifnot(!anyDuplicated(mp[[id_col]]), !anyNA(mp$repeat_id))

  out <- data.table::copy(dt)
  out[, repeat_id := mp$repeat_id[data.table::chmatch(get(id_col), mp[[id_col]])]]
  out <- out[!is.na(repeat_id)]

  if (!is.null(spec$repeat_keep_types)) {
    out <- out[as.character(property_type) %chin% spec$repeat_keep_types]
  }

  for (cols in list(c("easting", "northing"), "lsoa", "msoa")) {
    x <- unique(out[, c("repeat_id", cols), with = FALSE])
    n_contra <- nrow(x[, .N, by = repeat_id][N > 1L])
    if (n_contra > 0L) {
      stop("Repeat groups with contradictory ", paste(cols, collapse = "/"), ": ", n_contra, call. = FALSE)
    }
  }

  elig1 <- unique(out[, .(repeat_id, date)])[, .N, by = repeat_id][N >= 2L, repeat_id]
  out <- out[repeat_id %chin% elig1]

  changed <- unique(unlist(lapply(spec$change_cols, function(col) {
    val <- out[[col]]
    sub_dt <- out[!is.na(val), c("repeat_id", col), with = FALSE]
    unique(sub_dt)[, .N, by = repeat_id][N > 1L, repeat_id]
  })))
  if (length(changed) > 0L) {
    out <- out[!repeat_id %chin% changed]
  }

  elig2 <- unique(out[, .(repeat_id, date)])[, .N, by = repeat_id][N >= 2L, repeat_id]
  out <- out[repeat_id %chin% elig2]
  out
}

# ------------------------------------------------------------------------------
# 2D Fixed-Effects Grid (matched to 2026-12-02-001-public-attention-fe-specifications)
# ------------------------------------------------------------------------------
ACROSS_LOC_TERMS <- c("None" = "", "District" = "lad", "MSOA" = "msoa", "LSOA" = "lsoa")
ACROSS_TIME_TERMS <- c(
  "None" = "",
  "Year" = "year",
  "Year + calendar quarter" = "year + quarter",
  "Year-quarter" = "qtr_id",
  "District x year" = "lad^year",
  "District x year + calendar quarter" = "lad^year + quarter",
  "District x year + year-quarter" = "lad^year + qtr_id",
  "MSOA x year + calendar quarter" = "msoa^year + quarter",
  "MSOA x year + year-quarter" = "msoa^year + qtr_id",
  "LSOA x year + calendar quarter" = "lsoa^year + quarter",
  "LSOA x year + year-quarter" = "lsoa^year + qtr_id"
)

WITHIN_LOC_TERMS <- c(
  "Year" = "year",
  "District x year" = "lad^year",
  "MSOA x year" = "msoa^year",
  "LSOA x year" = "lsoa^year"
)
WITHIN_TIME_TERMS <- c(
  "None" = "",
  "Calendar quarter" = "quarter",
  "Year-quarter" = "qtr_id"
)

skip_across_cell <- function(ln, tn) {
  (startsWith(tn, "District x") && ln == "District") ||
    (startsWith(tn, "MSOA x") && ln %in% c("District", "MSOA")) ||
    (startsWith(tn, "LSOA x") && ln != "None")
}

build_fe_grid <- function(design, fe_mode = c("full", "anchor")) {
  fe_mode <- match.arg(fe_mode)
  if (design == "across") {
    if (fe_mode == "full") {
      g <- data.table::CJ(
        trend = c(FALSE, TRUE),
        location = names(ACROSS_LOC_TERMS),
        time = names(ACROSS_TIME_TERMS),
        sorted = FALSE
      )
      g <- g[!mapply(skip_across_cell, location, time)]
    } else {
      g <- data.table::CJ(
        trend = c(FALSE, TRUE),
        pair = seq_len(6L),
        sorted = FALSE
      )
      anchors <- data.table::data.table(
        pair = 1:6,
        location = c("MSOA", "MSOA", "LSOA", "LSOA", "LSOA", "LSOA"),
        time = c(
          "Year + calendar quarter", "Year-quarter",
          "Year + calendar quarter", "Year-quarter",
          "District x year + calendar quarter", "District x year + year-quarter"
        )
      )
      g <- merge(g, anchors, by = "pair", sort = FALSE)[, pair := NULL]
    }
    g[, fe := mapply(function(l, t) {
      parts <- c(ACROSS_LOC_TERMS[[l]], ACROSS_TIME_TERMS[[t]])
      parts <- parts[parts != ""]
      paste(parts, collapse = " + ")
    }, location, time)]
    return(g)
  }

  # within
  if (fe_mode == "full") {
    g <- data.table::CJ(
      trend = c(FALSE, TRUE),
      location = names(WITHIN_LOC_TERMS),
      time = names(WITHIN_TIME_TERMS),
      sorted = FALSE
    )
  } else {
    g <- data.table::CJ(
      trend = c(FALSE, TRUE),
      location = c("MSOA x year", "LSOA x year"),
      time = c("Calendar quarter", "Year-quarter"),
      sorted = FALSE
    )
  }
  g[, fe := mapply(function(l, t) {
    parts <- c("repeat_id", WITHIN_LOC_TERMS[[l]], WITHIN_TIME_TERMS[[t]])
    parts <- parts[parts != ""]
    paste(parts, collapse = " + ")
  }, location, time)]
  g
}

absorbs_trend <- function(fs) {
  grepl("qtr_id", fs, fixed = TRUE) ||
    (grepl("quarter", fs, fixed = TRUE) && grepl("year", fs, fixed = TRUE))
}

# ------------------------------------------------------------------------------
# Binary Treatment 2D FE Grid Estimator
# ------------------------------------------------------------------------------
fit_binary_fe_grid <- function(dt, design, market, meta, fe_mode = "full") {
  grid <- build_fe_grid(design, fe_mode)
  ctrl_str <- paste(COMMON_CONFIG$markets[[market]]$controls, collapse = " + ")
  out <- vector("list", nrow(grid))

  n_sample <- nrow(dt)
  n_treated <- sum(dt$treated == 1L)
  n_control <- sum(dt$treated == 0L)

  for (i in seq_len(nrow(grid))) {
    s <- grid[i]
    t0 <- Sys.time()
    fs <- s$fe
    ab <- absorbs_trend(fs)

    rhs <- if (design == "across") {
      paste(
        "treated + log_articles + treated:log_articles +", ctrl_str,
        if (s$trend && !ab) "+ trend",
        if (s$trend) "+ treated_trend"
      )
    } else {
      paste(
        "treated:log_articles + log_articles",
        if (s$trend && !ab) "+ trend",
        if (s$trend) "+ treated_trend"
      )
    }
    fml <- stats::as.formula(paste("log_price ~", rhs, if (nzchar(fs)) paste("|", fs)))

    m <- fixest::feols(
      fml,
      data = dt,
      vcov = spatial_vcov(),
      fixef.rm = "perfect_fit",
      mem.clean = TRUE
    )
    stopifnot(
      is.null(m$iterations) || all(m$iterations < m$fixef.iter),
      max(abs(colMeans(m$scores))) < 1e-6
    )

    ct <- fixest::coeftable(m)
    term_int <- "treated:log_articles"
    stopifnot(term_int %in% rownames(ct))
    has_tr <- s$trend && ("treated_trend" %in% rownames(ct))

    row <- c(
      meta,
      list(
        design = design,
        market = COMMON_CONFIG$markets[[market]]$label,
        fe_mode = fe_mode,
        location = s$location,
        time = s$time,
        fe = fs,
        trend = s$trend,
        estimate = unname(ct[term_int, "Estimate"]),
        std_error = unname(ct[term_int, "Std. Error"]),
        p_value = unname(ct[term_int, "Pr(>|t|)"]),
        trend_est = if (has_tr) unname(ct["treated_trend", "Estimate"]) else NA_real_,
        trend_se = if (has_tr) unname(ct["treated_trend", "Std. Error"]) else NA_real_,
        nobs = as.integer(stats::nobs(m)),
        n_sample = as.integer(n_sample),
        n_treated = as.integer(n_treated),
        n_control = as.integer(n_control),
        n_properties = if (design == "within") as.integer(data.table::uniqueN(dt$repeat_id[fixest::obs(m)])) else NA_integer_,
        adj_r2 = unname(fixest::fitstat(m, "ar2")[[1L]])
      )
    )
    out[[i]] <- as.data.frame(row, stringsAsFactors = FALSE)
    if (i == 1L || i == nrow(grid) || (i %% 12L == 0L)) {
      cat(sprintf(
        "    [%d/%d %s %s | tr=%s | %s | %s] b=%.4f (se=%.4f, N=%s) %.1fs\n",
        i, nrow(grid), design, market, s$trend, s$location, s$time,
        row$estimate, row$std_error, format(row$nobs, big.mark = ","),
        as.numeric(Sys.time() - t0, units = "secs")
      ))
    }
    rm(m); gc(FALSE)
  }

  data.table::rbindlist(out, fill = TRUE)
}

# ------------------------------------------------------------------------------
# Inverse River-Distance (Up vs Down Horse-Race) 2D FE Grid Estimator
# ------------------------------------------------------------------------------
fit_idw_fe_grid <- function(dt, design, market, meta, fe_mode = "full") {
  grid <- build_fe_grid(design, fe_mode)
  ctrl_str <- paste(COMMON_CONFIG$markets[[market]]$controls, collapse = " + ")
  out <- vector("list", nrow(grid))

  dt[, `:=`(w_up_att = w_up * log_articles, w_down_att = w_down * log_articles)]
  n_sample <- nrow(dt)
  n_pos_up <- sum(dt$w_up > 0)
  n_pos_down <- sum(dt$w_down > 0)

  for (i in seq_len(nrow(grid))) {
    s <- grid[i]
    t0 <- Sys.time()
    fs <- s$fe
    ab <- absorbs_trend(fs)

    rhs <- if (design == "across") {
      paste(
        "w_up + w_down + log_articles + w_up_att + w_down_att +", ctrl_str,
        if (s$trend && !ab) "+ trend",
        if (s$trend) "+ w_up_trend + w_down_trend"
      )
    } else {
      paste(
        "w_up_att + w_down_att + log_articles",
        if (s$trend && !ab) "+ trend",
        if (s$trend) "+ w_up_trend + w_down_trend"
      )
    }
    fml <- stats::as.formula(paste("log_price ~", rhs, if (nzchar(fs)) paste("|", fs)))

    m <- fixest::feols(
      fml,
      data = dt,
      vcov = spatial_vcov(),
      fixef.rm = "perfect_fit",
      mem.clean = TRUE
    )
    stopifnot(
      is.null(m$iterations) || all(m$iterations < m$fixef.iter),
      max(abs(colMeans(m$scores))) < 1e-6
    )

    ct <- fixest::coeftable(m)
    V <- stats::vcov(m)
    tu <- "w_up_att"
    td <- "w_down_att"
    stopifnot(tu %in% rownames(ct), td %in% rownames(ct))

    up_b <- unname(ct[tu, "Estimate"])
    up_se <- unname(ct[tu, "Std. Error"])
    up_p <- unname(ct[tu, "Pr(>|t|)"])
    dn_b <- unname(ct[td, "Estimate"])
    dn_se <- unname(ct[td, "Std. Error"])
    dn_p <- unname(ct[td, "Pr(>|t|)"])

    diff_b <- up_b - dn_b
    diff_var <- as.numeric(V[tu, tu] + V[td, td] - 2 * V[tu, td])
    diff_se <- sqrt(max(diff_var, 0))
    df_t <- fixest::degrees_freedom(m, type = "t")
    diff_p <- if (is.finite(df_t) && df_t > 0) {
      2 * stats::pt(-abs(diff_b / diff_se), df = df_t)
    } else {
      2 * stats::pnorm(-abs(diff_b / diff_se))
    }

    row <- c(
      meta,
      list(
        design = design,
        market = COMMON_CONFIG$markets[[market]]$label,
        fe_mode = fe_mode,
        location = s$location,
        time = s$time,
        fe = fs,
        trend = s$trend,
        up_est = up_b, up_se = up_se, up_p = up_p,
        down_est = dn_b, down_se = dn_se, down_p = dn_p,
        estimate = diff_b, std_error = diff_se, p_value = diff_p,
        nobs = as.integer(stats::nobs(m)),
        n_sample = as.integer(n_sample),
        n_treated = as.integer(n_pos_up),
        n_control = as.integer(n_pos_down),
        n_properties = if (design == "within") as.integer(data.table::uniqueN(dt$repeat_id[fixest::obs(m)])) else NA_integer_,
        adj_r2 = unname(fixest::fitstat(m, "ar2")[[1L]])
      )
    )
    out[[i]] <- as.data.frame(row, stringsAsFactors = FALSE)
    if (i == 1L || i == nrow(grid) || (i %% 12L == 0L)) {
      cat(sprintf(
        "    [IDW %d/%d %s %s | tr=%s | %s | %s] up=%.4f dn=%.4f diff=%.4f (se=%.4f, N=%s) %.1fs\n",
        i, nrow(grid), design, market, s$trend, s$location, s$time,
        up_b, dn_b, diff_b, diff_se, format(row$nobs, big.mark = ","),
        as.numeric(Sys.time() - t0, units = "secs")
      ))
    }
    rm(m); gc(FALSE)
  }

  data.table::rbindlist(out, fill = TRUE)
}

# ------------------------------------------------------------------------------
# Annual Event Studies with Joint 2014-2018 Pre-Trend Wald p-value
# ------------------------------------------------------------------------------
joint_pretrend_pval <- function(b_vec, V_mat) {
  if (length(b_vec) == 0L) return(NA_real_)
  stat <- tryCatch(
    as.numeric(crossprod(b_vec, solve(V_mat, b_vec))),
    error = function(e) NA_real_
  )
  if (!is.finite(stat) || stat < 0) return(NA_real_)
  stats::pchisq(stat, df = length(b_vec), lower.tail = FALSE)
}

fit_event_study <- function(dt, design, market, meta, ref_year = 2019L) {
  t0 <- Sys.time()
  ctrl_str <- paste(COMMON_CONFIG$markets[[market]]$controls, collapse = " + ")
  if (design == "across") {
    fe <- "lsoa + lad^year + quarter"
    spec_label <- "LSOA + Dist x Year + Qtr"
    rhs <- paste0("treated + i(year, treated, ref = ", ref_year, ") + ", ctrl_str)
  } else {
    fe <- "repeat_id + lsoa^year + quarter"
    spec_label <- "Property + LSOA x Year + Qtr"
    rhs <- paste0("i(year, treated, ref = ", ref_year, ")")
  }
  fml <- stats::as.formula(paste("log_price ~", rhs, "|", fe))

  m <- fixest::feols(fml, data = dt, vcov = spatial_vcov(), fixef.rm = "perfect_fit", mem.clean = TRUE)
  stopifnot(
    is.null(m$iterations) || all(m$iterations < m$fixef.iter),
    max(abs(colMeans(m$scores))) < 1e-6
  )

  ct <- as.data.frame(fixest::coeftable(m))
  ct$term <- rownames(ct)
  V <- stats::vcov(m)
  ev <- ct[grepl("^year::[0-9]{4}:treated$", ct$term), , drop = FALSE]
  years <- as.integer(sub("^year::([0-9]{4}):treated$", "\\1", ev$term))

  pre_terms <- ev$term[years < ref_year]
  pre_p <- joint_pretrend_pval(ev$Estimate[years < ref_year], V[pre_terms, pre_terms, drop = FALSE])

  res <- data.table::data.table(
    year = c(years, ref_year),
    estimate = c(ev$Estimate, 0.0),
    std_error = c(ev[["Std. Error"]], 0.0),
    p_value = c(ev[["Pr(>|t|)"]], NA_real_)
  )
  data.table::setorder(res, year)

  for (nm in names(meta)) res[, (nm) := meta[[nm]]]
  res[, `:=`(
    design = design,
    market = COMMON_CONFIG$markets[[market]]$label,
    spec_label = spec_label,
    ref_year = ref_year,
    pretrend_p = pre_p,
    nobs = as.integer(stats::nobs(m))
  )]

  cat(sprintf(
    "    [ES %s %s] N=%s pretrend_p=%.3f (%.1fs)\n",
    design, market, format(stats::nobs(m), big.mark = ","), pre_p,
    as.numeric(Sys.time() - t0, units = "secs")
  ))
  rm(m); gc(FALSE)
  res
}

fit_idw_event_study <- function(dt, design, market, meta, ref_year = 2019L) {
  t0 <- Sys.time()
  ctrl_str <- paste(COMMON_CONFIG$markets[[market]]$controls, collapse = " + ")
  if (design == "across") {
    fe <- "lsoa + lad^year + quarter"
    spec_label <- "LSOA + Dist x Year + Qtr"
    rhs <- paste0("w_up + w_down + i(year, w_up, ref = ", ref_year, ") + i(year, w_down, ref = ", ref_year, ") + ", ctrl_str)
  } else {
    fe <- "repeat_id + lsoa^year + quarter"
    spec_label <- "Property + LSOA x Year + Qtr"
    rhs <- paste0("i(year, w_up, ref = ", ref_year, ") + i(year, w_down, ref = ", ref_year, ")")
  }
  fml <- stats::as.formula(paste("log_price ~", rhs, "|", fe))

  m <- fixest::feols(fml, data = dt, vcov = spatial_vcov(), fixef.rm = "perfect_fit", mem.clean = TRUE)
  stopifnot(
    is.null(m$iterations) || all(m$iterations < m$fixef.iter),
    max(abs(colMeans(m$scores))) < 1e-6
  )

  ct <- as.data.frame(fixest::coeftable(m))
  ct$term <- rownames(ct)
  V <- stats::vcov(m)

  ev_u <- ct[grepl("^year::[0-9]{4}:w_up$", ct$term), , drop = FALSE]
  years <- sort(as.integer(sub("^year::([0-9]{4}):w_up$", "\\1", ev_u$term)))
  all_years <- sort(c(years, ref_year))

  # Compute per-year diff (up - down) and joint pre-trend p-value on (up - down) for years < ref_year
  pre_yrs <- years[years < ref_year]
  K <- length(pre_yrs)
  L <- matrix(0, nrow = K, ncol = 2L * K)
  pre_names <- c(paste0("year::", pre_yrs, ":w_up"), paste0("year::", pre_yrs, ":w_down"))
  for (k in seq_len(K)) {
    L[k, k] <- 1
    L[k, K + k] <- -1
  }
  b_sub <- stats::coef(m)[pre_names]
  V_sub <- V[pre_names, pre_names, drop = FALSE]
  pre_diff_b <- as.numeric(L %*% b_sub)
  pre_diff_V <- L %*% V_sub %*% t(L)
  pre_p <- joint_pretrend_pval(pre_diff_b, pre_diff_V)

  rows <- lapply(all_years, function(yr) {
    if (yr == ref_year) {
      return(data.table::data.table(
        year = yr, up_est = 0, up_se = 0, down_est = 0, down_se = 0,
        estimate = 0, std_error = 0, p_value = NA_real_
      ))
    }
    tu <- paste0("year::", yr, ":w_up")
    td <- paste0("year::", yr, ":w_down")
    ub <- ct[tu, "Estimate"]; use <- ct[tu, "Std. Error"]
    db <- ct[td, "Estimate"]; dse <- ct[td, "Std. Error"]
    diff_b <- ub - db
    diff_se <- sqrt(max(as.numeric(V[tu, tu] + V[td, td] - 2 * V[tu, td]), 0))
    diff_p <- 2 * stats::pnorm(-abs(diff_b / diff_se))
    data.table::data.table(
      year = yr, up_est = ub, up_se = use, down_est = db, down_se = dse,
      estimate = diff_b, std_error = diff_se, p_value = diff_p
    )
  })
  res <- data.table::rbindlist(rows)
  for (nm in names(meta)) res[, (nm) := meta[[nm]]]
  res[, `:=`(
    design = design,
    market = COMMON_CONFIG$markets[[market]]$label,
    spec_label = spec_label,
    ref_year = ref_year,
    pretrend_p = pre_p,
    nobs = as.integer(stats::nobs(m))
  )]

  cat(sprintf(
    "    [ES-IDW %s %s] N=%s pretrend_p=%.3f (%.1fs)\n",
    design, market, format(stats::nobs(m), big.mark = ","), pre_p,
    as.numeric(Sys.time() - t0, units = "secs")
  ))
  rm(m); gc(FALSE)
  res
}
