# ==============================================================================
# Idea 1: Public Attention — Upstream vs Downstream Overflows (Full 2D FE Grid)
# ==============================================================================
#
# Usage:
#   Rscript run_idea1_updown.R <sales|rentals> [all|nearest|exclusive|idw] [--force]
#
# Slices per market (each cached to results/idea1_<market>_<slice>.json):
#   - nearest_{50,100,250,500,1000}m: binary nearest overflow along river
#   - exclusive_{50,100,250,500,1000}m: binary only-upstream vs only-downstream
#   - idw_{250,500,1000}m: pure spatial inverse river distance sum(100 / r_ij)
#     separately for upstream and downstream overflows + Wald (Up - Down) test
#
# Every slice estimates the full 2D FE grid (62 across + 24 within specs) plus
# annual event studies (across & within) with joint 2014-2018 pre-trend p-value.
# ==============================================================================

suppressPackageStartupMessages({
  library(arrow)
  library(data.table)
  library(dplyr)
  library(fixest)
  library(here)
  library(jsonlite)
})

REPORT_DIR <- here::here("docs", "reports", "2026-12-09-001-public-attention-updown-river")
source(file.path(REPORT_DIR, "common_utils.R"), local = TRUE)
configure_threads()

args <- commandArgs(trailingOnly = TRUE)
FORCE <- "--force" %in% args
pos_args <- args[!startsWith(args, "--")]
if (length(pos_args) < 1L) stop("Usage: Rscript run_idea1_updown.R <sales|rentals> [all|nearest|exclusive|idw] [--force]", call. = FALSE)
MARKET <- match.arg(pos_args[1L], c("sales", "rentals"))
MODE_FILTER <- if (length(pos_args) >= 2L) match.arg(pos_args[2L], c("all", "nearest", "exclusive", "idw")) else "all"

SIGNED_CACHE <- file.path(CACHE_DIR, "signed_inland_pairs.parquet")
if (!file.exists(SIGNED_CACHE)) stop("Missing ", SIGNED_CACHE, "; run build_spatial_caches.R first.", call. = FALSE)

BINARY_RADII <- c(50L, 100L, 250L, 500L, 1000L)
IDW_RADII <- c(250L, 500L, 1000L)
# Minimum river-distance floor (metres) for 100/r_ij to prevent extreme single-property
# leverage from near-zero snapping distances (checked against quantile printout).
IDW_MIN_DIST_M <- 10.0

build_binary_lookup <- function(valid_pairs, radius_m, definition) {
  sub <- valid_pairs[euclid_m <= radius_m & dist_river_m <= radius_m]
  if (definition == "nearest") {
    data.table::setorder(sub, easting, northing, dist_river_m, euclid_m, site_id)
    out <- sub[, .SD[1L], by = .(easting, northing)]
    return(out[, .(easting, northing, treated = as.integer(direction == 1L))])
  }
  agg <- sub[, .(n_up = sum(direction == 1L), n_down = sum(direction == -1L)), by = .(easting, northing)]
  out <- agg[(n_up > 0L & n_down == 0L) | (n_down > 0L & n_up == 0L)]
  out[, .(easting, northing, treated = as.integer(n_up > 0L))]
}

build_idw_lookup <- function(valid_pairs, radius_m) {
  sub <- valid_pairs[euclid_m <= radius_m & dist_river_m <= radius_m]
  sub[, inv_w := 100.0 / pmax(dist_river_m, IDW_MIN_DIST_M)]
  sub[, .(
    w_up = sum(inv_w * (direction == 1L)),
    w_down = sum(inv_w * (direction == -1L))
  ), by = .(easting, northing)]
}

slice_plan <- function() {
  rows <- list()
  if (MODE_FILTER %in% c("all", "nearest")) {
    for (r in BINARY_RADII) rows[[length(rows) + 1L]] <- list(kind = "binary", def = "nearest", rad = r, key = sprintf("nearest_%dm", r))
  }
  if (MODE_FILTER %in% c("all", "exclusive")) {
    for (r in BINARY_RADII) rows[[length(rows) + 1L]] <- list(kind = "binary", def = "exclusive", rad = r, key = sprintf("exclusive_%dm", r))
  }
  if (MODE_FILTER %in% c("all", "idw")) {
    for (r in IDW_RADII) rows[[length(rows) + 1L]] <- list(kind = "idw", def = "idw", rad = r, key = sprintf("idw_%dm", r))
  }
  rows
}

main <- function() {
  t_start <- Sys.time()
  dir.create(RESULTS_DIR, recursive = TRUE, showWarnings = FALSE)
  plan <- slice_plan()

  # Check if all requested slices are already cached
  pending <- Filter(function(s) {
    p <- file.path(RESULTS_DIR, sprintf("idea1_%s_%s.json", MARKET, s$key))
    FORCE || !file.exists(p)
  }, plan)
  if (length(pending) == 0L) {
    cat(sprintf("All %d Idea 1 slices for %s (%s) already cached.\n", length(plan), MARKET, MODE_FILTER))
    return(invisible(NULL))
  }

  cat(sprintf("\n================ IDEA 1: %s (%s, %d pending slices) ================\n",
              toupper(MARKET), MODE_FILTER, length(pending)))
  valid_pairs <- as.data.table(as.data.frame(arrow::read_parquet(SIGNED_CACHE)))
  articles <- build_article_calendar()
  all_coords <- unique(valid_pairs[, .(easting, northing)])

  base_dt <- load_market_transactions(MARKET, coord_table = all_coords, articles = articles)
  across_base <- filter_across_sample(base_dt, MARKET)
  repeat_base <- build_repeat_panel_2014(base_dt, MARKET)
  rm(base_dt, all_coords); gc(FALSE)
  cat(sprintf("Loaded %s across rows / %s repeat rows.\n",
              format(nrow(across_base), big.mark = ","), format(nrow(repeat_base), big.mark = ",")))

  for (s in pending) {
    t_slice <- Sys.time()
    out_path <- file.path(RESULTS_DIR, sprintf("idea1_%s_%s.json", MARKET, s$key))
    cat(sprintf("\n--- %s | %s ---\n", MARKET, s$key))

    if (s$kind == "binary") {
      lu <- build_binary_lookup(valid_pairs, s$rad, s$def)
      def_label <- if (s$def == "nearest") "Nearest overflow along river" else "Exclusive (only upstream vs only downstream)"
      meta <- list(
        idea = "idea1_updown", kind = "binary",
        definition = s$def, definition_label = def_label,
        radius_m = s$rad
      )
      dt_a <- across_base[lu, on = .(easting, northing), nomatch = NULL]
      dt_a[, treated_trend := treated * trend]
      did_a <- fit_binary_fe_grid(dt_a, "across", MARKET, meta, fe_mode = "full")
      es_a <- fit_event_study(dt_a, "across", MARKET, meta)
      rm(dt_a); gc(FALSE)

      dt_w <- repeat_base[lu, on = .(easting, northing), nomatch = NULL]
      dt_w[, treated_trend := treated * trend]
      did_w <- fit_binary_fe_grid(dt_w, "within", MARKET, meta, fe_mode = "full")
      es_w <- fit_event_study(dt_w, "within", MARKET, meta)
      rm(dt_w); gc(FALSE)
    } else {
      lu <- build_idw_lookup(valid_pairs, s$rad)
      meta <- list(
        idea = "idea1_updown", kind = "idw",
        definition = "idw", definition_label = "Inverse river distance sum (100 / r_ij)",
        radius_m = s$rad, idw_floor_m = IDW_MIN_DIST_M
      )
      dt_a <- across_base[lu, on = .(easting, northing), nomatch = NULL]
      dt_a[, `:=`(w_up_trend = w_up * trend, w_down_trend = w_down * trend)]
      did_a <- fit_idw_fe_grid(dt_a, "across", MARKET, meta, fe_mode = "full")
      es_a <- fit_idw_event_study(dt_a, "across", MARKET, meta)
      rm(dt_a); gc(FALSE)

      dt_w <- repeat_base[lu, on = .(easting, northing), nomatch = NULL]
      dt_w[, `:=`(w_up_trend = w_up * trend, w_down_trend = w_down * trend)]
      did_w <- fit_idw_fe_grid(dt_w, "within", MARKET, meta, fe_mode = "full")
      es_w <- fit_idw_event_study(dt_w, "within", MARKET, meta)
      rm(dt_w); gc(FALSE)
    }

    payload <- list(
      did = data.table::rbindlist(list(did_a, did_w), fill = TRUE),
      event_study = data.table::rbindlist(list(es_a, es_w), fill = TRUE)
    )
    tmp_path <- paste0(out_path, ".tmp")
    jsonlite::write_json(payload, tmp_path, digits = NA, na = "null", auto_unbox = TRUE)
    file.rename(tmp_path, out_path)
    cat(sprintf("  Cached %s (%.1f min)\n", basename(out_path),
                as.numeric(Sys.time() - t_slice, units = "mins")))
  }

  cat(sprintf("\nCompleted Idea 1 %s (%s) in %.1f min.\n",
              MARKET, MODE_FILTER, as.numeric(Sys.time() - t_start, units = "mins")))
}

if (sys.nframe() == 0) {
  main()
}
