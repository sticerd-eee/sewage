# ==============================================================================
# Build Cached Spatial Lookup Parquets (Gitignored under cache/)
# ==============================================================================
#
# Builds two lightweight coordinate-level spatial lookups used by Idea 1 and
# Idea 2 so regression reruns skip snapping & river routing completely:
#   1. cache/signed_inland_pairs.parquet
#      Valid inland-river signed (site_id, easting, northing) pairs <= 1 km
#      (lateral <= 250m, 0 < dist_river_m <= 1000m, strictly inland path).
#   2. cache/coord_river_cso_dist.parquet
#      Every unique 2014-2024/2023 coordinate with river_dist_m (inlandRiver)
#      and cso_dist_m (from coordinate_nearest_site_group_long_run.parquet).
#
# Usage: Rscript build_spatial_caches.R [--force]
# ==============================================================================

suppressPackageStartupMessages({
  library(arrow)
  library(data.table)
  library(dplyr)
  library(here)
  library(igraph)
  library(sf)
})

REPORT_DIR <- here::here("docs", "reports", "2026-12-09-001-public-attention-updown-river")
source(file.path(REPORT_DIR, "common_utils.R"), local = TRUE)
source(here::here("scripts", "R", "utils", "site_group_utils.R"), local = TRUE)

FORCE <- "--force" %in% commandArgs(trailingOnly = TRUE)
dir.create(CACHE_DIR, recursive = TRUE, showWarnings = FALSE)

SIGNED_CACHE <- file.path(CACHE_DIR, "signed_inland_pairs.parquet")
RIVER_CACHE <- file.path(CACHE_DIR, "coord_river_cso_dist.parquet")

LATERAL_CAP <- 250.0
MAX_RADIUS <- 1000L

cat("Loading OS Open Rivers shapefile...\n")
rivers <- sf::st_zm(sf::st_read(COMMON_CONFIG$rivers_shp, quiet = TRUE), drop = TRUE, what = "ZM")
rivers$edge_len_m <- as.numeric(sf::st_length(rivers))
stopifnot(all(sf::st_geometry_type(rivers) == "LINESTRING"))

# ------------------------------------------------------------------------------
# 1. Signed Inland Pairs Cache (Idea 1)
# ------------------------------------------------------------------------------
if (!FORCE && file.exists(SIGNED_CACHE)) {
  cat("Skipping signed_inland_pairs.parquet (already cached; pass --force to rebuild).\n")
} else {
  t0 <- Sys.time()
  cat("\nBuilding cache/signed_inland_pairs.parquet...\n")
  nodes <- unique(c(rivers$startNode, rivers$endNode))
  src <- match(rivers$startNode, nodes)
  dst <- match(rivers$endNode, nodes)

  g_all <- igraph::make_graph(as.integer(rbind(src, dst)), n = length(nodes), directed = TRUE)
  igraph::E(g_all)$weight <- rivers$edge_len_m
  inl_idx <- which(rivers$form == "inlandRiver")
  g_inl <- igraph::make_graph(as.integer(rbind(src[inl_idx], dst[inl_idx])), n = length(nodes), directed = TRUE)
  igraph::E(g_inl)$weight <- rivers$edge_len_m[inl_idx]

  sites <- as.data.table(read_site_group_projection(
    here::here("data", "processed", "spills", "matched_events", "site_group_crosswalk.parquet"),
    years = 2021:2024
  ))
  sites <- sites[is.finite(easting) & is.finite(northing),
                 .(site_id = as.integer(site_id), s_e = as.numeric(easting), s_n = as.numeric(northing))]

  s_sf <- sf::st_as_sf(sites, coords = c("s_e", "s_n"), crs = 27700, remove = FALSE)
  s_eidx <- sf::st_nearest_feature(s_sf, rivers)
  sites[, `:=`(
    s_edge = s_eidx, s_form = rivers$form[s_eidx],
    s_src = src[s_eidx], s_dst = dst[s_eidx],
    s_len = rivers$edge_len_m[s_eidx],
    s_lat = as.numeric(sf::st_distance(s_sf, rivers[s_eidx, ], by_element = TRUE))
  )]
  sites <- sites[s_form == "inlandRiver" & s_lat <= LATERAL_CAP]
  s_sf_keep <- sf::st_as_sf(sites, coords = c("s_e", "s_n"), crs = 27700, remove = FALSE)
  sites[, s_off := sf::st_line_project(sf::st_geometry(rivers)[s_edge], sf::st_geometry(s_sf_keep))]

  lu <- as.data.table(as.data.frame(arrow::read_parquet(
    COMMON_CONFIG$nearest_site_path,
    col_select = c("easting", "northing", "distance_m")
  )))
  coords <- unique(lu[!is.na(distance_m) & distance_m <= MAX_RADIUS,
                      .(easting = as.integer(easting), northing = as.integer(northing))])
  coords[, coord_id := .I]

  h_sf <- sf::st_as_sf(coords, coords = c("easting", "northing"), crs = 27700, remove = FALSE)
  h_eidx <- sf::st_nearest_feature(h_sf, rivers)
  coords[, `:=`(
    h_edge = h_eidx, h_form = rivers$form[h_eidx],
    h_src = src[h_eidx], h_dst = dst[h_eidx],
    h_len = rivers$edge_len_m[h_eidx],
    h_lat = as.numeric(sf::st_distance(h_sf, rivers[h_eidx, ], by_element = TRUE))
  )]
  coords <- coords[h_form == "inlandRiver" & h_lat <= LATERAL_CAP]
  h_sf_keep <- sf::st_as_sf(coords, coords = c("easting", "northing"), crs = 27700, remove = FALSE)
  coords[, h_off := sf::st_line_project(sf::st_geometry(rivers)[h_edge], sf::st_geometry(h_sf_keep))]

  nb <- sf::st_is_within_distance(s_sf_keep, h_sf_keep, dist = MAX_RADIUS)
  lens <- lengths(nb)
  pairs <- data.table::data.table(
    s_row = rep(seq_len(nrow(sites)), times = lens),
    h_row = unlist(nb, use.names = FALSE)
  )
  pairs[, `:=`(
    site_id = sites$site_id[s_row],
    easting = coords$easting[h_row],
    northing = coords$northing[h_row],
    euclid_m = sqrt((sites$s_e[s_row] - coords$easting[h_row])^2 +
                    (sites$s_n[s_row] - coords$northing[h_row])^2),
    s_edge = sites$s_edge[s_row], s_src = sites$s_src[s_row], s_dst = sites$s_dst[s_row],
    s_len = sites$s_len[s_row], s_off = sites$s_off[s_row],
    h_edge = coords$h_edge[h_row], h_src = coords$h_src[h_row], h_dst = coords$h_dst[h_row],
    h_len = coords$h_len[h_row], h_off = coords$h_off[h_row]
  )]

  pairs[, same_edge := (s_edge == h_edge)]
  pairs[, `:=`(signed_dist_m = NA_real_, path_ok = TRUE)]
  pairs[same_edge == TRUE, signed_dist_m := h_off - s_off]

  diff_idx <- which(!pairs$same_edge)
  diff_dt <- pairs[diff_idx, .(orig_idx = diff_idx, s_src, s_dst, s_len, s_off, h_src, h_dst, h_len, h_off)]
  groups <- split(diff_dt, by = c("s_src", "s_dst"), keep.by = TRUE)

  routed <- lapply(groups, function(dt) {
    sv_dst <- dt$s_dst[1L]; sv_src <- dt$s_src[1L]
    u_hsrc <- unique(dt$h_src); u_hdst <- unique(dt$h_dst)
    dd_all <- as.numeric(igraph::distances(g_all, v = sv_dst, to = u_hsrc, mode = "out"))
    dd_inl <- as.numeric(igraph::distances(g_inl, v = sv_dst, to = u_hsrc, mode = "out"))
    du_all <- as.numeric(igraph::distances(g_all, v = sv_src, to = u_hdst, mode = "in"))
    du_inl <- as.numeric(igraph::distances(g_inl, v = sv_src, to = u_hdst, mode = "in"))
    i_src <- match(dt$h_src, u_hsrc); i_dst <- match(dt$h_dst, u_hdst)

    d_down <- (dt$s_len - dt$s_off) + dd_all[i_src] + dt$h_off
    d_down_inl <- (dt$s_len - dt$s_off) + dd_inl[i_src] + dt$h_off
    d_up <- dt$s_off + du_all[i_dst] + (dt$h_len - dt$h_off)
    d_up_inl <- dt$s_off + du_inl[i_dst] + (dt$h_len - dt$h_off)

    use_down <- is.finite(d_down) & (!is.finite(d_up) | d_down <= d_up)
    use_up <- !use_down & is.finite(d_up)

    sdist <- rep(NA_real_, nrow(dt))
    pok <- rep(TRUE, nrow(dt))
    sdist[use_down] <- d_down[use_down]
    pok[use_down] <- abs(d_down_inl[use_down] - d_down[use_down]) < 1e-4
    sdist[use_up] <- -d_up[use_up]
    pok[use_up] <- abs(d_up_inl[use_up] - d_up[use_up]) < 1e-4
    data.table::data.table(orig_idx = dt$orig_idx, signed_dist_m = sdist, path_ok = pok)
  })
  routed_dt <- data.table::rbindlist(routed)
  pairs[routed_dt$orig_idx, `:=`(signed_dist_m = routed_dt$signed_dist_m, path_ok = routed_dt$path_ok)]

  valid <- pairs[
    path_ok == TRUE & !is.na(signed_dist_m) & abs(signed_dist_m) > 0 & abs(signed_dist_m) <= MAX_RADIUS,
    .(
      site_id = as.integer(site_id),
      easting = as.integer(easting),
      northing = as.integer(northing),
      euclid_m = as.numeric(euclid_m),
      signed_dist_m = as.numeric(signed_dist_m),
      dist_river_m = as.numeric(abs(signed_dist_m)),
      direction = ifelse(signed_dist_m > 0, 1L, -1L)
    )
  ]

  cat("  dist_river_m quantiles:\n")
  print(stats::quantile(valid$dist_river_m, c(0, 0.001, 0.01, 0.05, 0.25, 0.5, 0.75, 1)))
  cat(sprintf("  Pairs <=50m: %s | <=100m: %s | <=250m: %s | <=500m: %s | <=1000m: %s\n",
              format(sum(valid$euclid_m <= 50 & valid$dist_river_m <= 50), big.mark = ","),
              format(sum(valid$euclid_m <= 100 & valid$dist_river_m <= 100), big.mark = ","),
              format(sum(valid$euclid_m <= 250 & valid$dist_river_m <= 250), big.mark = ","),
              format(sum(valid$euclid_m <= 500 & valid$dist_river_m <= 500), big.mark = ","),
              format(nrow(valid), big.mark = ",")))

  arrow::write_parquet(valid, SIGNED_CACHE)
  cat(sprintf("  Wrote %s (%s rows) in %.1fs\n", SIGNED_CACHE, format(nrow(valid), big.mark = ","),
              as.numeric(Sys.time() - t0, units = "secs")))
  rm(g_all, g_inl, sites, coords, pairs, diff_dt, groups, routed, routed_dt, valid); gc()
}

# ------------------------------------------------------------------------------
# 2. Coordinate River & CSO Distance Cache (Idea 2)
# ------------------------------------------------------------------------------
if (!FORCE && file.exists(RIVER_CACHE)) {
  cat("Skipping coord_river_cso_dist.parquet (already cached; pass --force to rebuild).\n")
} else {
  t0 <- Sys.time()
  cat("\nBuilding cache/coord_river_cso_dist.parquet...\n")
  cso_lu <- as.data.table(as.data.frame(arrow::read_parquet(
    COMMON_CONFIG$nearest_site_path,
    col_select = c("easting", "northing", "distance_m")
  )))
  cso_lu[, `:=`(easting = as.integer(easting), northing = as.integer(northing),
                cso_dist_m = as.numeric(distance_m))]
  cso_lu[, distance_m := NULL]
  stopifnot(!anyDuplicated(cso_lu, by = c("easting", "northing")))

  rivers_inl <- rivers[rivers$form == "inlandRiver", ]
  n <- nrow(cso_lu)
  chunk_size <- 200000L
  river_dist <- numeric(n)
  for (start in seq(1L, n, by = chunk_size)) {
    end <- min(n, start + chunk_size - 1L)
    pts <- sf::st_as_sf(cso_lu[start:end], coords = c("easting", "northing"), crs = 27700)
    idx <- sf::st_nearest_feature(pts, rivers_inl)
    river_dist[start:end] <- as.numeric(sf::st_distance(pts, rivers_inl[idx, ], by_element = TRUE))
  }
  cso_lu[, river_dist_m := river_dist]
  stopifnot(!anyNA(cso_lu$river_dist_m), !anyNA(cso_lu$cso_dist_m))

  arrow::write_parquet(cso_lu, RIVER_CACHE)
  cat(sprintf("  Wrote %s (%s rows) in %.1fs\n", RIVER_CACHE, format(nrow(cso_lu), big.mark = ","),
              as.numeric(Sys.time() - t0, units = "secs")))
}
