# Run from the project root with Rscript tests/test_lexis_nexis_districts.R.
# Every district, place and article here is synthetic.
source(
  here::here("scripts", "R", "04_feature_engineering", "match_lexis_nexis_articles_to_districts.R"),
  local = TRUE
)
suppressPackageStartupMessages(library(dplyr))
suppressPackageStartupMessages(library(sf))

# Two English districts side by side and a Welsh one below the first
############################################################

square <- function(x, y) {
  sprintf("POLYGON ((%1$d %2$d,%3$d %2$d,%3$d %4$d,%1$d %4$d,%1$d %2$d))", x, y, x + 100L, y + 100L)
}
districts <- st_as_sf(
  tibble(LAD25CD = c("E01", "E02", "W01"), wkt = square(c(0L, 100L, 0L), c(0L, 0L, -100L))),
  wkt = "wkt", crs = 27700
)
# The beaches lie 2,000 m and 2,001 m north of the second district. Two rivers are named
# by their shares in the two English districts, and the Dee runs 96% in Wales.
geoms <- st_as_sf(tribble(
  ~entity_id,   ~source, ~wkt,
  "centre",     "gaz",   "POINT (50 50)",
  "welsh",      "gaz",   "POINT (50 -50)",
  "beach_2000", "gaz",   "POINT (150 2100)",
  "beach_2001", "gaz",   "POINT (150 2101)",
  "river_95_5", "wfd",   "LINESTRING (5 50,105 50)",
  "river_96_4", "wfd",   "LINESTRING (4 50,104 50)",
  "river_bank", "wfd",   "LINESTRING (90 50,100 50)",
  "river_dee",  "wfd",   "LINESTRING (50 -96,50 4)",
  "park",       "gaz",   square(0L, 0L)
), wkt = "wkt", crs = 27700)

# One article per rule
############################################################

cases <- tribble(
  ~article_id,              ~canonical_name, ~type,             ~place_level, ~entity_id,
  "london_and_westminster", "London",        "settlement",      "city",       "centre",
  "london_and_westminster", "Westminster",   "settlement",      "city",       "centre",
  "london_only",            "London",        "settlement",      "city",       "centre",
  "borough",                "Borough",       "local_authority", "Borough",    "centre",
  "county",                 "County",        "local_authority", "county",     "centre",
  "region",                 "Region",        "region",          "region",     "centre",
  "wales",                  "Town",          "settlement",      "town",       "welsh",
  "snap_at_limit",          "Beach",         "beach",           "beach",      "beach_2000",
  "snap_beyond_limit",      "Beach",         "beach",           "beach",      "beach_2001",
  "river_five_percent",     "River",         "water_body",      "river",      "river_95_5",
  "river_four_percent",     "River",         "water_body",      "river",      "river_96_4",
  "river_touching",         "River",         "water_body",      "river",      "river_bank",
  "river_mostly_welsh",     "River",         "water_body",      "river",      "river_dee",
  "river_without_wfd",      "River",         "water_body",      "river",      "centre",
  "bay_without_wfd",        "Bay",           "water_body",      "bay",        "centre",
  "area_touching",          "Park",          "landmark",        "park",       "park",
  "not_event_location",     "Town",          "settlement",      "town",       "centre",
  "outside_england",        "Town",          "settlement",      "town",       "centre",
  "national_park",          "Park",          "landmark",        "national_park", "centre",
  "island",                 "Island",        "local_authority", "island",     "centre",
  "county_council",         "Council",       "local_authority", "county council", "centre",
  "beck_without_wfd",       "Beck",          "landmark",        "beck",       "centre"
) |>
  mutate(
    mention_id = as.character(row_number()),
    event_location_acceptance = if_else(
      article_id == "not_event_location", "ineligible", "accepted"
    ),
    event_locality_scope = if_else(article_id == "outside_england", "outside_england", "england")
  )
links <- select(cases, mention_id, entity_id)
mentions <- select(cases, -entity_id)
out <- assign_article_districts(mentions, links, geoms, districts)
evidence <- setNames(out$evidence, paste(out$article_id, out$LAD25CD))
stopifnot(
  identical(names(evidence), c(
    "area_touching E01", "bay_without_wfd E01", "borough E01", "island E01", "london_and_westminster E01",
    "river_five_percent E01", "river_five_percent E02", "river_four_percent E01",
    "river_touching E01", "snap_at_limit E02"
  )),
  identical(evidence[["london_and_westminster E01"]]$mention_id, "2"),
  isTRUE(all.equal(evidence[["river_five_percent E02"]]$share, 0.05)),
  identical(evidence[["river_touching E01"]]$share, 1),
  identical(evidence[["area_touching E01"]]$share, 1),
  identical(evidence[["snap_at_limit E02"]]$method, "snap")
)

# The written file names the location export it was built from
############################################################

root <- tempfile("district-fixture-")
dir.create(root)
st_write(districts, file.path(root, "districts.gpkg"), quiet = TRUE)
arrow::write_parquet(mentions, file.path(root, "mention_decisions.parquet"))
arrow::write_parquet(links, file.path(root, "reference_links.parquet"))
st_write(geoms, file.path(root, "reference_places.gpkg"), layer = "features", quiet = TRUE)
write_json_file(list(run_id = "fixture"), file.path(root, "run_info.json"))
main(c(
  paste0("--export-dir=", root), paste0("--districts=", file.path(root, "districts.gpkg")),
  paste0("--output=", file.path(root, "pairs.parquet"))
))
written <- arrow::read_parquet(file.path(root, "pairs.parquet"), as_data_frame = FALSE)
stopifnot(
  jsonlite::fromJSON(written$metadata$location_export)$run_id == "fixture",
  written$metadata$district_boundaries == "districts.gpkg",
  identical(as.data.frame(written)$article_id, out$article_id),
  identical(as.data.frame(written)$evidence[[1]], out$evidence[[1]])
)
empty <- file.path(root, "empty.parquet")
arrow::write_parquet(mutate(mentions, event_location_acceptance = "ineligible"),
                     file.path(root, "mention_decisions.parquet"))
main(c(paste0("--export-dir=", root), paste0("--districts=", file.path(root, "districts.gpkg")),
       paste0("--output=", empty)))
stopifnot(arrow::read_parquet(empty, as_data_frame = FALSE)$schema$Equals(written$schema))

# An overflow takes the nearest UK district within 2 km, English or not
############################################################

maps <- new.env()
source(
  here::here("scripts", "R", "09_analysis", "01_descriptive", "lexis_nexis_district_maps.R"),
  local = maps
)
sites <- st_as_sf(
  tibble(x = c(50, 50, -2000, -2001), y = c(50, -50, 50, 50)), coords = c("x", "y"), crs = 27700
)
stopifnot(identical(maps$nearest_district(sites, districts), c("E01", "W01", "E01", NA)))
stopifnot(is.na(maps$district_correlation(rep(0, 5), 1:5, c(2, 5, 1, 4, 3))),
          is.na(maps$district_correlation(1:5, c(2, 5, 1, 4, 3), 1:5)))
# A measured zero, a district with no overflow, and one with only missing reports.
measures <- maps$district_spill_measures(tibble(
  overflows = c(2L, NA, 1L), with_data = c(1L, NA, 0L), spills = c(0, NA, NA)
))
stopifnot(identical(measures$spills, c(0, 0, NA_real_)),
          identical(measures$spills_per_overflow, c(0, NA_real_, NA_real_)))

# Build the legend with positive spills and only one grey class.
suppressPackageStartupMessages(library(ggplot2))
suppressPackageStartupMessages(library(ggmapinset))
map <- mutate(districts, LAD25CD = c("E0901", "E02", "E03"), spills = c(10, 20, NA))
grDevices::pdf(NULL)
stopifnot(inherits(ggplotGrob(maps$plot_spill_map(map, maps$london_inset(map), "serif")), "gtable"))
invisible(grDevices::dev.off())
cat("District assignment checks passed.\n")
