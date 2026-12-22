# Recompute distances from the original maps, including transactions without exposure.
source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
suppressPackageStartupMessages(library(sf))
coords <- unique(many(lapply(markets,function(m) {
  readRDS(cache(m))[,.(easting,northing)]
})))
stopifnot(all(complete.cases(coords)))
pts <- st_geometry(st_as_sf(coords,coords=c("easting","northing"),crs=27700))
nearest <- function(features) {
  stopifnot(st_crs(features)==st_crs(pts))
  ind <- st_nearest_feature(pts,features)
  as.numeric(st_distance(pts,features[ind],by_element=TRUE))
}
r <- st_read(here("data","raw","rivers","OSRivers_shapefile","WatercourseLink.shp"),quiet=TRUE)
riv <- st_zm(st_geometry(r)[r$form=="inlandRiver"])
coords[,river_june:=nearest(riv)]
rm(r,riv)
r <- st_read(here("data","raw","rivers","oprvrs_essh_gb","data","WatercourseLink.shp"),quiet=TRUE)
riv <- st_zm(st_geometry(r)[r$form=="inlandRiver"])
coords[,river:=nearest(riv)]
cat(nrow(coords), "locations. River complete\n")
# Break the dissolved boundary into overlapping line segments with at most
# 101 vertices, preserving every edge without connecting separate islands.
countries <- st_read(here("data","raw","shapefiles","UK_Nations","CTRY_DEC_2024_UK_BGC.shp"),quiet=TRUE)
gb <- st_geometry(countries)[countries$CTRY24NM%in%c("Scotland","England","Wales")]
stopifnot(length(gb)==3)
seaside <- st_boundary(st_union(st_transform(gb,27700)))
parts <- st_cast(seaside,"LINESTRING")
pieces <- unlist(lapply(parts,function(p) {
  lapply(seq(1,nrow(p)-1,by=100),function(j) st_linestring(unclass(p)[j:min(j+100,nrow(p)),]))
}),recursive=FALSE)
tide <- st_sfc(pieces,crs=27700)
stopifnot(abs(sum(as.numeric(st_length(tide)))-as.numeric(st_length(seaside)))<1e-4)
coords[,coast:=nearest(tide)]
audit_indices <- unique(round(seq(1,nrow(coords),length.out=100)))
coast_err <- max(abs(as.numeric(st_distance(pts[audit_indices],seaside))-coords$coast[audit_indices]))
stopifnot(max(coast_err)<1e-5,all(is.finite(coords$river)),all(is.finite(coords$coast)))
saveRDS(coords,cache("spatial_geo"),compress=FALSE)
prior_cache <- here("docs","reports","2026-12-09-001-public-attention-updown-river","cache","coord_river_cso_dist.parquet")
if(file.exists(prior_cache)) {
  prior <- as.data.table(read_parquet(prior_cache))
  coords[prior,on=.(easting,northing),prior:=i.river_dist_m]
} else coords[,prior:=NA_real_]
output(coords[,.(coordinates=.N,river_features=length(riv),prior_available=sum(!is.na(prior)),
                   prior_differences=sum(abs(river-prior)>1e-5,na.rm=TRUE),
                   june_october_differences=sum(abs(river-river_june)>1e-5),
                   june_october_gt50=sum(abs(river-river_june)>50),
                   june_october_max_m=max(abs(river-river_june)),
                   coast_checks=length(audit_indices),max_coast_error_m=coast_err)],"spatial_geometry")
