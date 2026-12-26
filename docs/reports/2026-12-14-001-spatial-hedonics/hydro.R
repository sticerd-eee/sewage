source(here::here("docs","reports","2026-12-14-001-spatial-hedonics","common.R"))
suppressPackageStartupMessages(library(sf))
coords <- as.data.table(read_parquet(file.path(root,"cache","coords.parquet")))
pts <- st_geometry(st_as_sf(coords,coords=c("easting","northing"),crs=27700))
nearest <- function(features) {
  stopifnot(st_crs(features)==st_crs(pts))
  ind <- st_nearest_feature(pts,features)
  as.numeric(st_distance(pts,features[ind],by_element=TRUE))
}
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
stopifnot(coast_err<1e-5)
w <- fread(here("data","raw","wastewater_catchments","catchment_areas_release","waterbase_consolidated.csv"))[year==2018 & uwwState=="active" & is.finite(uwwLongitude)&is.finite(uwwLatitude)]
print(nrow(w))
coords[,plant:=nearest(st_geometry(st_transform(st_as_sf(w,coords=c("uwwLongitude","uwwLatitude"),crs=4326),27700)))]
print(summary(coords))
write_parquet(coords,file.path(root,"cache","hydro.parquet"))
