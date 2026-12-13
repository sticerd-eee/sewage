##########################################################
# r5r_run.r
##########################################################

# DESCRIPTION: this file does the calculation of centroid-to-centroid travel times
# on public transport, using the r5r package, and the data prepared in r5r_prep.r
# as well as other sources of data

# NOTES:
    # - need to outline the data sources!
    # - need to also clean up the data
    # - collect up the notes from the temporary section below
    # - check the parameter settings for the travel time computation are what we want (nothing stupid)
        # - e.g. max number of transfers



##########################################################
# SETUP
##########################################################

# set WD
root <- "C:/Users/jpmcl/OneDrive/Documents/Economics/2026 Summer/Balboni RA/Code/BD WP code/model_local/model data"
input <- file.path(root, "processed/r5r")

# allocate memory
options(java.parameters = "-Xmx24G")  # allocate 24GB

# load in relevant packages
library(r5r)
library(sf)

# check Java version and memory setting
r5r_sitrep()


##########################################################
# BUILD NETWORK
##########################################################

# build network
# r5r_network <- build_network(data_path = input, verbose = TRUE)


##########################################################
# CALCULATE TIMES
##########################################################


# load in the MSOA centroids

# note that r5r requires coordinate information in WGS84 form (crs = 4326)
# we therefore have to convert the easting/northing BNG coordinates to lat/lon (WGS) first

# read in data
centroids_old <- read.csv("C:/Users/jpmcl/OneDrive/Documents/Economics/2026 Summer/Balboni RA/Code/BD WP code/model_local/model data/raw/model_estimation/PW_centroids_MSOA_2011.csv")
# convert to an sf object, specifying BNG (EPSG: 27700)
sf_bng <- st_as_sf(centroids_old, coords = c("x", "y"), crs = 27700)
# convert to WGS and extract coordinates
sf_latlon <- st_transform(sf_bng, crs = 4326)
coords_latlon <- st_coordinates(sf_latlon)
# extract coordinates and append them to the original centroids
centroids <- cbind(centroids_old, lon = coords_latlon[, "X"], lat = coords_latlon[, "Y"])
names(centroids)[names(centroids) == "MSOA11CD"] <- "id"



# solve for the travel time matrix



##########################################################
# EXPORT DATA
##########################################################


# to be done




###########################################################
###########################################################
###########################################################
###########################################################
# TEMPORARY VERSION
###########################################################
###########################################################
###########################################################
###########################################################

# notes:
# times and routes look pretty good on google maps
# can get routing map too - see the help website
# need to check each time that travel times have been created for all pairs!
# we do the calculation at times such that the person arrives at the destination for 9am

# Qs:
# what to do about duplicate IDs? (used for e.g. a bus route and a train route). is this even a problem



####################
# BUILD THE NETWORK
####################

# temporary build
r5r_network_temp <- build_network(data_path = file.path(input, "clipped_data"), verbose = TRUE)


####################
# CALCULATE TIMES
####################

# load in the points

# convert MSOA centroids to lat/lon
# note that r5r requires coordinate information in WGS84 form (crs = 4326)
# we therefore have to convert our coordinates to that first

# read in data
centroids_old <- read.csv("C:/Users/jpmcl/OneDrive/Documents/Economics/2026 Summer/Balboni RA/Code/BD WP code/model_local/model data/raw/model_estimation/PW_centroids_MSOA_2011.csv")
# convert to an sf object, specifying BNG (EPSG: 27700)
sf_bng <- st_as_sf(centroids_old, coords = c("x", "y"), crs = 27700)
# convert to WGS and extract coordinates
sf_latlon <- st_transform(sf_bng, crs = 4326)
coords_latlon <- st_coordinates(sf_latlon)
# extract coordinates and append them to the original centroids
centroids <- cbind(centroids_old, lon = coords_latlon[, "X"], lat = coords_latlon[, "Y"])
names(centroids)[names(centroids) == "MSOA11CD"] <- "id"

# now crop to those within the extent cut out in r5r_prep
centroids_temp <- centroids[which(centroids$lat > 51.45 & centroids$lat < 51.5 & centroids$lon > -0.25 & centroids$lon < -0.2), ]




# solve for the travel time matrix

arrival_datetime <- as.POSIXct("16-11-2026 09:00:00", format = "%d-%m-%Y %H:%M:%S")
# this just needs to be some date the GTFS feeds cover
# they are intended to cover the next few weeks at least, so pick one next week (relative to when they were downloaded)

ttm_temp <- arrival_travel_time_matrix(
  r5r_network_temp,
  origins = centroids_temp,
  destinations = centroids_temp,
  mode = c("WALK", "TRANSIT"),
  arrival_datetime = arrival_datetime
)
# ! Less than 20% of the transit services in the GTFS are running on the selected departure date.
# this is presumably fine though - GTFS has lots of services over lots of days I think
    # availability <- check_transit_availability(
    #   r5r_network_temp,
    #   start_date = "2026-11-01",
    #   end_date = "2026-12-15"
    # )
    # print(availability)
    # plot(
    #   availability$date,
    #   availability$pct_active,
    #   type = "l",
    #   xlab = "Date",
    #   ylab = "Proportion of services active"
    # )


# check the routes taken:
library(gtfstools)
library(data.table)
tfl  <- read_gtfs(file.path(input, "tfl_timetable_GTFS.zip"))
rail <- read_gtfs(file.path(input, "rail_timetable_GTFS.zip"))
bus <- read_gtfs(file.path(input, "itm_all_gtfs.zip"))

route_info <- rbind(tfl$routes, bus$routes, rail$routes, fill = TRUE)[
  , .(route_id, route_short_name, route_long_name, route_type, agency_id)]

route_info[route_id %in% c("11645955", "14799196")]
# these represent certain buses - the code says which



# export the travel time matrix
temp_output_dir <- file.path(root, "processed", "travel times", "r5r MSOA times")

write.csv(
  as.data.frame(ttm_temp)[, c("from_id", "to_id", "total_time")],
  file = file.path(temp_output_dir, "r5r_travel_time_temp.csv"),
  row.names = FALSE
)
