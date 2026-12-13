##########################################################
# r5r_prep.r
##########################################################

# DESCRIPTION: this file prepares the required data for the public transit shortest-time
# calculation required for the estimation of the gravity equations for commuting
# and trade. To do these calculations we use the r5r package

# NOTES:
    # - using r5r requires two things:
        # - a .pbf file 
    # - Java and rJavaEnv needs to be installed to run this: r5r is a Java wrapper
        # - to do this, run the following:
            # # install {rJavaEnv} from CRAN
            # install.packages("rJavaEnv")

            # ## if this is the first time you use {rJavaEnv}, you might need to run this code
            # ## below to consent the installation of Java.
            # # rJavaEnv::rje_consent(provided = TRUE)

            # # install Java 21
            # rJavaEnv::java_quick_install(version = 21)

            # # check if Java was successfully installed
            # rJavaEnv::java_check_version_rjava()
    # - do we need to also use the Java installer from r5r documentation?
    # - atoc2gtfs gives lots of notes, unclear what they mean. Need to work this out
    # - tfl conversion also gives lots of errors - go through to work out what they mean
    # - must reorganise the directory for the data here


##########################################################
# SETUP
##########################################################

# set WD
root <- "C:/Users/jpmcl/OneDrive/Documents/Economics/2026 Summer/Balboni RA/Code/BD WP code/model_local/model data"
input <- file.path(root, "processed/r5r")

# load in relevant packages
library(UK2GTFS)
library(gtfstools)
library(sf)

# set NRDP details (for the National Rail computation)
# contact j.mcloughlin1@lse.ac.uk for username and password



##########################################################
# PBF PROCESSING
##########################################################

# r5r requires an OSM network in .pbf format in the folder we use when we call travel_time_matrix()
# we have this in the raw folder - copy it over to the processed folder
file.copy(file.path(root, "raw/travel_time_computation/r5r/united-kingdom-261111.osm.pbf"),
          file.path(input, "united-kingdom-261111.osm.pbf"), overwrite = TRUE)





##########################################################
# GTFS CONVERSION
##########################################################

# r5r requires timetable data for each public transport mode, in GTFS.zip form
# the Bus Open Data Portal provides them in this form
# National Rail and TfL don't: we have to manually convert them
# to do this, we use the UK2GTFS package, which is designed for this purpose

################
# NATIONAL RAIL
################

# first we need to download the UK National Rail timetabling data in its raw form
# to do this, we need an account on the National Rail Data Portal (NRDP)
# this can be easily done - my account details are loaded in above
nrdp_rawfile <- file.path(root, "raw/travel_time_computation/r5r/rail_timetable.zip")
nrdp_timetable(destfile = nrdp_rawfile,
               url = "https://opendata.nationalrail.co.uk/api/staticfeeds/3.0/timetable")


# now convert it to GTFS, and write it to the input folder
rail_gtfs <- atoc2gtfs(path_in = nrdp_rawfile, ncores = 4)
rail_gtfs <- gtfs_clean(rail_gtfs)
gtfs_write(rail_gtfs, folder = input, name = "rail_timetable_GTFS")


################
# TFL
################

# convert the TfL file (already downloaded) to GTFS
tfl_rawfile = file.path(root, "raw/travel_time_computation/r5r/LULDLRTRAMRIVERCABLE FULL 09112026.zip")
tfl_gtfs <- transxchange2gtfs(path_in = tfl_rawfile, ncores = 4)
tfl_gtfs <- gtfs_clean(tfl_gtfs)
gtfs_write(tfl_gtfs, folder = input, name = "tfl_timetable_GTFS")


################
# BUSES
################

# this is already in the appropriate form - copy it over to the processed folder
file.copy(file.path(root, "raw/travel_time_computation/r5r/itm_all_gtfs.zip"),
          file.path(input, "itm_all_gtfs.zip"), overwrite = TRUE)






##########################################################
# GTFS VALIDATION
##########################################################

# we can validate the construction of the GTFS data, using the gtfstools package
# in particular we use the validate_gtfs function

# set a directory for the output, and validator
output_path <- tempfile("validation_result")
validator_path <- download_validator(tempdir())

# validate each gtfs
# first tfl
validate_gtfs(file.path(input, "tfl_timetable_GTFS.zip"), output_path, validator_path)
    # no errors, c. 6000 warnings

# now national rail
validate_gtfs(file.path(input, "rail_timetable_GTFS.zip"), output_path, validator_path)
    # loads of errors (but things in the r5r_run test still seem to work fine - investigate this)

# now buses
validate_gtfs(file.path(input, "itm_all_gtfs.zip"), output_path, validator_path)
    # no errors, c. 39000 warnings



##########################################################
# CLIP (TEMPORARY)
##########################################################

# use gtfstools to clip each GTFS to central London, for testing
# we then export the clipped versions to the clipped_data subfolder within r5r

area <- st_as_sfc(st_bbox(c(xmin = -0.25, ymin = 51.45, xmax = -0.2, ymax = 51.50), crs = 4326))
for (f in list.files(input, pattern = "\\.zip$", full.names = TRUE)) {
  message("Reading: ", basename(f))
  gtfs <- filter_by_spatial_extent(read_gtfs(f), area)
  write_gtfs(gtfs, file.path(input, "clipped_data", basename(f)))
  rm(gtfs)
  gc()
}

# also export the pbf to clipped_data
file.copy(file.path(root, "raw/travel_time_computation/r5r/united-kingdom-261111.osm.pbf"),
          file.path(input, "clipped_data/united-kingdom-261111.osm.pbf"), overwrite = TRUE)
