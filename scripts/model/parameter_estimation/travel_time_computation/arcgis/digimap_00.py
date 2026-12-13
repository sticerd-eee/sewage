############################
# digimap_00.py #
############################
"""
Description: This script takes the raw RAMI and transport network geopackages from Digimap
for 100 x 100 km tiles over the UK, extracts from each the relevant information for our
network solver, and merges them together into processed RAMI and transport_network geopackages
that both cover the whole of England (and close nearby areas). digimap_01.py reads these merged gpkgs
"""

# NOTES:
# - total runtime c. 60 min
# - tiles overlap very slightly (by about one road edge), but the osids are the same in both tiles, so this doesn't matter
# - we never explicitly set the coordinate system to BNG here, but the Digimap data is in BNG so we don't need to
    # - throughout the sequence, we always use BNG
    # - we can optionally set it with arcpy.env.outputCoordinateSystem = arcpy.SpatialReference(27700)
# - run this code using the Python interpreter downloaded with ArcGIS: e.g. c:\Program Files\ArcGIS\Pro\bin\Python\envs\arcgispro-py3\python.exe

######################
# please contact me with any issues
# j.mcloughlin1@lse.ac.uk
######################





##=================================================================================================
# Settings
##=================================================================================================

# import modules and libraries 
import sys, os 
import arcpy
import pandas as pd 
import glob
import itertools

# set paths 
root = r"C:\Users\jpmcl\OneDrive\Documents\Economics\2026 Summer\Balboni RA\Code\BD WP code\model_local"
digimap_fol = os.path.join(root, "model data", "raw", "travel_time_computation", "digimap_2026")
rami_fol = os.path.join(digimap_fol, "RAMI")
tn_fol = os.path.join(digimap_fol, "transport_network")
int_fol = os.path.join(root, "model data", "temp", "combined gpkgs")

# ArcGIS settings
arcpy.env.parallelProcessingFactor = "200%"
arcpy.env.overwriteOutput = True

# get the prefixes of all the tiles covering England and close nearby areas
tile_prefixes = [
    "NT", "NU", "NX", "NY", "NZ", "SD", "SE", "SH", "SJ", "SK", "SN", "SO", "SP", "SS", "ST",
    "SU", "SV", "SW", "SX", "SY", "SZ", "TA", "TF", "TG", "TL", "TM", "TQ", "TR", "TV"
]


##=================================================================================================
# load and merge the RAMI files
##=================================================================================================

# create a list that will hold each tile's RAMI layer
layers = []

# specify fields to retain: directional weekday speeds for midday and morning, plus speed limits
keep_fields_rami = ["osid",
               "averagespeed_mf12to14indirection_kph",
               "averagespeed_mf12to14againstdirection_kph",
               "averagespeed_mf7to9indirection_kph",
               "averagespeed_mf7to9againstdirection_kph",
               "indicativespeedlimit_kph"]

# loop through each tile, find the geopackage, and add the relevant layer into the layers list
for prefix in tile_prefixes:
    gpkg = glob.glob(os.path.join(rami_fol, f"RAMI_{prefix}", "*", "*.gpkg"))[0]
    layers.append(os.path.join(gpkg, "main.Average And Indicative Speed"))

# prepare the filter to keep only the relevant fields in each layer
# for each field in keep_fields_rami, we specify we want the field in each tile to be mapped to that field in the merged gpkg
field_mappings_rami = arcpy.FieldMappings()
for field in keep_fields_rami:
    fm = arcpy.FieldMap()
    for lyr in layers:
        fm.addInputField(lyr, field)
    field_mappings_rami.addFieldMap(fm)

# merge the layers into a single geopackage, after creating it
out_gpkg = os.path.join(int_fol, "RAMI.gpkg")
arcpy.management.CreateSQLiteDatabase(out_gpkg, "GEOPACKAGE")
arcpy.management.Merge(layers, os.path.join(out_gpkg, "RAMI"), field_mappings_rami)



##=================================================================================================
# load and merge the transport network files
##=================================================================================================

# same procedure as above

# create a list that will hold each tile's TN layer
layers = []

# specify the fields we want
keep_fields_tn = ["osid",
               "geometry_length_m",
               "directionality",
               "routehierarchy",
               "startnode",
               "endnode",
               "startgradeseparation",
               "endgradeseparation"]

# loop through each tile, find the geopackage, and add the relevant layer into the layers list
for prefix in tile_prefixes:
    gpkg = glob.glob(os.path.join(tn_fol, f"TN_{prefix}", "*", "*.gpkg"))[0]
    layers.append(os.path.join(gpkg, "main.Road Link"))

# prepare the filter to keep only the relevant fields in each layer
field_mappings_tn = arcpy.FieldMappings()
for field in keep_fields_tn:
    fm = arcpy.FieldMap()
    for lyr in layers:
        fm.addInputField(lyr, field)
    field_mappings_tn.addFieldMap(fm)

# merge the layers into a single geopackage
out_gpkg = os.path.join(int_fol, "transport_network.gpkg")
arcpy.management.CreateSQLiteDatabase(out_gpkg, "GEOPACKAGE")
arcpy.management.Merge(layers, os.path.join(out_gpkg, "transport_network"), field_mappings_tn)
