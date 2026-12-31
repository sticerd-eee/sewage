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
    # - and code checker says that the duplicate links are identical in all attributes, so it doesn't matter
# - throughout the Digimap sequence, we always use BNG as our coordinate system
# - run this code using the Python interpreter downloaded with ArcGIS: e.g. c:\Program Files\ArcGIS\Pro\bin\Python\envs\arcgispro-py3\python.exe
# - software used:
    # - ArcGIS Pro 3.6.0
    # - Python 3.13.7, via the ArcGIS interpreter (path given above)

######################
# please contact me with any issues
# j.mcloughlin1@lse.ac.uk
######################





##=================================================================================================
# Settings
##=================================================================================================

# import modules and libraries 
import os 
import arcpy
import glob

# set paths 
root = r"C:\Users\jpmcl\sewage"
digimap_fol = os.path.join(root, "data", "raw", "travel_time_computation", "digimap_2026")
rami_fol = os.path.join(digimap_fol, "RAMI")
tn_fol = os.path.join(digimap_fol, "transport_network")
int_fol = os.path.join(root, "data", "temp", "combined gpkgs")
os.makedirs(int_fol, exist_ok=True)

# ArcGIS settings
arcpy.env.parallelProcessingFactor = "200%"
arcpy.env.overwriteOutput = True

# get the prefixes of all the tiles covering England and close nearby areas
tile_prefixes = [
    "NT", "NU", "NX", "NY", "NZ", "SD", "SE", "SH", "SJ", "SK", "SN", "SO", "SP", "SS", "ST",
    "SU", "SV", "SW", "SX", "SY", "SZ", "TA", "TF", "TG", "TL", "TM", "TQ", "TR", "TV"
]

# check both sets of tiles before starting either merge.
# to do this, write a function that 
def find_tile_geopackages(folder, tile_type):
    # expected tiles = one for each of the prefixes above
    # then compare with what's present, and raise issues if they're not the same
    expected = {f"{tile_type}_{prefix}" for prefix in tile_prefixes}
    present = {name for name in os.listdir(folder)
               if name.startswith(f"{tile_type}_") and os.path.isdir(os.path.join(folder, name))}
    missing = sorted(expected - present)
    unexpected = sorted(present - expected)
    if missing or unexpected:
        print(f"{tile_type} tile folders: missing={missing}, unexpected={unexpected}")

    # now look within each folder - we expect a gpkg for each folder
    # again raise issues if none or multiple exist

    geopackages = []
    for prefix in tile_prefixes:
        pattern = os.path.join(folder, f"{tile_type}_{prefix}", "*", "*.gpkg")
        matches = sorted(glob.glob(pattern))
        if len(matches) != 1:
            raise ValueError(f"Expected one geopackage for {tile_type}_{prefix}; "
                             f"pattern: {pattern}; matches: {matches}")
        geopackages.append(matches[0])
    # record the geopackages, so we can loop through them below
    return geopackages

# now run the function once for RAMI and once for TN
rami_geopackages = find_tile_geopackages(rami_fol, "RAMI")
tn_geopackages = find_tile_geopackages(tn_fol, "TN")

# now define a function to check that each layer uses British National Grid
def check_BNG(layers):
    for layer in layers:
        spatial_reference = arcpy.Describe(layer).spatialReference
        if spatial_reference.factoryCode != 27700:
            raise ValueError(f"Expected EPSG:27700 for {layer}; found {spatial_reference.name} "
                             f"(EPSG:{spatial_reference.factoryCode})")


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
for gpkg in rami_geopackages:
    layers.append(os.path.join(gpkg, "main.Average And Indicative Speed"))

# check each layer uses BNG
check_BNG(layers)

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
               "endgradeseparation",
               "operationalstate"]

# loop through each tile, find the geopackage, and add the relevant layer into the layers list
for gpkg in tn_geopackages:
    layers.append(os.path.join(gpkg, "main.Road Link"))

# check each layer uses BNG
check_BNG(layers)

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
