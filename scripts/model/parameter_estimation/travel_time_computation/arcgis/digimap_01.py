############################
# digimap_01.py #
############################
"""
Description: This script prepares the data inputs for bilateral transport costs between MSOAs in England. It 
uses the merged Digimap inputs, removing restricted access roads and retaining the largest connected component, then
joins directional speeds, calculates link travel times, and adds one-way restriction flags.
It then prepares MSOA, ITL1 and NUTS2 points, and exports their straight-line distances.
Finally it gives instructions to manually create the network for digimap_02.py in ArcGIS
This must be done manually due to significant bugs when automating.
"""

# NOTES:
# - total runtime c. 85 min
# - the indirection fields correspond to in the direction of digitisation which corresponds to Along in ArcGIS, and similarly againstdirection corresponds to Against (see variable descriptions from OS NGD Transport). The code reflects this
# - when we create NUTS2 centroids, we specify that they must fall within the relevant polygon (to help ensure they can be snapped to the road network, and to make the centroid a more sensible reflection of the polygon)
# - when we filter out all but the largest connected component of the road network, that component is 99.6% of the network, with the bulk of the rest being the Isle of Wight
# - run this code using the Python interpreter downloaded with ArcGIS: e.g. c:\Program Files\ArcGIS\Pro\bin\Python\envs\arcgispro-py3\python.exe
# - software used:
    # - ArcGIS Pro 3.6.0
    # - Python 3.13.7, via the ArcGIS interpreter (path given above)

# SCRIPT SUMMARY:
    # settings
    # data preparation
        # initial preparation
        # remove restricted access roads
        # remove small disconnected fragments of the network
        # join the speeds to the edges, and calculate travel times
        # add flags for directional restrictions
        # read in centroids (and calculate planar distances)
    # prepare the network

######################
# please contact me with any issues
# j.mcloughlin1@lse.ac.uk
######################





##=================================================================================================
# Settings
##=================================================================================================

# Import modules and libraries 
import sys, os 
import arcpy
import numpy as np 
import pandas as pd 
import itertools
from collections import Counter

# Set paths 
root = r"C:\Users\jpmcl\sewage"
gpkg_fol = os.path.join(root, "data", "temp", "combined gpkgs")
gdb_fol = os.path.join(root, "data", "temp", "GDBs")
processed_fol = os.path.join(root, "data", "processed")

# create output folders needed on a clean checkout
os.makedirs(gdb_fol, exist_ok=True)
os.makedirs(os.path.join(processed_fol, "planar distances"), exist_ok=True)

# Get the appropriate proected coordinate system (British National Grid)
PCS = 27700

# ArcGIS settings
arcpy.env.parallelProcessingFactor = "200%"
arcpy.env.overwriteOutput = True





##=================================================================================================
# Data input generation
##=================================================================================================


#### INITIAL PREPARATION

# set paths for the data inputs
raw_edges = os.path.join(gpkg_fol, "transport_network.gpkg", "main.transport_network")
raw_speeds = os.path.join(gpkg_fol, "RAMI.gpkg", "main.RAMI")
raw_centroids = os.path.join(root, "data", "raw", "shapefiles", "PW_centroids_MSOA_2011", "MSOA_Dec_2011_PWC_in_England_and_Wales.shp")

# create a gdb for processing the data inputs
print("Making geodatabase...")
gdb = os.path.join(gdb_fol, "data_inputs.gdb")
if not arcpy.Exists(gdb):
    arcpy.management.CreateFileGDB(gdb_fol, "data_inputs.gdb")

arcpy.env.workspace = gdb

# read in the road link edges
print("Reading in edges...")
edges = os.path.join(gdb, "edges")
arcpy.conversion.ExportFeatures(raw_edges, edges)





#### REMOVE RESTRICTED ACCESS ROADS

# filter out unusable roads before finding connected components so connectivity reflects the usable network
# specifically, we remove road edges labelled "Restricted Local Access Road" or "Restricted Secondary Access Road"
# for more details on what these are, see https://docs.os.uk/osngd/code-lists/code-lists-overview/roadfunctionvalue
print("Removing restricted local and secondary access roads...")
restricted_road_types = {
    "Restricted Local Access Road",
    "Restricted Secondary Access Road",
}
removed_restricted = 0
with arcpy.da.UpdateCursor(edges, ["routehierarchy"]) as cursor:
    for i, (road_type,) in enumerate(cursor, start=1):
        if road_type in restricted_road_types:
            cursor.deleteRow()
            removed_restricted += 1
        if i % 500_000 == 0:
            print(f"  {i:,} edges scanned; {removed_restricted:,} restricted access road edges removed")
print(f"Removed {removed_restricted:,} restricted access road edges.")






#### REMOVE ROADS THAT ARE NEITHER OPEN NOR TEMPORARILY CLOSED

# retain open and temporarily closed links before calculating connected components
print("Removing roads that are neither open nor temporarily closed...")
removed_not_open = 0
with arcpy.da.UpdateCursor(edges, ["operationalstate"]) as cursor:
    for i, (operational_state,) in enumerate(cursor, start=1):
        if operational_state not in {"Open", "Temporarily Closed"}:
            cursor.deleteRow()
            removed_not_open += 1
        if i % 500_000 == 0:
            print(f"  {i:,} edges scanned; {removed_not_open:,} edges removed")
print(f"Removed {removed_not_open:,} edges.")






#### REMOVE SMALL DISCONNECTED FRAGMENTS OF THE NETWORK

# lots of small roads exist in the road network not connected to others
# these are e.g. roads that exist within secluded estates/forests etc
# we need to remove them so that the centroids don't snap to those and therefore can't be reached from other centroids
print("Finding connected components and keeping the biggest...")

# we will use a union-find algorithm to find the connected components of the network
# create a dictionary to store the parent node of each node
parent = {}

# create some helper functions to find the root (i.e. parent of parent of ... of the node) of a group and to merge two groups together (for if we know they're connected - i.e. the two nodes either side of an edge)
def find(node):
    # follow the chain of parents up to the group's root
    while parent[node] != node:
        parent[node] = parent[parent[node]]  # shortcut the chain to speed up later searches
        node = parent[node]
    return node

def union(a, b):
    # merge the groups containing a and b
    root_a, root_b = find(a), find(b)
    if root_a != root_b:
        parent[root_a] = root_b

# identify endpoints using their node IDs and grade separation
# then trace them backwards to the parent node, again and again: a connected group of nodes is a group with all the same first ancestor node
edge_start = {}  # this will hold one endpoint for each road link
node_fields = [
    "OID@", "startnode", "endnode",
    "startgradeseparation", "endgradeseparation",
]

# for each road edge, we record one endpoint for each road link 
with arcpy.da.SearchCursor(edges, node_fields) as cursor:
    for i, (oid, start, end, start_grade, end_grade) in enumerate(
        cursor, start=1
    ):
        # print an error if anything important is missing
        if (
            not start or not end
            or start_grade is None or end_grade is None
        ):
            raise ValueError(
                f"Edge {oid} has missing node or grade-separation data."
            )

        # set the endpoints of the edge (node x grade separation value)
        a = (start, start_grade)
        b = (end, end_grade)

        # register any endpoints not seen before (in the parent directory)
        parent.setdefault(a, a)
        parent.setdefault(b, b)

        # join the groups of the two endpoints by updating the parent dictionary (since they are connected, by this edge)
        union(a, b)

        # record the start endpoint for each edge
        edge_start[oid] = a

        # print an update every 500,000 edges processed
        if i % 500_000 == 0:
            print(f"  {i:,} edges read")

# now assign each edge to its group
# we have the start node for every edge - now use find() to get the root node for each edge
# edges are in the same group (i.e. connected) if they have the same root node
group_of = {oid: find(a) for oid, a in edge_start.items()}

# record the biggest connected group (and its size)
sizes = Counter(group_of.values())
main_group, main_size = sizes.most_common(1)[0]
print(f"Found {len(sizes):,} connected pieces. The largest has {main_size:,} edges, out of {sum(sizes.values()):,} total.")
print("Next largest pieces:", [n for _, n in sizes.most_common(6)[1:]])

# results:
# - 3210 connected pieces
# - largest has 5,322,130 edges
# - total number of edges = 5,342,590
    # - the main network is 99.6% of the total edges
# - then 13162 (Isle of Wight), 277, 148, 133, 119

# then just delete every segment outside the main network (i.e. the largest connected component)
removed = 0
with arcpy.da.UpdateCursor(edges, ["OID@"]) as cursor:
    for (oid,) in cursor:
        if group_of.get(oid) != main_group:
            cursor.deleteRow()
            removed += 1

print(f"Removed {removed:,} edges not connected to the main network.")







#### JOIN THE SPEEDS TO THE EDGES, AND CALCULATE TRAVEL TIMES

# simple approach - use the JoinField tool from arcpy to join the data on the osid field (i.e. the road edge id)
# however for computational speed, read the speeds table into a Python dictionary, keyed by osid, and then fill in the edges table with an UpdateCursor
# we do it like this just because using JoinField is very slow for large joins

# read the speed table into a dictionary (speeds): {osid: (in_dir, against_dir, in_dir_2, against_dir_2, limit)}
# we record for each osid its midday in/against speeds, morning in/against speeds, and speed limit
print("Reading speeds into memory...")
speed_fields = ["averagespeed_mf12to14indirection_kph",
                "averagespeed_mf12to14againstdirection_kph",
                "averagespeed_mf7to9indirection_kph",
                "averagespeed_mf7to9againstdirection_kph",
                "indicativespeedlimit_kph"]
speeds = {row[0]: row[1:] for row in arcpy.da.SearchCursor(raw_speeds, ["osid"] + speed_fields)}

# add the new fields to the edges in one go: the speeds and the travel times in each direction
print("Adding fields...")
new_fields = speed_fields + ["time_min_indirection", "time_min_againstdirection", "time_min_rushhour_indirection", "time_min_rushhour_againstdirection"]
arcpy.management.AddFields(edges, [[f, "DOUBLE"] for f in new_fields])


# now fill in the speed and travel time fields

# first create a function to compute the travel time in minutes
# procedure: given the length of the link in meters, calculate time taken using the following hierarchy of speeds
    # - if speed in the intended direction is available, use that
    # - if speed in the intended direction is not available, use the other direction's speed (in the same period - i.e. midday or rush-hour)
    # - if both directions' speeds are missing, use the indicative speed limit
    # - if all three are missing, assign a default speed of 32kph (20mph)
# this function stops as soon as one of the speeds is valid, and returns the travel time in minutes
def mins(length_m, v_dir, v_other, v_lim):
    for v in (v_dir, v_other, v_lim):
        if v is not None and v > 0:
            return length_m / 1000 * 60 / v
    return length_m / 1000 * 60 / 32

# prepare variables to give updates on progress of the next step
total = int(arcpy.management.GetCount(edges)[0])
step = max(total // 10, 1)  # update every 10%

# now fill in speeds and travel times (with the function above) row by row, using the UpdateCursor
print("Joining speeds and calculating travel times...")
matched = 0
with arcpy.da.UpdateCursor(edges, ["osid", "geometry_length_m"] + new_fields) as cursor:
    for i, row in enumerate(cursor, start=1):
        midday_in, midday_against, morning_in, morning_against, speed_limit = speeds.get(row[0], (None, None, None, None, None))
        
        if row[0] in speeds:
            matched += 1

        # store the five speed values on the edge
        row[2:7] = [
            midday_in,
            midday_against,
            morning_in,
            morning_against,
            speed_limit,
        ]

        # calculate midday travel times (noting the switch of position of the speed arguments when finding the against_direction speed)
        row[7] = mins(row[1], midday_in, midday_against, speed_limit)
        row[8] = mins(row[1], midday_against, midday_in, speed_limit)

        # calculate rush hour travel times
        row[9] = mins(row[1], morning_in, morning_against, speed_limit)
        row[10] = mins(row[1], morning_against, morning_in, speed_limit)

        cursor.updateRow(row)

        # give an update at every 10% of the total edges processed
        if i % step == 0:
            print(f"  {i:,} / {total:,} edges processed ({i / total:.0%})")


# report the proportion of edges which matched a speed in the RAMI table
print(f"Matched speeds for {matched:,} out of {total:,} edges ({matched / total:.1%})")
    # they all match






#### ADD FLAGS FOR DIRECTIONAL RESTRICTIONS, FOR THE NETWORK SOLVER

# add directional restriction flags for each road edge in each direction:
    # 1 = travel prohibited in that direction
    # 0 = travel allowed
# travel is prohibited when the link is one-way in the other direction
print("Adding restriction flags: first in_direction...")
arcpy.management.CalculateField(
    edges, "restrict_indirection",
    "1 if !directionality! == 'In Opposite Direction' else 0",
    "PYTHON3", field_type="SHORT")

print("Now against_direction...")
arcpy.management.CalculateField(
    edges, "restrict_againstdirection",
    "1 if !directionality! == 'In Direction' else 0",
    "PYTHON3", field_type="SHORT")

# Sanity check: how many links are prohibited in each direction
for f in ["restrict_indirection", "restrict_againstdirection"]:
    print(f, sum(r[0] for r in arcpy.da.SearchCursor(edges, [f])))
    # sensible number





#### READ IN CENTROIDS AT VARIOUS GEOGRAPHICAL LEVELS

# first MSOA

# read in the MSOA centroids, projected to British National Grid
print("Reading in MSOA centroids...")
centroids = os.path.join(gdb, "centroids")

# we drop Welsh and island (Isle of Wight, Scilly Isles) MSOAs
    # drop Welsh because the reduced form work is all for England
    # drop islands because we can't get nice commuting costs for them using the road network 
        # (if we wanted to, we could add ferry modes to connect them - the data exists but requires a new set of downloads from Digimap)

# collect the MSOA codes for the Isle of Wight and Scilly Isles
island_msoas = ['E02003581', 'E02003582', 'E02003583', 'E02003584', 'E02003585', 'E02003586', 'E02003587', 'E02003588', 'E02003589', 'E02003590', 'E02003591', 'E02003592', 'E02003593', 'E02003594', 'E02003595', 'E02003596', 'E02003597', 'E02003598', 'E02006781']

# create a clause specifying we want to drop Welsh and island MSOAs (noting Welsh ones all start with 'W')
code_field = arcpy.AddFieldDelimiters(raw_centroids, "msoa11cd")
code_list = ", ".join(f"'{c}'" for c in island_msoas)
where_clause = f"{code_field} NOT LIKE 'W%' AND {code_field} NOT IN ({code_list})"

# copy the centroids into a feature layer, filter with the where clause, and copy the filtered layer to the new centroids feature class
arcpy.management.MakeFeatureLayer(raw_centroids, "centroids_filtered", where_clause)
arcpy.management.Project("centroids_filtered", centroids, PCS)
arcpy.management.Delete("centroids_filtered")


# now calculate straight-line distances between all retained MSOA centroid pairs
# this will form our instrument in the estimation of commuting cost parameters

# to do this, use the same England mainland sample as the road-network solver above.
# these are planar grid distances in BNG metres, not geodesic distances
# note that since everything is in BNG, we can compute distances via Pythagoras
print("Calculating MSOA straight-line distances...")

# collect each centroid's MSOA code and (BNG easting,northing) coordinates
with arcpy.da.SearchCursor(centroids, ["msoa11cd", "SHAPE@XY"]) as cursor:
    msoa_coordinates = sorted(list(cursor))

# separate them
msoa_codes = np.array([code for code, _ in msoa_coordinates])
msoa_xy = np.array([xy for _, xy in msoa_coordinates], dtype=float)

# raise errors in case of any inconsistencies
if len(msoa_codes) == 0:
    raise ValueError("No MSOA centroids available for distance calculation.")
if len(set(msoa_codes)) != len(msoa_codes):
    raise ValueError("MSOA centroid codes must be unique.")
if msoa_xy.shape != (len(msoa_codes), 2) or not np.isfinite(msoa_xy).all():
    raise ValueError("MSOA centroids must have finite eastings and northings.")

# create the appropriate output file for the distances
msoa_distance_file = os.path.join(
    processed_fol, "planar distances", "MSOA_straight_line_distances.csv"
)

# c. 50 million pairs is memory intensive to do all at once - therefore we stream CSV in blocks of origins rather than constructing the full matrix in memory
msoa_block_size = 500
with open(msoa_distance_file, "w", newline="", encoding="utf-8") as distance_output:
    
    # select the appropriate block of origins 
    for start in range(0, len(msoa_codes), msoa_block_size):
        stop = min(start + msoa_block_size, len(msoa_codes))
        
        # calculate the straight-line distances from the selected origins to all destinations
        # Origins form a column; destinations form a row.
        origin_eastings = msoa_xy[start:stop, 0].reshape(-1, 1)
        origin_northings = msoa_xy[start:stop, 1].reshape(-1, 1)

        destination_eastings = msoa_xy[:, 0].reshape(1, -1)
        destination_northings = msoa_xy[:, 1].reshape(1, -1)

        # get the planar distance between each pair of centroids
        # note that these planar distances in BNG are nothing more than Pythagoras
        easting_difference = origin_eastings - destination_eastings
        northing_difference = origin_northings - destination_northings
        distances = np.sqrt(easting_difference**2 + northing_difference**2)
        
        # export the distances to CSV
        pd.DataFrame({
            # origin is [a, a, a, b, b, b]
            "origin": np.repeat(msoa_codes[start:stop], len(msoa_codes)),
            # destination is [a, b, c, a, b, c]
            "destination": np.tile(msoa_codes, stop - start),
            # distance is the flattened array of distances from above, read row by row: [aa, ab, ac, ba, bb, bc]
            "straight_line_dist_meters": distances.ravel(),
        }).to_csv(distance_output, index=False, header=(start == 0))
        print(f"  {stop:,} / {len(msoa_codes):,} MSOA origins exported")




# now do the same for the ITL1 zones, for trade cost parameter estimation
# note that here we only have the zone shapefile - as such we must first construct the centroids manually
# however, the zone shapefile includes centroid coordinates (in BNG), so this is easy

# add the ITL1 shapefile
print("Adding ITL1 centroids...")
raw_itl1_centroids = os.path.join(
    root, "data", "raw", "shapefiles", "ITL1_JAN_2025_UK_BUC", "ITL1_JAN_2025_UK_BUC.shp"
)
itl1_centroids = os.path.join(gdb, "itl1_centroids")

# filter out Scotland, Wales and Northern Ireland before creating centroid points.
itl1_name_field = arcpy.AddFieldDelimiters(raw_itl1_centroids, "ITL125NM")
itl1_where_clause = (
    f"{itl1_name_field} NOT IN ('Scotland', 'Wales', 'Northern Ireland')"
)
arcpy.management.MakeFeatureLayer(
    raw_itl1_centroids, "itl1_filtered", itl1_where_clause
)

# create centroid points from the supplied centroid eastings/northings, retaining the polygon attributes
# BNG_E and BNG_N are already in British National Grid coordinates.
arcpy.management.XYTableToPoint(
    "itl1_filtered", itl1_centroids,
    "BNG_E", "BNG_N",
    coordinate_system=arcpy.SpatialReference(PCS)
)
# remove the leftover temporary filtered feature layer
arcpy.management.Delete("itl1_filtered")

# now we have the centroids, as required


# again, now get the planar distances between each pair of centroids (in BNG meters), for instrumentation
# we will also retain region names, for matching of the ITL1 travel-time and trade datasets in the estimation
print("Calculating ITL1 straight-line distances...")
with arcpy.da.SearchCursor(itl1_centroids, ["ITL125NM", "SHAPE@XY"]) as cursor:
    itl1_coordinates = sorted(list(cursor))

# calculate the planar distances as before
itl1_distances = pd.DataFrame(
    [
        (origin, destination, float(np.hypot(ox - dx, oy - dy)))
        for origin, (ox, oy) in itl1_coordinates
        for destination, (dx, dy) in itl1_coordinates
    ],
    columns=["origin", "destination", "straight_line_dist_meters"]
)
# construct the file holding the distances, and write the results to it
itl1_distance_file = os.path.join(
    processed_fol, "planar distances", "ITL1_straight_line_distances.xlsx"
)
itl1_distances.to_excel(itl1_distance_file, sheet_name="distances", index=False)
print(f"Exported {len(itl1_distances)} centroid pairs to {itl1_distance_file}")




# finally, we do the same for the NUTS2 regions, again for trade parameter estimation
# this time there are no nice centroid coordinates provided, so we have to construct them ourselves
# otherwise the procedure is the same

# Add the 2006 NUTS2 centroids
print("Adding 2006 NUTS2 centroids...")
raw_NUTS2_2006 = os.path.join(
    root, "data", "raw", "shapefiles", "NUTS_RG_20M_2006_3035.shp", "NUTS_RG_20M_2006_3035.shp"
)
NUTS2_2006_polygons = os.path.join(gdb, "NUTS2_2006_polygons")
NUTS2_2006_centroids = os.path.join(gdb, "NUTS2_2006_centroids")

# again filter out all info from outside the UK, all info at a level other than NUTS2, and also Scottish, Northern Irish NUTS2 regions
country_field = arcpy.AddFieldDelimiters(raw_NUTS2_2006, "CNTR_CODE")
level_field = arcpy.AddFieldDelimiters(raw_NUTS2_2006, "LEVL_CODE")
nuts_id_field = arcpy.AddFieldDelimiters(raw_NUTS2_2006, "NUTS_ID")
NUTS2_2006_where_clause = (
    f"{country_field} = 'UK' AND {level_field} = 2 "
    f"AND {nuts_id_field} NOT LIKE 'UKL%' "  # Wales
    f"AND {nuts_id_field} NOT LIKE 'UKM%' "  # Scotland
    f"AND {nuts_id_field} NOT LIKE 'UKN%'"    # Northern Ireland
)
arcpy.management.MakeFeatureLayer(
    raw_NUTS2_2006, "NUTS2_2006_filtered", NUTS2_2006_where_clause
)

# project polygons from their source CRS to British National Grid, so everything is in the same coordinate system
arcpy.management.Project("NUTS2_2006_filtered", NUTS2_2006_polygons, PCS)

# now construct the centroids

# when doing this, the option INSIDE guarantees the calculated centroid falls within each polygon, rather than an unconstrained geometric centroid that could fall outside the region
    # we need this so the centroid snaps to the road network
# we retain NUTS_ID, for the merge with the input-output data
arcpy.management.FeatureToPoint(
    NUTS2_2006_polygons, NUTS2_2006_centroids, "INSIDE"
)
arcpy.management.Delete("NUTS2_2006_filtered")
print(f"Created {arcpy.management.GetCount(NUTS2_2006_centroids)[0]} English 2006 NUTS2 centroid points.")


# calculate straight-line distances between the points, as before
# again, BNG coordinates mean we can do this easily
print("Calculating 2006 NUTS2 straight-line distances...")
with arcpy.da.SearchCursor(NUTS2_2006_centroids, ["NUTS_ID", "SHAPE@XY"]) as cursor:
    NUTS2_2006_coordinates = sorted(list(cursor))

NUTS2_2006_distances = pd.DataFrame(
    [
        (origin, destination, float(np.hypot(ox - dx, oy - dy)))
        for origin, (ox, oy) in NUTS2_2006_coordinates
        for destination, (dx, dy) in NUTS2_2006_coordinates
    ],
    columns=["origin", "destination", "straight_line_dist_meters"]
)
# create the file to store the results, and write them to it
NUTS2_2006_distance_file = os.path.join(
    processed_fol, "planar distances", "NUTS2_2006_straight_line_distances.xlsx"
)
NUTS2_2006_distances.to_excel(
    NUTS2_2006_distance_file, sheet_name="distances", index=False
)
print(f"Exported {len(NUTS2_2006_distances)} centroid pairs to {NUTS2_2006_distance_file}")



print("DATA PREPARATION DONE!")







##================================================================================================
# prepare the network
##=================================================================================================
# inputs
in_edges = os.path.join(gdb_fol, "data_inputs.gdb", "edges") 

# create a new gdb for the network dataset
print("Making new GDB...")
gdb = os.path.join(gdb_fol, "rd_network.gdb")
if not arcpy.Exists(gdb): 
    arcpy.management.CreateFileGDB(gdb_fol, "rd_network.gdb")

arcpy.env.workspace = gdb

# create feature dataset and import edges
print("Creating feature dataset...")
arcpy.management.CreateFeatureDataset(gdb, "england_FD", PCS)

print("Importing edges...")
FD_path = os.path.join(gdb, "england_FD")
# ordinarily we would now run arcpy.conversion.FeatureClassToGeodatabase(in_edges, FD_path)
# however, network datasets don't support 64-bit OIDs, which is the form of the edges data
# solution - create a new feature class with a new 32-bit OID field, and then join the edges data to it
arcpy.management.CreateFeatureclass(
    FD_path, "edges",
    geometry_type="POLYLINE",
    template=in_edges,
    has_m="SAME_AS_TEMPLATE",
    has_z="SAME_AS_TEMPLATE",
    spatial_reference=PCS,
    oid_type="32_BIT")

arcpy.management.Append(in_edges, os.path.join(FD_path, "edges"), "TEST")

# prepare Short integer copies of the grade-separation fields before creating the network dataset
# these fields will be selected when setting up vertical connectivity in network properties
# they need to be in Short format, hence this step
print("Changing grade-separation variable types...")
network_edges = os.path.join(
    gdb_fol, "rd_network.gdb", "england_FD", "edges"
)

# we call them F_ELEV (i.e. 'from') and T_ELEV (i.e. 'to')
arcpy.management.AddField(network_edges, "F_ELEV", "SHORT")
arcpy.management.AddField(network_edges, "T_ELEV", "SHORT")

fields = [
    "startgradeseparation", "endgradeseparation",
    "F_ELEV", "T_ELEV",
]

with arcpy.da.Editor(gdb):
    with arcpy.da.UpdateCursor(network_edges, fields) as cursor:
        for i, row in enumerate(cursor, start=1):
            row[2] = row[0]
            row[3] = row[1]
            cursor.updateRow(row)

# now we need to create the network dataset
# issue - trying to automate this I encountered loads of bugs
# solution - do it manually...
print("Network dataset ready to be created. Please do so manually, in ArcGIS.")
print("   Procedure: \n"
      "      1. Open ArcGIS Pro. In the Catalog pane, browse to rd_network.gdb > england_FD (having added the database).\n"
      "      2. Right click england_FD > New > Network Dataset.\n"
      "      3. Name it 'england_ND', select edges, set Elevation Model to 'Elevation fields', and run.\n"
      "      4. Remove it from the map (i.e. the LHS).\n"
      "      5. Navigate to rd_network.gdb > england_FD > england_ND, right click and open Properties.\n"
      "      6. 'Source Settings' => 'Group Connectivity': set the 'edges' connectivity policy to 'Endpoint'.\n"
      "      7. 'Source Settings' => 'Vertical Connectivity': confirm the policy is 'Elevation Fields'.\n"
      "            - From/start endpoint: F_ELEV\n"
      "            - To/end endpoint: T_ELEV\n"
      "      8. 'Travel Attributes' => 'Costs': add a midday cost 'travel_time' (units: Minutes).\n"
      "            - Along evaluator: Field, time_min_indirection\n"
      "            - Against evaluator: Field, time_min_againstdirection\n"
      "         Add a second cost 'commute_time' (units: Minutes) for weekday 7am-9am speeds.\n"
      "            - Along evaluator: Field, time_min_rushhour_indirection\n"
      "            - Against evaluator: Field, time_min_rushhour_againstdirection\n"
      "         Leave junction/turn/default cost evaluators as zero, as for the existing time cost.\n"
      "      9. 'Travel Attributes' => 'Restrictions': add a restriction 'Restricted' (usage: Prohibited).\n"
      "            - Along evaluator: Field, restrict_indirection\n"
      "            - Against evaluator: Field, restrict_againstdirection\n"
      "            - Leave any junction/turn/default evaluators as Constant: Not restricted (false).\n"
      "      10. 'Travel Attributes' => 'Travel Modes': add 'Driving', with Impedance and Time Cost\n"
      "            set to 'travel_time', and the 'Restricted' restriction ticked (and Distance Cost filled automatically).\n"
      "          Add 'Driving commute' with Impedance and Time Cost set to 'commute_time'.\n"
      "            Use the same restrictions, Distance Cost and other settings as 'Driving'.\n"
      "      11. Click 'OK'\n"
      "      12. Right click england_ND > Build, tick 'Force Full Build', and run.\n" \
      "      13. Save the project, close ArcGIS Pro.\n"
      "      14. Restart the kernel and run digimap_02.py to solve the travel times. Select\n"
      "            'Driving commute' for the morning MSOA run and 'Driving' for midday runs;\n"
      "            save their output blocks separately.\n")
