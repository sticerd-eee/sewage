#######################
# digimap_02.py #
#######################
"""
Description: This script writes a function to solve 
for the least cost paths given centroids and the network. It then runs this
function to solve for the travel times between MSOA, ITL1 and NUTS2 centroids.
The results are written to CSV files in the "processed/travel times" folder.
"""

# NOTES:
# - runtime for each of the four function calls:
    # - MSOA, normal speeds: c. 18 hours
    # - MSOA, rush hour speeds: c. 18 hours
    # - ITL1, normal speeds: 2 mins
    # - NUTS2, normal speeds: 5 mins
# - the network solver function does the solving in blocks (of customisable size) given that there are 6772 MSOAs so 6772^2 travel times to calculate
    # - to do it all in one go, ensure in the function that start_at = 1 and block_size * break_after >= 6772
# - we ensure (with searchSources) that centroids snap only to parts of the road network where both direction travel is allowed
    # - this stops both snapping to one way dead ends (2 centroids have this issue) and also snapping to motorways
# - we should check after each function call that there are no missing pairs - i.e. that a time has been recorded for all directional pairs
    # - this is done in the commented out code at the end - I have checked and everything is fine
    # - failed blocks don't stop the rest of the function, so good to check
# - reruns can mix old blocks with new ones unless we replace all at once - be aware of this when rerunning
# - it may be worth throwing an error if any of the checks at the start fail - better than referring back to the code
# - run this code using the Python interpreter downloaded with ArcGIS: e.g. c:\Program Files\ArcGIS\Pro\bin\Python\envs\arcgispro-py3\python.exe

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
import datetime

# Set paths 
root = r"C:\Users\jpmcl\OneDrive\Documents\Economics\2026 Summer\Balboni RA\Code\BD WP code\model_local"
digimap_fol = os.path.join(root, "model data", "raw", "travel_time_computation", "digimap_2026")
gdb_fol = os.path.join(root, "model data", "temp", "GDBs")
time_fol = os.path.join(root, "model data", "processed", "travel times")

# ArcGIS settings
arcpy.env.parallelProcessingFactor = "200%"
arcpy.env.overwriteOutput = True



##=================================================================================================
# Check the built network
##=================================================================================================

# open the network created and built at the end of digimap_01
gdb = os.path.join(gdb_fol, "rd_network.gdb")
arcpy.env.workspace = gdb
network = os.path.join(gdb, "england_FD", "england_ND")

# run some checks on the network configuration from the end of the previous script
print("Starting checks...")

# first check the system junctions include the ZELEV elevation field
source = arcpy.Describe(network).systemJunctionSource
junctions = os.path.join(os.path.dirname(network), source.name)
print("Expected elevation field:", source.elevationFieldName)
print("Actual fields:", [f.name for f in arcpy.ListFields(junctions)])
    # we should have ZELEV in the list of actual fields, otherwise the elevation/grade separation has not been accounted for

# now check how many nodes have ZELEV > 0
with arcpy.da.SearchCursor(junctions, ["ZELEV"]) as cursor:
    count = sum(1 for (z,) in cursor if z is not None and z > 0)
print(f"Junctions with ZELEV > 0: {count:,}")
    # we would expect a positive number: this indicates the presence of elevated junctions in the road network (i.e. that it is accounting for grade separation info)

# now check the driving modes exist
travel_modes = arcpy.nax.GetTravelModes(network)
print("Available travel modes:", list(travel_modes))
    # Driving and Driving commute should be printed



##=================================================================================================
# Create a network solver function
##=================================================================================================

# given the built network, write a function to solve for the OD cost matrix
def solve_network(block_size, start_at, break_after,
                  in_orig_dest, id_field, block_fol, file_stem, travel_mode):
    """Solve for the shortest travel time for all pairs within a centroid feature class on the existing network.

    Arguments:
    - block_size: (Maximum) number of origins to solve for in each block.
    - start_at: Block number at which to start, counting from 1.
    - break_after: Last block number to solve, inclusive.
    - in_orig_dest: Path to the centroid feature class used for both origins
      and destinations.
    - id_field: Centroid field containing the origin and destination identifiers
      to include in the output.
    - block_fol: Folder in which to save the CSV blocks; created if needed.
    - file_stem: Prefix for each output CSV, followed by its block number.
    - travel_mode: Name of the network travel mode: either "Driving" or
      "Driving commute", which reflects whether we want standard (12pm-2pm) or 
       rush-hour (7am-9am) travel times
    """

    print("Loading the network...")

    # load the correct gdb and network
    gdb = os.path.join(gdb_fol, "rd_network.gdb")
    arcpy.env.workspace = gdb
    network = os.path.join(gdb, "england_FD", "england_ND")

    print("Setting up the solver...")

    # Settings
    odcm = arcpy.nax.OriginDestinationCostMatrix(network)  # create an origin-destination cost matrix solver for the network
    odcm.travelMode = travel_mode  # set the network settings used
    odcm.lineShapeType = arcpy.nax.LineShapeType.NoLine  # don't report the line geometry representing the route
    # settings for the snap of centroids to the network - snap to the nearest edge within 2km in which both-directional travel is allowed (no motorways, no trapping in dead ends)
    odcm.searchTolerance = 2000 
    odcm.searchToleranceUnits = arcpy.nax.DistanceUnits.Meters
    odcm.searchSources = [["edges", "restrict_indirection = 0 AND restrict_againstdirection = 0"]]
    # settings for output units
    odcm.distanceUnits = arcpy.nax.DistanceUnits.Meters  # distance in meters
    odcm.timeUnits = arcpy.nax.TimeUnits.Minutes  # time in minutes

    print("Setting up origins and destinations...")

    # specify the name of the identifier for origins and destinations as the id_field argument
    fm_orig = odcm.fieldMappings(arcpy.nax.OriginDestinationCostMatrixInputDataType.Origins, True)
    fm_orig["Name"].mappedFieldName = id_field
    fm_dest = odcm.fieldMappings(arcpy.nax.OriginDestinationCostMatrixInputDataType.Destinations, True)
    fm_dest["Name"].mappedFieldName = id_field

    # Import all destinations once - they stay loaded for every block
    odcm.load(
        arcpy.nax.OriginDestinationCostMatrixInputDataType.Destinations,
        in_orig_dest,
        field_mappings=fm_dest
    )

    # Split the origins into blocks of consecutive ObjectIDs, with size 'blocksize'
    oid_field = arcpy.Describe(in_orig_dest).OIDFieldName
    with arcpy.da.SearchCursor(in_orig_dest, [oid_field]) as cursor:
        oids = sorted(row[0] for row in cursor)
    blocks = [oids[i:i + block_size] for i in range(0, len(oids), block_size)]
    print(f"{len(oids)} centroids -> solving {len(blocks)} block(s) of up to {block_size} origins.")

    # Create the folder for this centroid set's CSV results
    os.makedirs(block_fol, exist_ok=True)
    
    # import each block, solve it, and write its results to its own CSV
    for b, block in enumerate(blocks[start_at - 1:], start=start_at):
        start = datetime.datetime.now()

        # break if we're past the break_after
        if b>break_after:
            print(f"Breaking after {break_after} blocks.")
            break

        print(f"Solving block {b} of {len(blocks)}")
 
        # Import this block of origins, replacing the previous block (append=False)
        where = f"{oid_field} >= {block[0]} AND {oid_field} <= {block[-1]}"
        arcpy.management.MakeFeatureLayer(in_orig_dest, "origin_block", where)
        odcm.load(
            arcpy.nax.OriginDestinationCostMatrixInputDataType.Origins,
            "origin_block",
            field_mappings=fm_orig,
            append=False
        )

        # solve for this block
        result = odcm.solve()
        if result.solveSucceeded:
            out_od_mat = os.path.join(gdb, "od_cost_mat")
            result.export(arcpy.nax.OriginDestinationCostMatrixOutputDataType.Lines, out_od_mat)

        else: 
            print("Solving ODCM failed on block.")
            print(result.solverMessages(arcpy.nax.MessageSeverity.All))
            break

        # Export table for this block and clean up
        out_tab = os.path.join(block_fol, f"{file_stem}_{b:02d}.csv")
        arcpy.conversion.ExportTable(out_od_mat, out_tab)

        df = pd.read_csv(out_tab)
        # filter down the exported table to include only origin, destination, travel time and road distance
        df = df[['OriginName', 'DestinationName', 'Total_Time', 'Total_Distance']]
        df.to_csv(out_tab, index=False)

        arcpy.management.Delete("origin_block")

        print(f"Block {b} solved and exported in {datetime.datetime.now() - start}.")

        if b == len(blocks):
            print("All blocks generated and exported!")





##=================================================================================================
# Solve for travel times, with different centroids
##=================================================================================================

# first compute the travel times for the MSOA centroids
solve_network(
    block_size=500,
    start_at=1,
    break_after=100,
    in_orig_dest=os.path.join(gdb_fol, "data_inputs.gdb", "centroids"),
    id_field="msoa11cd",
    block_fol=os.path.join(time_fol, "MSOA times"),
    file_stem="travel_cost_od_block",
    travel_mode="Driving",
)

# now do it for the rush hour MSOA times, changing the driving mode
solve_network(
    block_size=500,
    start_at=1,
    break_after=100,
    in_orig_dest=os.path.join(gdb_fol, "data_inputs.gdb", "centroids"),
    id_field="msoa11cd",
    block_fol=os.path.join(time_fol, "MSOA rush hour times"),
    file_stem="rush_hour_travel_cost_od_block",
    travel_mode="Driving commute",
)

# now also compute the travel times for the ITL1 centroids
solve_network(
    block_size=500,
    start_at=1,
    break_after=100,
    in_orig_dest=os.path.join(gdb_fol, "data_inputs.gdb", "itl1_centroids"),
    id_field="ITL125NM",
    block_fol=os.path.join(time_fol, "ITL1 times"),
    file_stem="itl1_travel_cost_od_block",
    travel_mode="Driving",
)


# also do it for the 2006 NUTS2 centroids
solve_network(
    block_size=500,
    start_at=1,
    break_after=100,
    in_orig_dest=os.path.join(gdb_fol, "data_inputs.gdb", "NUTS2_2006_centroids"),
    id_field="NUTS_ID",
    block_fol=os.path.join(time_fol, "NUTS2 times"),
    file_stem="NUTS2_2006_travel_cost_od_block",
    travel_mode="Driving",
)




##=================================================================================================
# Checks for no missing pairs (commented out)
##=================================================================================================

# # Temporary check: combine all MSOA blocks, including zero travel times.
# # Select the rush-hour outputs below, or uncomment the midday settings instead.

# import glob
# check_folder = os.path.join(time_fol, "MSOA rush hour times")
# check_stem = "rush_hour_travel_cost_od_block"
# # check_folder = os.path.join(time_fol, "MSOA times")
# # check_stem = "travel_cost_od_block"

# files = sorted(glob.glob(os.path.join(
#     check_folder, f"{check_stem}_*.csv"
# )))
# if not files:
#     raise FileNotFoundError(f"No MSOA travel-cost blocks found in {check_folder}.")

# data = pd.concat(
#     (pd.read_csv(file) for file in files), ignore_index=True
# )
# print(f"Total observations: {len(data):,}")
# print(f"Unique origins: {data['OriginName'].nunique():,}")
# print(f"Unique destinations: {data['DestinationName'].nunique():,}")

# observations_per_origin = data.groupby("OriginName").size()
# origin_counts = observations_per_origin.value_counts().sort_index()
# print("Observations per origin | Number of origins")
# for observations, origins in origin_counts.items():
#     print(f"{observations:,} | {origins:,}")

# print(f"Mean travel time: {data['Total_Time'].mean():.2f}")

# # Temporary check: now for a single block
# block = pd.read_csv(os.path.join(
#     check_folder, f"{check_stem}_02.csv"
# ))
# print(f"Total observations: {len(block):,}")
# print(f"Non-missing travel times > 0: {(block['Total_Time'].notna() & block['Total_Time'].gt(0)).sum():,}")
# print(f"Unique origins: {block['OriginName'].nunique():,}")
# print(f"Unique destinations: {block['DestinationName'].nunique():,}")

# observations_per_origin = block.groupby("OriginName").size()
# origin_counts = observations_per_origin.value_counts().sort_index()
# print("Observations per origin | Number of origins")
# for observations, origins in origin_counts.items():
#     print(f"{observations:,} | {origins:,}")

