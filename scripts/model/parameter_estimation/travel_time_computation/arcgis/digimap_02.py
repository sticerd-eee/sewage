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
    # - all centroids snap to the network within our 2km tolerance - this is shown by the fact the checking function at the end passes
# - reruns can mix old blocks with new ones unless we replace all at once - be aware of this when rerunning
    # - in particular, we must run all at once, under the same block size (which could be achieved just by setting block size very large)
    # - the checks at the end will catch these issues, except if we change network settings midway through the computation of times for a set of centroids - don't do this!
# - the instructions at the end of digimap_01 also allow us to compute a total road distance field in tandem with the travel times - we retain this, though it isn't used at all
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
# Import modules and libraries 
import sys, os 
import arcpy
import numpy as np 
import pandas as pd 
import datetime
import glob


# Set paths 
root = r"C:\Users\jpmcl\sewage"
digimap_fol = os.path.join(root, "data", "raw", "travel_time_computation", "digimap_2026")
gdb_fol = os.path.join(root, "data", "temp", "GDBs")
time_fol = os.path.join(root, "data", "processed", "travel times")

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
junction_fields = [f.name for f in arcpy.ListFields(junctions)]
print("Actual fields:", junction_fields)
if source.elevationFieldName != "ZELEV" or "ZELEV" not in junction_fields:
    raise ValueError("The network junctions must use the ZELEV elevation field.")

# now check a positive number of nodes have ZELEV > 0 (suggesting it works)
with arcpy.da.SearchCursor(junctions, ["ZELEV"]) as cursor:
    count = sum(1 for (z,) in cursor if z is not None and z > 0)
print(f"Junctions with ZELEV > 0: {count:,}")
if count == 0:
    raise ValueError("The network has no junctions with ZELEV > 0; check grade separation.")

# now check both driving modes exist
travel_modes = arcpy.nax.GetTravelModes(network)
print("Available travel modes:", list(travel_modes))
for mode_name in ("Driving", "Driving commute"):
    if mode_name not in travel_modes:
        raise ValueError(f"Required travel mode is missing: {mode_name}")
    if not travel_modes[mode_name].distanceAttributeName:
        raise ValueError(f"Travel mode {mode_name} has no distance cost configured.")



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

    # settings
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

    # import all destinations once - they stay loaded for every block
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

    # create the folder for this centroid set's CSV results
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
            messages = result.solverMessages(arcpy.nax.MessageSeverity.All)
            raise RuntimeError(f"OD cost matrix solve failed for block {b} ({file_stem}): {messages}")

        # Export table for this block and clean up
        out_tab = os.path.join(block_fol, f"{file_stem}_{b:02d}.csv")
        arcpy.conversion.ExportTable(out_od_mat, out_tab)

        df = pd.read_csv(out_tab)
        # filter down the exported table to include only origin, destination, travel time and road distance
        required_fields = ['OriginName', 'DestinationName', 'Total_Time', 'Total_Distance']
        # stop if the exported fields don't match these required fields
        missing_fields = set(required_fields) - set(df.columns)
        if missing_fields:
            raise ValueError(f"Block {b} is missing output fields: {sorted(missing_fields)}")
        if df['Total_Distance'].isna().any():
            raise ValueError(f"Block {b} contains missing road distances.")
        df = df[required_fields]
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
# Check the travel-time matrices for inconsistencies
##=================================================================================================

# define a function that checks for each of our produced datasets that the following hold:
# - centroid IDs are non-missing and unique, and at least one output block exists
# - every directed pair of centroids appears exactly once, with no unexpected IDs
# - travel times and distances are present, finite and non-negative
# - travel times between different centroids are positive; zero self-times are allowed

def check_matrix(in_orig_dest, id_field, block_fol, file_stem):
    """Check every directed centroid pair and its travel costs across all blocks."""

    # check centroid IDs are present and unique
    with arcpy.da.SearchCursor(in_orig_dest, [id_field]) as cursor:
        ids = [row[0] for row in cursor]
    if not ids or any(value is None or str(value).strip() == "" for value in ids):
        raise ValueError(f"{in_orig_dest}: centroid IDs are empty or missing.")
    ids = [str(value) for value in ids]
    if len(set(ids)) != len(ids):
        raise ValueError(f"{in_orig_dest}: centroid IDs are not unique.")

    # check output blocks exist
    files = sorted(glob.glob(os.path.join(block_fol, f"{file_stem}_*.csv")))
    if not files:
        raise FileNotFoundError(f"No blocks found for {file_stem} in {block_fol}.")

    # now check through the matrix that every directed pair appears exactly once, times and distances are present, finite, nonnegative, and greater than 0 off the diagonal
    # one boolean per expected pair keeps the full MSOA check manageable in memory.
    id_index = pd.Index(ids)
    n = len(ids)
    seen = np.zeros(n * n, dtype=bool)
    for file in files:
        for chunk in pd.read_csv(file, dtype={"OriginName": str, "DestinationName": str},
                                 chunksize=250000):

            # get the index of the origin and destination
            origin = id_index.get_indexer(chunk["OriginName"])
            destination = id_index.get_indexer(chunk["DestinationName"])
            if (origin < 0).any() or (destination < 0).any():
                raise ValueError(f"{file}: missing or unexpected origin or destination IDs.")

            # make a unique index for each pair
            pair_index = origin * n + destination
            if len(np.unique(pair_index)) != len(pair_index) or seen[pair_index].any():
                raise ValueError(f"{file}: duplicate origin-destination pairs found.")
            seen[pair_index] = True

            # within the chunk, do checks for the time and distance entries
            for field in ("Total_Time", "Total_Distance"):
                values = pd.to_numeric(chunk[field], errors="coerce").to_numpy()
                if not np.isfinite(values).all() or (values < 0).any():
                    raise ValueError(f"{file}: {field} contains missing, non-finite or negative values.")
            if ((origin != destination) & (pd.to_numeric(chunk["Total_Time"]) == 0)).any():
                raise ValueError(f"{file}: zero travel time for an off-diagonal pair.")

    # check all pairs have been seen
    if not seen.all():
        missing = np.flatnonzero(~seen)
        examples = [(ids[index // n], ids[index % n]) for index in missing[:5]]
        raise ValueError(
            f"{file_stem}: {len(missing):,} directed pairs missing; examples: {examples}. "
            "Check for unlocated centroids or unreachable routes."
        )
    print(f"{file_stem}: all {n * n:,} directed pairs passed validation.")

# now run the function on all four of the computations above
for feature_class, id_field, folder, stem in [
    ("centroids", "msoa11cd", "MSOA times", "travel_cost_od_block"),
    ("centroids", "msoa11cd", "MSOA rush hour times", "rush_hour_travel_cost_od_block"),
    ("itl1_centroids", "ITL125NM", "ITL1 times", "itl1_travel_cost_od_block"),
    ("NUTS2_2006_centroids", "NUTS_ID", "NUTS2 times", "NUTS2_2006_travel_cost_od_block"),
]:
    check_matrix(os.path.join(gdb_fol, "data_inputs.gdb", feature_class), id_field,
                 os.path.join(time_fol, folder), stem)

