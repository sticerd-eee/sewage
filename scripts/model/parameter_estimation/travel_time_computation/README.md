# Travel time computation details

**Contents**

- [Intro](#intro)
- [Important note](#important-note)
- [Road travel times](#road-travel-times)
- [Public transport travel times](#public-transport-travel-times)
- [To-do list](#to-do-list)

---

## Intro

We need to calculate the travel time between each pair of the following sets of locations:
- MSOA centroids (to insert into the model, and to estimate the travel time elasticity of commuting cost)
- NUTS2 centroids (to estimate the travel time elasticity of trade cost)
- ITL1 centroids (also to estimate the travel time elasticity of trade cost, for robustness)

This is done in the travel_time_computation folder containing this README. It consists of two subfolders:
- `arcgis`, which calculates travel times for each point via car
- `r5r`, which calculates travel times for each point via public transport (so far only for points in London)

Below, we set out the details of the procedure used in each.

---

## Important note

At the moment, the r5r code is incomplete and preliminary. As such, for now we assume that the only mode of transport is the car (which implicitly accomodates bus, truck etc), both for trade and commuting - the road travel time is the relevant travel time that will be used in parameter estimation and model estimation.

This assumption is at least preliminarily defensible:
- 74% of commutes in the UK in 2024 were made by car/bus/coach: rail accounts for 11%, as does walking ([gov.uk](https://www.gov.uk/government/statistics/transport-statistics-great-britain-2025/transport-statistics-great-britain-2024-domestic-travel), chart 8)
- 82% of domestic freight transported in the UK in 2024 was moved by road, with 10% and 8% for water and rail respectively ([gov.uk](https://www.gov.uk/government/statistics/transport-statistics-great-britain-2025/transport-statistics-great-britain-2024-freight), chart 1)


---

## Road travel times

Paths below are relative to the project root.

The scripts in `arcgis/` use the following data:
- 2026 OS NGD Transport Network Road Link tiles, from EDINA Digimap (`data/raw/travel_time_computation/digimap_2026/transport_network`)
- 2026 OS NGD RAMI average speed tiles, from EDINA Digimap (`data/raw/travel_time_computation/digimap_2026/RAMI`)
- 2011 population-weighted MSOA centroids (`data/raw/shapefiles/PW_centroids_MSOA_2011/MSOA_Dec_2011_PWC_in_England_and_Wales.shp`)
- 2025 ITL1 regions shapefile (`data/raw/shapefiles/ITL1_JAN_2025_UK_BUC/ITL1_JAN_2025_UK_BUC.shp`)
- 2006 NUTS2 regions shapefile (`data/raw/shapefiles/NUTS_RG_20M_2006_3035.shp/NUTS_RG_20M_2006_3035.shp`)

For more details on the sources and contents, see the data README in docs > model_readmes

The scripts store intermediate geopackages and geodatabases in `data/temp/combined gpkgs` and `data/temp/GDBs`.

In each case, we take the version of the data available closest to our benchmark calibration year of 2011.

Note also the following about the Digimap data: 
- the Transport Network geopackages include information on Road Junctions and Road Nodes as well as Road Links - they are unnecessary for the travel time computation, so are unused.
- as well as this, the geopackages include other parts of the transport network: Streets, Ferries, Trains etc. The RAMI speed information is only given for Road Links, so I omit Streets (which are small, local, and overlap heavily with the road network). The public transport modes don't include times or speeds, instead just giving the network itself, so I exclude them - they are unlikely to help with multimodal time computation.
- we use the road network and recorded road speeds from May 2026 from EDINA Digimap, and pair them with 2011 commuting flows. This is not ideal, but getting the 2011 road network and recorded speeds is challenging so this appears the best option. An alternative would be to use an old road network from OSM and speed limits as speeds, but this is likely to be very inaccurate and lots of speed limits are missing. We rely on the road network and speeds not experiencing substantial changes between 2011-2026; we expect this to be the case.

The scripts in this folder rely on an ArcGIS installation, and are to be run in a python environment with arcpy installed (with the Network Analyst extension). The following versions are the ones being used:
- ArcGIS Pro: 3.6.0 (which the corresponding Network Analyst version)
- Python: 3.13.7 (run through the Python interpreter downloaded with ArcGIS Pro; for me, `c:\Program Files\ArcGIS\Pro\bin\Python\envs\arcgispro-py3\python.exe`)
- packages:
    - NumPy 2.2.0
    - pandas 2.3.0
    - openpyxl 3.1.5

The scripts run as follows:

**`digimap_00.py`** merges the Digimap Transport Network road link tiles (each of which are 100km x 100km, and form a grid over the UK) together to create a single file containing the road network data for all tiles covering England and nearby parts of Wales and Scotland, having taken only the variables relevant for the next two scripts. It then does the same for the Digimap RAMI data.

**`digimap_01.py`** prepares the data inputs for calculation of bilateral transport costs between MSOAs in England. It does the following:
    - removes restricted access roads from the network (to reflect the usable network, as well as for computational speed)
    - removes road links that are not open or temporarily closed (i.e. under construction, prospective, permanently closed)
    - removes disconnected fragments from the network, leaving only the largest connected component
    - joins the average recorded speeds (both at midday and rush hour) to each road link
    - calculates travel time on each link in each direction from its length and recorded average speed, both at midday and rush hour. If these speeds are unavailable, it uses the analogous speed in the opposite direction at that time; if this isn't available then the speed limit, and if this isn't available then a fallback option of 32kmh (20mph)
        - standard (midday) time uses average recorded speeds on weekdays between 12pm and 2pm in the relevant direction - this represents the relevant time for trade flows
        - rush hour time uses average recorded speeds on weekdays between 7am and 9am in the relevant direction - this represents the relevant time for commuting flows
    - adds flags for one-way restrictions to be incorporated into the travel time computation
    - reads in MSOA, ITL1 and NUTS2 centroids, computing them from the region shapefile in the latter two cases, and exports the straight-line distances between each pair of points for each (to be used as instruments) to `data/processed/planar distances`.
    - creates the network dataset, to then be used in digimap_02.py (done manually in ArcGIS)

**`digimap_02.py`** takes the ArcGIS network dataset from the previous file and uses it to calculate the fastest driving time using standard midday speeds between each directed pair of MSOA centroids, as well as NUTS2 centroids and ITL1 centroids. It also calculates the fastest driving time using rush hour speeds between each directed pair of MSOA centroids. The travel times (in minutes) and road distances (in meters) between each pair of locations are written to the `data/processed/travel times` folder. Specifically, it does the following:
    - sets up a general function to compute the travel times
    - runs it on each of the three sets of centroids at standard speeds, and the MSOA centroids at rush hour speeds, outputting sets of CSVs for each


**Note**: when running `digimap_02`, ensure to regenerate all blocks with the same network, so that there are no stale or mixed blocks from prior runs with different network settings. The blocks are only there so that if the code fails (eg due to memory issues) then some progress is saved, as well as for testing; otherwise we would run them all at once.

---

Decisions worth flagging throughout the digimap sequence:
- When we compute centroids of the NUTS2 regions (which we need to do since only the regions are provided), we specify that the centroid must lie within the region - this ensures they can snap to the road network without any problems
- We snap all centroids to a bi-directional road (to avoid hitting motorways directly, or one-directional dead ends), within 2km. All centroids snap successfully. We abstract from time spent accessing the network (i.e. assume getting to the network is instantaneous).
- Due to the necessity of a multimodal/non-road commute to/from the Isle of Wight or the Scilly Isles, the 19 MSOAs on these islands are dropped. We could do this with extra downloads of the ferry network and timetables from Digimap/timetable information from elsewhere - in particular with r5r it may be easier. However, for now we just use a single mode of transport and hence drop these.

Additional notes are given at the top of each script - please see these for some more context


---


## Public transport travel times

_**NOTE** - the scripts in the `r5r/` folder are very preliminary, messy and unused (as of 06/12/2026). They may be relevant for future work attempting to make the travel times multimodal, which is why I retain them. However, I spent little time on them and they are unlikely to run perfectly._

The scripts in `r5r/` use the following data:
- a November 2026 OpenStreetMap UK network extract, from Geofabrik (`united-kingdom-261111.osm.pbf`)
- bus timetables in GTFS format, from the Department for Transport Bus Open Data Service (`itm_all_gtfs.zip`)
- National Rail timetable data, from the National Rail Data Portal (`rail_timetable.zip`)
- Transport for London timetable data (`LULDLRTRAMRIVERCABLE FULL 09112026.zip`)
- 2011 population-weighted MSOA centroids (`PW_centroids_MSOA_2011.csv`)

The network extract and timetable files are in `data/raw/travel_time_computation/r5r`; the centroids are in `data/raw/model_estimation`. Prepared network and timetable files are stored in `data/processed/r5r`, with the London test inputs in its `clipped_data` subfolder. The test travel-time matrix is written to `data/processed/travel times/r5r MSOA times/r5r_travel_time_temp.csv`.

The main `r5r` function used for computing travel times, `travel_time_matrix()` (or alternatively `arrival_travel_time_matrix()`) requires GTFS feeds of all timetable data for the transit modes we use, and an OSM road network in .pbf form. We allow for the use of trains and buses, as well as all TfL services within London (e.g. the tube), and hence require three different GTFS feeds.

For more details on the sources and contents, see the data README (NOTE - need to find a place to put this!). Again, doing this with network data from closer to 2011 seems impossible - I couldn't find any timetable information in the appropriate format from any time other than the present. The scripts use R packages including `r5r`, `UK2GTFS` and `gtfstools`; `r5r` also requires Java.

The scripts in this folder compute the public transport travel time between each pair of MSOAs. They run as follows:

**`r5r_prep.r`** prepares the network and timetable data for the public transport travel time calculation. It does the following:
    - copies the OpenStreetMap network extract into the input folder
    - downloads the National Rail timetable and converts it to GTFS format; it also converts the TfL timetable to GTFS and copies the bus timetable, which is already in that format
    - validates the GTFS feeds; the script notes warnings for the bus and TfL feeds and errors in the rail feed, which need further investigation
    - temporarily clips the timetable feeds to a small area of London for testing, and copies the OpenStreetMap extract into the test input folder

**`r5r_run.r`** uses these inputs to calculate public transport travel times. The active code is a temporary London test; it does the following:
    - builds an `r5r` network from the test input folder
    - reads the MSOA centroids, converts their coordinates from British National Grid to latitude and longitude, and selects those in the test area
    - calculates travel times between these centroids using walking and public transport, for arrival at 9am on 16 November 2026
    - inspects some route information and exports the test travel time matrix to a CSV

The full-network calculation is not yet implemented, and the test results are not currently used in the parameter estimation.


---

## To-do list

There are some aspects of the travel time computation which would benefit from being improved. These are the following:

**Public transit travel times**

As mentioned at the top, we would like to finish and incorporate travel time computations using public transport, not just cars.

The best option I could find to do this was the `r5r` package in R. The main function, `travel_time_matrix()` (or alternatively `arrival_travel_time_matrix()`) requires GTFS feeds of all timetable data for the transit modes we use, and an OSM road network in .pbf form. The data folder contains these from November 2026, but I ran into memory issues when running it over the full UK network (allocating 24GB). A possible workaround would be to run it on Fabian (the LSE system), but r5r needs a Java installation which I don't know if Fabian can accomodate. Worth checking - there may be a workaround, or it might work fine anyway.

Note that the requirement for an OSM network, the fact that the only usable source of average recorded speed data I could find is the Digimap network data, and the fact that we cannot easily merge characteristics of edges on Digimap and OSM networks (mostly because they don't overlap well) means we can't easily do a proper multimodal travel time computation incorporating cars and transit, at least with actual road speeds. This is why we treat them separately - the intention would be to take the minimum of the two times.


**Turn restrictions**

Turn restrictions have not been incorporated (though will likely not change results much, particularly since we have accounted for one way restrictions) - the data for this is contained within the Digimap data but may require redownloading it with extra sections that I did not download for storage reasons (see documentation on OS NGD Transport [here](https://docs.os.uk/osngd/data-structure/transport) - we may need the Restriction feature type from RAMI, for example).


**Other minor things**

- maybe formalise the checking procedure at the end of digimap_02 that all entries exist and are non-negative (positive off the diagonal) - I do it but don't hard code it
- similarly maybe formalise the checking of the network properties at the start of digimap_02
- see if we can get the automation of the network creation to work! In particular, the major bug I had was that the automated version couldn't deal with the elevation fields - despite using the correct function call, it wouldn't incorporate the necessary ZELEV field into the built network that F_ELEV and T_ELEV provided the values for. Some elements of the network creation appear to have to be manually coded (specifically the configuration of the network, steps 5-11), but the remainder could possibly be automated. Unclear if this small convenience gain is worth the effort though.
- maybe merge the notes at the top of each script into this README (though I don't think we're missing much)
- get the travel times for a location to itself! For now they are all zero, but in the model we need them to not be zero, as then the trade and commuting cost are both zero. I will follow Balboni (2025) in doing this. Note that many papers (e.g. Redding & Sturm 2024, Heblich et al 2020, Monte et al 2018) leave out own-location travel times/distances from their parameter estimation, so this isn't an issue until we come to estimating the model.
- Assess the extent of historical network mismatch (i.e. does using the network from 2026 give very different times to what they would have been in 2011, given that this is when most of the other data comes from?) - however, I expect it to make hardly any difference especially given we only use driving times, and more importantly there is no real alternative especially given we want average recorded speeds rather than just speed limits or similar (Digimap is the only option, and only seems to give them for the current network)
