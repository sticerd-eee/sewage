# Data sources

This document describes the data used to estimate the model and its parameters.

Any issues, please contact j.mcloughlin1@lse.ac.uk

---

Reference for datasets used by `scripts/model`. Unless otherwise stated, locations are relative to the project root. Shapefile components and Digimap tiles are grouped by dataset.

## Model estimation and preliminary processing

| Dataset / file | Location from project root | Source | Use in code |
| --- | --- | --- | --- |
| `OD_matrix_NSSEC_2011_MSOA.csv` | `data/raw/model_estimation/` | Origin-destination commuting flows from the 2011 Census, at the MSOA level, by NS-SEC, including those with quasi-workplaces. Downloaded [here](https://wicid.ukdataservice.ac.uk/cider/wicid/downloads.php) - the relevant file is **WU05BUK_msoa**. | `preliminary_processing.do` keeps English origin–destination flows and groups NS-SEC categories into high/mid/low. The tidy output feeds MATLAB and both Fréchet estimators. |
| `PW_centroids_MSOA_2011.csv` | `data/raw/model_estimation/` | ONS (December 2011) population-weighted centroids of 2011 MSOAs in England and Wales. Downloaded [here](https://geoportal.statistics.gov.uk/datasets/c0e3f920e20e41b3a994dd7fc7333c91_0/explore?location=52.839929%2C-2.434892%2C7). | `preliminary_processing.do` selects the model's MSOAs. `r5r_run.r` reads the raw CSV and converts British National Grid coordinates to WGS84 routing endpoints. |
| `postcode_lookup_2011.csv` | `data/raw/model_estimation/` | ONS (December 2011)postcode-to-2011-OA/LSOA/MSOA/LAD lookup; downloaded [here](https://geoportal.statistics.gov.uk/datasets/797715a33bf54ba2885e1e20d04c5513/about) | `preliminary_processing.do` matches property transaction postcodes to MSOAs. |
| `price_paid.csv` | `data/raw/model_estimation/` | HM Land Registry Price Paid Data, downloaded [here](https://www.gov.uk/government/statistical-data-sets/price-paid-data-downloads) | `preliminary_processing.do` estimates MSOA housing-price fixed effects, used as housing-cost proxies by `inversion.m`. |
| `MSOA_2011_EW_BGC_V3.shp` and components | `data/raw/shapefiles/MSOA_shapefile_2011/` | ONS 2011 MSOA generalised/clipped boundaries V3; downloaded [here](https://hub.arcgis.com/maps/9338212abc324a209bb49d2047922ea0/about) (I think - ArcGIS hub down when I checked) | `inversion.m` passes boundaries to `MSOAMAPIT.m` to map amenities and wages (i.e. only used for mapping). |
| `SAM_MSOA_DEC_2011_EW.csv` | `data/raw/model_estimation/` | Land area measurements for 2011 MSOAs; downloaded (as a .zip file with other files too) from [here](https://open-geography-portalx-ons.hub.arcgis.com/datasets/c842615ec98b44209b655dd74a19dbdd/about) | Used by `inversion.m` to recover fundamental amenities following Ahlfeldt et al (2015) |
<!-- | `OD_matrix_NSSEC_2011_MSOA_qwp_excl.csv` | **Not currently supplied** | 2011 Census **WU05AUK_msoa**, identified by the original project's codebook; [UK Data Service/WICID][census]. | Comparison of flows excluding quasi-workplaces at the end of `preliminary_processing.do`; not required by its main processing section. | -->

The only data source here which is not publicly available is the `OD_matrix_NSSEC_2011_MSOA.csv` file. This is obtained from WICID (i.e. the UK Data Service) using an LSE login, then going to the section titled '2011 Census United Kingdom - Safeguarded' and downloading the 'WU05BUK_msoa' file.

## Housing expenditure shares

| Dataset / file | Location from project root | Source | Use in code |
| --- | --- | --- | --- |
| `familyspendingworkbook4expenditurebyhouseholdcharacteristics.xlsx` | `data/raw/beta_estimation/` | ONS Family Spending Workbook 4, financial year ending 2019; [download](https://www.ons.gov.uk/peoplepopulationandcommunity/personalandhouseholdfinances/expenditure/datasets/familyspendingworkbook4expenditurebyhouseholdcharacteristic/fye2001tofye2019). | In the old version, `beta_estimation.do` reads table A22 and estimates beta with that: it has now been superseded by the 2011 data below |
| `a22final2011_tcm77-282470.xls` | `data/raw/beta_estimation/` | Table A22 from ONS Family Spending Workbook 4, financial year ending 2011; [download](https://webarchive.nationalarchives.gov.uk/ukgwa/20160204094749/http:/ons.gov.uk/ons/rel/family-spending/family-spending/family-spending-2012-edition/rft---table-a22.xls) (as stated in the Annex sheet of the file above). | `beta_estimation.do` reads the table and writes estimates to `output/parameter_estimation/results/beta_estimates.csv`. |
| `NS-SEC classifications.xls` | `data/raw/beta_estimation/` | ONS [NS-SEC classifications](https://www.ons.gov.uk/methodology/classificationsandstandards/otherclassifications/thenationalstatisticssocioeconomicclassificationnssecrebasedonsoc2010). | Reference for the mapping to three skill groups; the mapping is coded in `beta_estimation.do`. |
| `table26final2011_tcm77-284617.xls` | `data/raw/beta_estimation/` | Table 2.6 (Housing expenditure by socio-economic classification of household reference person) from ONS Family Spending Workbook 4, 2011; [download](https://webarchive.nationalarchives.gov.uk/ukgwa/20160204094749/http:/ons.gov.uk/ons/rel/family-spending/family-spending/family-spending-2012-edition/rft---table-2-6.xls) (as stated in the Annex sheet of the first file) | `beta_estimation_alt.do` reads the file and writes estimates to `output/parameter_estimation/results/beta_estimates_alt.csv`. |

## Digimap road travel and trade-cost estimation

| Dataset / file | Location from project root | Source | Use in code |
| --- | --- | --- | --- |
| OS NGD Transport Network Road Link tiles (`*.gpkg`) | `data/raw/travel_time_computation/digimap_2026/transport_network/TN_<tile>/*/` | Ordnance Survey via EDINA Digimap, downloaded [here](https://digimap.edina.ac.uk/); gives data for May 2026. We manually download a set of 100km x 100km tiles that cover England and nearby areas (by entering the tile prefix into the 'Use Tile Name' filter) - for the mapping from tile prefix to geography, see [here](https://docs.os.uk/os-downloads/products/land-and-terrain-portfolio/os-terrain-5/os-terrain-5-overview/the-national-grid). | `digimap_00.py` merges Road Link layers; `digimap_01.py` prepares the road network and `digimap_02.py` computes bilateral road times/distances. |
| OS NGD RAMI speed tiles (`*.gpkg`) | `data/raw/travel_time_computation/digimap_2026/RAMI/RAMI_<tile>/*/` | Ordnance Survey via EDINA Digimap, downloaded [here](https://digimap.edina.ac.uk/); gives data for May 2026. Again we download tiles separately and merge them. | `digimap_00.py` merges Average And Indicative Speed layers; `digimap_01.py` uses directional speeds and speed limits to construct road travel costs. |
| `MSOA_Dec_2011_PWC_in_England_and_Wales.shp` and components | `data/raw/shapefiles/PW_centroids_MSOA_2011/` | ONS (December 2011) population-weighted centroids of 2011 MSOAs in England and Wales. Downloaded [here](https://geoportal.statistics.gov.uk/datasets/c0e3f920e20e41b3a994dd7fc7333c91_0/explore?location=52.839929%2C-2.434892%2C7). | `digimap_01.py` filters/projects MSOA routing points and calculates straight-line distances. These points feed MSOA travel times used in Fréchet estimation. |
| `ITL1_JAN_2025_UK_BUC.shp` and components | `data/raw/shapefiles/ITL1_JAN_2025_UK_BUC/` | Shapefile of ONS January 2025 ITL1 boundaries, UK BUC, downloaded [here](https://geoportal.statistics.gov.uk/datasets/ons::international-territorial-level-1-january-2025-boundaries-uk-buc/explore?location=54.239384%2C-2.372201%2C6). | `digimap_01.py` uses supplied `BNG_E`/`BNG_N` coordinates to compute centroids for ITL1 routing points and straight-line distances. |
| `NUTS_RG_20M_2006_3035.shp` and components | `data/raw/shapefiles/NUTS_RG_20M_2006_3035.shp/` | Shapefile of European NUTS2 regions, downloaded from Eurostat GISCO [here](https://ec.europa.eu/eurostat/web/gisco/geodata/statistical-units/territorial-units-statistic), 2006 NUTS boundaries, 1:20 million, EPSG:3035. | `digimap_01.py` selects English NUTS2 polygons and creates inside-polygon centroids for routing and straight-line distances. |
| `2019interregionaltradeuk.xlsx` | `data/raw/trade_elasticity_estimation/` | ONS 2019 interregional trade in goods and services for ITL1 regions in the UK, downloaded from [here](https://www.ons.gov.uk/businessindustryandtrade/internationaltrade/datasets/interregionaltradeingoodsandservicesuk). | `trade_cost_elasticity_ILT1.do` reads all-industry goods flows from sheet `Table 3 ITL1 Industry TiG` for gravity estimation. |
| `RegionalIOtable_2010.xlsx` | `data/raw/trade_elasticity_estimation/PBL-EUREGIO-2000-2010-XLSB/xlsx conversions/` | Input-output flows across 2006 NUTS2 regions in Europe, from the PBL EUREGIO database 2000–2010; this is the 2010 file, manually converted from the `RegionalIOtable_2010.xlsb` in the parent folder downloaded from [here](https://data.europa.eu/data/datasets/pbl-euregio-database-2000-2010?locale=en), CC-BY 4.0. | `trade_cost_elasticity_NUTS2.do` reads sheet `2010` to construct bilateral intermediate/final-demand trade flows. |

The only files here which are not publicly available are the OS NGD Transport Network and RAMI data from EDINA Digimap. These data are accessible with an LSE account (as stated e.g. [here](https://www.lse.ac.uk/library/collection-highlights/data-and-statistics)), and usage requires signature of two License Agreements: the Ordnance Survey Collection and the OS National Geographic Database Collection (both of which permit the use of the data for Educational Use, including research, and require acknowledgement of copyright etc.)
- in particular, the following must be included in the output: "© Crown copyright and database rights "year" Ordnance Survey (AC0000851941)", and "©Crown copyright and database rights "year" Land & Property Services VARCA 100531", where "year" is the current year.



## r5r public-transport travel

`NOTE: the r5r computation is in progress and this will be updated`

Raw inputs are in `data/raw/travel_time_computation/r5r/`; prepared files are in `data/processed/r5r/`, with clipped test inputs in `data/processed/r5r/clipped_data/`.

| Dataset / file | Location from project root | Source | Use in code |
| --- | --- | --- | --- |
| `united-kingdom-261111.osm.pbf` | Raw input in `data/raw/travel_time_computation/r5r/`; copies in `data/processed/r5r/` and `data/processed/r5r/clipped_data/` | [Geofabrik / OpenStreetMap UK extract][osm]. Filename indicates 11 November 2026; original README records download on 13 November 2026. | `r5r_prep.r` copies the extract to both processed folders; `r5r_run.r` uses the clipped-data folder for the London test network. |
| `itm_all_gtfs.zip` | Raw input in `data/raw/travel_time_computation/r5r/`; copies in `data/processed/r5r/` and `data/processed/r5r/clipped_data/` | [DfT Bus Open Data Service][bus]; download date unrecorded. | `r5r_prep.r` copies, validates and clips the GTFS; `r5r_run.r` builds the test network and reads full-feed route metadata. |
| `rail_timetable.zip` → `rail_timetable_GTFS.zip` | Raw archive in `data/raw/travel_time_computation/r5r/`; converted GTFS in `data/processed/r5r/` and clipped GTFS in `data/processed/r5r/clipped_data/` | [National Rail Data Portal][rail], static timetable feed; downloaded and converted by `r5r_prep.r` using UK2GTFS. | Rail timetables for GTFS validation/clipping, test-network construction and route inspection. |
| `LULDLRTRAMRIVERCABLE FULL 09112026.zip` → `tfl_timetable_GTFS.zip` | Raw archive in `data/raw/travel_time_computation/r5r/`; converted GTFS in `data/processed/r5r/` and clipped GTFS in `data/processed/r5r/clipped_data/` | [TfL journey-planner timetable feed][tfl], selected archive dated 9 November 2026; converted by `r5r_prep.r` using UK2GTFS. | TfL timetables for GTFS validation/clipping, test-network construction and route inspection. |

The active `r5r_run.r` routing calculation is a London test; the full-network build is commented out. Its `network.dat` and MapDB files are generated caches of the OSM/GTFS inputs, rather than separate source datasets. The test output is `data/processed/travel times/r5r MSOA times/r5r_travel_time_temp.csv`; r5r results are not currently imported by the estimation scripts.

All data here is publicly available. The rail timetable requires a NDRP account, which is free to make.

## Generated data read by later scripts

These are produced by the code from the sources above. Locations are relative to the project root; a listed output may need to be generated before it can be read.

| File / dataset | Location from project root | Source / producer | Use in code |
| --- | --- | --- | --- |
| `OD_matrix_NSSEC_2011_MSOA_tidy.csv` | `data/processed/model_estimation/` | `preliminary_processing.do`, from Census WU05BUK flows. | `inversion.m` and the Fréchet scripts read grouped commuting flows. |
| `PW_centroids_MSOA_2011_tidy.csv` | `data/processed/model_estimation/` | `preliminary_processing.do`, from the raw centroid CSV. | The coordinate-based distance calculation in `inversion.m` is commented out. |
| `msoa_fixed_effects.csv` | `data/processed/model_estimation/` | `preliminary_processing.do`, from Price Paid Data and the postcode lookup. | `inversion.m` reads housing-cost proxies. |
| `places_lookup.csv` | `data/processed/model_estimation/` | `preliminary_processing.do`, from the commuting flows. | A lookup for the MSOAs used in the analysis |
| `postcode_lookup_2011.dta` | `data/temp/` | `preliminary_processing.do`, from the postcode CSV. | Intermediate lookup for its property-transaction merge. |
| `parameters.mat` | `data/temp/` | `master.m`, using values set in the script. | Loaded by `inversion.m`; estimated parameter outputs are not automatically imported (NEED TO FIX - will do asap) |
| `transport_network.gpkg`, `RAMI.gpkg` | `data/temp/combined gpkgs/` | `digimap_00.py`, merging the downloaded OS tiles. | `digimap_01.py` reads road links and speed attributes. |
| `data_inputs.gdb`, `rd_network.gdb` | `data/temp/GDBs/` | `digimap_01.py`, from roads, speeds and centroid/regional geography inputs. | `digimap_02.py` reads prepared routing points and the road network. |
| `travel_cost_od_block_*.csv` | `data/processed/travel times/MSOA times/` | `digimap_02.py`, midday MSOA road-network solutions. | The midday Fréchet scripts read road travel times and distances. |
| `rush_hour_travel_cost_od_block_*.csv` | `data/processed/travel times/MSOA rush hour times/` | `digimap_02.py`, rush-hour MSOA road-network solutions. | The rush-hour Fréchet scripts read road travel times and distances. |
| `MSOA_straight_line_distances.csv` | `data/processed/planar distances/` | `digimap_01.py`, from MSOA centroid coordinates. | Distance instruments in the Fréchet scripts. |
| `itl1_travel_cost_od_block_01.csv` | `data/processed/travel times/ITL1 times/` | `digimap_02.py`. | `trade_cost_elasticity_ILT1.do` reads ITL1 road travel measures. |
| `ITL1_straight_line_distances.xlsx` | `data/processed/planar distances/` | `digimap_01.py`. | `trade_cost_elasticity_ILT1.do` reads distance instruments. |
| `NUTS2_2006_travel_cost_od_block_01.csv` | `data/processed/travel times/NUTS2 times/` | `digimap_02.py`. | `trade_cost_elasticity_NUTS2.do` reads NUTS2 road travel measures. |
| `NUTS2_2006_straight_line_distances.xlsx` | `data/processed/planar distances/` | `digimap_01.py`. | `trade_cost_elasticity_NUTS2.do` reads distance instruments. |
| `msoa_spill_exposure.csv` | `data/processed/model_estimation/` | `scripts/R/06_analysis_datasets/msoa_spill_exposure.R`, from the spill pipeline and Census 2021 postcode resident counts. | Spill exposure keyed on `msoa11cd`. No model script reads it. `docs/reports/2026-12-22-001-recovered-amenities-spills.qmd` and `docs/reports/2026-12-23-001-recovered-amenities-spills-summary.qmd` join it to the recovered amenities. |
| `msoa_characteristics.csv` | `data/processed/model_estimation/` | `scripts/R/06_analysis_datasets/msoa_characteristics.R`, from the population-weighted centroids, the 2011 Census housing stock, and river, coast and elevation data. | District, land area, housing shares and geography keyed on `msoa11cd`. No model script reads it. The same reports use it for controls. |

Parameter-estimation tables and figures are written under `output/parameter_estimation/results/` and `output/parameter_estimation/figures/`; model maps and figures are written under `output/model_estimation/`.


[osm]: https://download.geofabrik.de/europe/united-kingdom.html
[bus]: https://data.bus-data.dft.gov.uk/timetable/download/
[rail]: https://opendata.nationalrail.co.uk/
[tfl]: https://tfl.gov.uk/tfl/syndication/feeds/journey-planner-timetables.zip
