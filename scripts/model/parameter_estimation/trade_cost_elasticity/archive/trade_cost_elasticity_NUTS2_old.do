*NOTE - THIS VERSION HAS BEEN SUPERSEDED BY ONE WITH A CLEANER MERGE


**********************************
* trade_cost_elasticity_NUTS2.do *
**********************************
*DESCRIPTION: this script estimates zeta, the elasticity of trade costs wrt travel time
*it reads in the trade flows from the PBL EUREGIO database from 2010, and the travel times from the Digimap solver output
*it then does the gravity estimation implied by the model, both instrumented and not


*NOTES:
    *Trade = intermediate deliveries + all final-demand categories, across industries, and including goods and services
        *maybe we should do various different regressions with the NUTS2 data on just goods, just final goods, etc
            *however this is hard - the final goods demand is not split between goods and services, so we can only separate by intermediates vs final goods which might not be informative
        *this also isn't directly comparable with the ILT1 data, which is just goods
    *we use centroid to centroid times as our measure of time/distance, and the centroids are not population-weighted - there may be some inaccuracy induced by this
        *Monte et al (2018) use ton-miles divided by total tons shipped (see appendix D.1.3), which we don't have data for
        *where they are missing it, they estimate it using a regression of it on the Haversine distance between centroids for which both sets of data are available, and then extrapolate (but coefficient is 1.012)
        *using centroid-to-centroid road travel time seems like the best alternative given what we have
    *we need to deal with distances for own-flows! what is the travel time for these? Can we use some Head-Mayer-type formula for internal distance, adjusted to give internal travel time?
    *the EUREGIO data exists from 2000-2010, so I use 2010 as the closest year to 2011 where the bulk of our data comes from
        *the 2010 data seems to use the 2006 classification of the NUTS2 regions (not clear but has the best match), hence why I use the 2006 shapefile to get the NUTS2 codes for the travel-time data
    *the IO data is very messy, with multiple tables in the same excel sheet, so the column/row numbers are hard-coded in the import statements
        *it consists of flows of intermediates and final-demand goods and services, both across industries
        *some of the final demand catgeories have missing values (e.g. consumption by government, inventory adjustment) - these are treated as zeros
    *a lot of the work in the reading in the travel time data could be saved if we indexed OD pairs by code in the travel time computation
        *redo this and simplify the code!




*** LOAD IN AND CLEAN THE DATA ***

*set cd and set up some temporary files for the intermediate steps.
* cd "C:\Users\jpmcl\OneDrive\Documents\Economics\2026 Summer\Balboni RA\Code\BD WP code"
cd "C:\Users\jpmcl\OneDrive\Documents\Economics\2026 Summer\Balboni RA\Code\BD WP code\model_local"
set type double
* local io_data "data/input/trade elasticity/PBL-EUREGIO-2000-2010-XLSB/xlsx conversions/RegionalIOtable_2010.xlsx"
local io_data "model data/raw/trade_elasticity_estimation/PBL-EUREGIO-2000-2010-XLSB/xlsx conversions/RegionalIOtable_2010.xlsx"
* tempfile origins destination_names intermediate final_demand
tempfile origins destination_names intermediate final_demand

*Rows 9-3732 of the sheet are supplying industry x region pairs (the value-added block below is excluded)
*Read their region codes, names and industry codes separately from the values.
*this block collects the origin region x industry pairs from the UK, for later merging 
import excel using "`io_data'", sheet("2010") cellrange(C9:E3732) allstring clear
rename C origin
rename D origin_name
rename E industry
generate long source_row = _n
keep if substr(origin, 1, 2) == "UK"
bysort origin: assert _N == 14
save `origins'
    *the tempfile origins contains the row number for every UK origin x industry pair, which will be used for later merging

*Keep a region-name lookup for the destination labels, which will be used later
keep origin origin_name
duplicates drop
rename origin destination
rename origin_name destination_name
isid destination
save `destination_names'
    *the tempfile destination_names just gives the name and code for each NUTS2 region in the UK, again for later merging

*from the sheet:
    *columns containing intermediate-demand flows to UK regions are DJK:EDH (37 regions x 14 industries).
    *columns containing final-demand flows to UK regions are FTJ:FZA (37 regions x 4 categories).
    *row 5 holds destination codes; rows 6-8 contain other destination labels.
*this loop goes through both the intermediate and final goods values for trade to the UK

foreach block in intermediate final_demand {
    if "`block'" == "intermediate" local cells "DJK5:EDH3732"
    if "`block'" == "final_demand" local cells "FTJ5:FZA3732"

    *load in the appropriate part of the data
    import excel using "`io_data'", sheet("2010") cellrange(`cells') allstring clear

    *rename columns using their destination code - go through all variables, extract their region and rename the variable as region_columnnumber, where columnnumber distinguishes between the different industries/final demand categories
    local regions ""
    local column = 0
    foreach variable of varlist _all {
        local region = strtrim(`variable'[1])
        assert substr(`variable'[1], 1, 2) == "UK" in 1
        local regions `regions' `region'
        local ++column
        rename `variable' `region'_`column'
    }

    *remove header rows, after getting the unique list of regions for later use
    local regions : list uniq regions
    drop in 1/4

    *now merge in the origin x industry pairs on source_row with the origins tempfile, then keep only the UK ones (i.e. the ones that match)
    generate long source_row = _n
    merge 1:1 source_row using `origins', keep(match) nogen

    *sum over purchasing industries (IO) or final-demand categories (FD).
    *i.e. this gets the sum over all inward flows to a given NUTS2 region (running through the list of regions made above)
    foreach region of local regions {
        destring `region'_*, replace
        egen double flow`region' = rowtotal(`region'_*)
        *note that in the case of final_demand, where some categories are missing, the missings are treated as 0 by rowtotal
    }
    keep origin origin_name flow*

    *note that we have so far only summed over the different types of good entering a region, not the different types of good leaving a region - this is what we do now
    *sum over supplying industries (i.e. all rows sharing the same origin and origin_name)
    collapse (sum) flow*, by(origin origin_name)
    *now reshape to long format, with one row per origin-destination pair
    reshape long flow, i(origin origin_name) j(destination) string

    *tidy up and save the data into tempfiles
    rename flow `block'
    isid origin destination
    if "`block'" == "intermediate" save `intermediate'
    if "`block'" == "final_demand" save `final_demand'

}


*sum intermediate deliveries and final-demand deliveries for each pair to get total OD trade flows
use `intermediate', clear
merge 1:1 origin destination using `final_demand', assert(match) nogen
assert !missing(intermediate, final_demand)
generate double trade_flow = intermediate + final_demand

*reintroduce names using the destination-name lookup, then tidy up
merge m:1 destination using `destination_names', assert(match) nogen
keep origin destination trade_flow origin_name destination_name
label variable origin "Origin NUTS2 code (2010 classification)"
label variable destination "Destination NUTS2 code (2010 classification)"
label variable origin_name "Origin NUTS2 region name"
label variable destination_name "Destination NUTS2 region name"
label variable trade_flow "2010 IO intermediate plus final-demand flows (source units)"
replace origin_name = subinstr(origin_name, "_", " ", .)
replace destination_name = subinstr(destination_name, "_", " ", .)
order origin destination trade_flow origin_name destination_name
sort origin destination
*we have 1369 (i.e. 37 * 37) origin-destination pairs

*Retain trade data for the subsequent travel-time merge, as in the ITL1 do-file.
* tempfile trade_flows
tempfile trade_flows
save `trade_flows'





**** READ IN THE TRAVEL TIME DATA AT NUTS2 LEVEL ****

*the 2006 NUTS2 shapefile uses slightly different names than the 2010 EUREGIO trade workbook, but the same codes
*however, the export of the travel time data uses 2006 names, not codes
*for now, create a lookup which gives for each code the 2006 name it has in the travel time data (i.e. the original NUTS2 shapefile)
*we only need to do this for the 30 NUTS2 regions in England, as these are the ones our travel time data covers
* tempfile region_lookup origin_lookup destination_lookup
tempfile region_lookup origin_lookup destination_lookup
clear
input str90 travel_name str4 region_code
"Bedfordshire and Hertfordshire" "UKH2"
"Berkshire, Buckinghamshire and Oxfordshire" "UKJ1"
"Cheshire" "UKD2"
"Cornwall and Isles of Scilly" "UKK3"
"Cumbria" "UKD1"
"Derbyshire and Nottinghamshire" "UKF1"
"Devon" "UKK4"
"Dorset and Somerset" "UKK2"
"East Anglia" "UKH1"
"East Yorkshire and Northern Lincolnshire" "UKE1"
"Essex" "UKH3"
"Gloucestershire, Wiltshire and Bristol/Bath area" "UKK1"
"Greater Manchester" "UKD3"
"Hampshire and Isle of Wight" "UKJ3"
"Herefordshire, Worcestershire and Warwickshire" "UKG1"
"Inner London" "UKI1"
"Kent" "UKJ4"
"Lancashire" "UKD4"
"Leicestershire, Rutland and Northamptonshire" "UKF2"
"Lincolnshire" "UKF3"
"Merseyside" "UKD5"
"North Yorkshire" "UKE2"
"Northumberland and Tyne and Wear" "UKC2"
"Outer London" "UKI2"
"Shropshire and Staffordshire" "UKG2"
"South Yorkshire" "UKE3"
"Surrey, East and West Sussex" "UKJ2"
"Tees Valley and Durham" "UKC1"
"West Midlands" "UKG3"
"West Yorkshire" "UKE4"
end
*Check that each travel-file name identifies exactly one region code, and vice versa.
isid travel_name
isid region_code
save `region_lookup'

*Make two copies of the lookup, with variable names matching each side of an OD pair.
*The origin copy adds the supplying region code; the destination copy adds the
*receiving region code. Both are needed because each OD pair contains two names.
rename travel_name origin_name
rename region_code origin
save `origin_lookup'
use `region_lookup', clear
rename travel_name destination_name
rename region_code destination
save `destination_lookup'


*now import the travel time data, which is in origin-destination long format, and keep only the relevant variables
import delimited using "model data/processed/travel times/NUTS2 times/full_NUTS2_2006_travel_cost_od_block_01.csv", varnames(1) case(lower) clear
keep originname destinationname total_time total_distance
*Use the variable names expected by the trade merge and regressions below.
rename originname origin_name
rename destinationname destination_name
rename total_time time_min
rename total_distance dist_meters

*Attach the NUTS codes using names. Each region occurs in many trips, while
*its lookup entry is unique, hence m:1. Stop if any name fails to match.
*The later trade merge uses these codes rather than differently formatted names.
merge m:1 origin_name using `origin_lookup', assert(match) nogen
merge m:1 destination_name using `destination_lookup', assert(match) nogen

*we have 900 observations, i.e. 30 * 30 NUTS2 pairs, which is what we expect





**** MERGE THEM TOGETHER

*merge in the trade flows
*pairs with observations only for trade but not travel times (i.e. the ones in Wales, Scotland, NI) are excluded
*we merge on the codes, not the names - this was the point of the homogenisation above
merge 1:1 origin destination using `trade_flows', keep(master match)
assert _merge == 3
drop _merge
label variable time_min "Centroid-to-centroid road travel time (minutes)"
label variable dist_meters "Centroid-to-centroid road travel distance (metres)"
order origin destination time_min dist_meters trade_flow origin_name destination_name
sort origin destination





**** DO THE BASELINE OLS GRAVITY REGRESSION

*TODO: within-region travel costs need to be dealt with more appropriately.
*For now, remove zero-distance trips from a region to itself.
*A centroid-to-itself trip has zero distance even though actual trade within
*the region involves travel; it is not an estimate of within-region costs.
drop if origin == destination

*generate the logged variables
generate double ln_trade_flow = ln(trade_flow)
generate double ln_time = ln(time_min)
label variable ln_trade_flow "Log trade value"
label variable ln_time "Log road travel time"

*get numeric identifiers for the origin and destination fixed effects.
egen origin_id = group(origin)
egen destination_id = group(destination)

*do the regression
reghdfe ln_trade_flow ln_time, absorb(origin_id destination_id) vce(robust)
estimates store gravity_time_ols

*collect up the slope and implied elasticity for use in the residuals plot
local slope_note = strtrim(string(_b[ln_time], "%9.3f"))
local elasticity_note = strtrim(string(_b[ln_time] / -3, "%9.3f"))

*RESULTS:
*coefficient = -1.283 (p = 0.000)
*R^2 = 0.844; adj. R^2 = 0.843
*With sigma = 4, the implied trade-cost elasticity is the slope / -3 = 0.428





**** PLOT THE LOG-LOG RELATIONSHIP AFTER REMOVING FES

*Use the log-time gravity regression sample for both residualisations.
quietly reghdfe ln_trade_flow ln_time, absorb(origin_id destination_id) vce(robust)
generate byte plot_sample = e(sample)

*Remove only origin and destination FEs from each variable.
quietly reghdfe ln_trade_flow if plot_sample, absorb(origin_id destination_id) residuals(ln_trade_flow_resid)
quietly reghdfe ln_time if plot_sample, absorb(origin_id destination_id) residuals(ln_time_resid)

*plot residualised quantities
twoway (scatter ln_trade_flow_resid ln_time_resid if plot_sample, mcolor(navy) msymbol(O)) (lfit ln_trade_flow_resid ln_time_resid if plot_sample, lcolor(maroon)), xtitle("Log travel time, net of origin and destination FEs") ytitle("Log trade value, net of origin and destination FEs") title("Trade and travel time within region fixed effects") legend(order(1 "Region pairs" 2 "Linear fit")) note("Slope = `slope_note'; implied trade-cost elasticity w.r.t. travel time (slope / (1 - 4)) = `elasticity_note'") graphregion(color(white)) name(NUTS2_gravity_time_residuals, replace)

*export the graph to a pdf
* graph export "data/output/full_trade_elasticity_residuals_NUTS2_2006.pdf", replace
* graph export "data/processed/results/full_trade_elasticity_residuals_NUTS2_2006.pdf", replace
graph export "estimation outputs/parameter_estimation/figures/full_trade_elasticity_residuals_NUTS2_2006.pdf", replace






**** IV GRAVITY REGRESSION: INSTRUMENT TRAVEL TIME WITH STRAIGHT-LINE DISTANCE

*Read the separate distance workbook without losing the existing analysis data.
* tempfile straight_line_distances
tempfile straight_line_distances
preserve
import excel using "model data/processed/planar distances/NUTS2_2006_straight_line_distances.xlsx", sheet("distances") firstrow clear
isid origin destination
assert !missing(straight_line_dist_meters) & straight_line_dist_meters >= 0
save `straight_line_distances'
restore

*Join on NUTS codes, excluding distance-only self-pairs already dropped above.
merge 1:1 origin destination using `straight_line_distances', keep(master match)
assert _merge == 3
drop _merge
generate double ln_straight_line_dist = ln(straight_line_dist_meters) if straight_line_dist_meters > 0 & !missing(straight_line_dist_meters)
label variable straight_line_dist_meters "Centroid-to-centroid straight-line distance (metres)"
label variable ln_straight_line_dist "Log straight-line distance"

*2SLS: log travel time is endogenous; log straight-line distance is used as its instrument (as standard)
*Identification assumes distance affects trade only through travel time, conditional on these FEs
ivregress 2sls ln_trade_flow i.origin_id i.destination_id (ln_time = ln_straight_line_dist), vce(robust)
estimates store gravity_time_iv

*RESULTS:
*coefficient = -1.302 (p = 0.000)
*R^2 = 0.844
*with sigma = 4, the implied trade-cost elasticity is the slope / -3 = 0.434


**** EXPORT OLS AND IV RESULTS AS A LATEX TABLE ****
foreach model in ols iv {
    estimates restore gravity_time_`model'
    local b_`model' = strtrim(string(_b[ln_time], "%9.3f"))
    local se_`model' = strtrim(string(_se[ln_time], "%9.3f"))
    local n_`model' = strtrim(string(e(N), "%12.0fc"))
    local r2_`model' = strtrim(string(e(r2), "%9.3f"))
    quietly test ln_time = 0
    local p_value = r(p)
    if !missing(`p_value') {
        if `p_value' < 0.01 local b_`model' "`b_`model''\(^{***}\)"
        else if `p_value' < 0.05 local b_`model' "`b_`model''\(^{**}\)"
        else if `p_value' < 0.10 local b_`model' "`b_`model''\(^{*}\)"
    }
}
tempname results_table
file open `results_table' using "estimation outputs/parameter_estimation/results/full_trade_elasticity_NUTS2_2006.tex", write replace text
file write `results_table' "\begin{table}[htbp]" _n
file write `results_table' "\centering" _n
file write `results_table' "\begin{tabular}{lcc}" _n
file write `results_table' "\hline" _n
file write `results_table' " & OLS & IV \\" _n
file write `results_table' "\hline" _n
file write `results_table' "Log road travel time & `b_ols' & `b_iv' \\" _n
file write `results_table' " & (`se_ols') & (`se_iv') \\" _n
file write `results_table' "\hline" _n
file write `results_table' "Observations & `n_ols' & `n_iv' \\" _n
file write `results_table' "\(R^2\) & `r2_ols' & `r2_iv' \\" _n
file write `results_table' "Origin fixed effects & Yes & Yes \\" _n
file write `results_table' "Destination fixed effects & Yes & Yes \\" _n
file write `results_table' "\hline" _n
file write `results_table' "\multicolumn{3}{l}{\footnotesize Robust standard errors in parentheses.} \\" _n
file write `results_table' "\multicolumn{3}{l}{\footnotesize \(^{*}\) p < 0.10, \(^{**}\) p < 0.05, \(^{***}\) p < 0.01.} \\" _n
file write `results_table' "\end{tabular}" _n
file write `results_table' "\end{table}" _n
file close `results_table'
