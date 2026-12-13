**********************************
* trade_cost_elasticity_NUTS2.do *
**********************************
*DESCRIPTION: this script estimates zeta, the elasticity of trade costs wrt travel time
*it reads in the trade flows from the PBL EUREGIO database from 2010, and the travel times from the Digimap solver output
*it then does the gravity estimation implied by the model, estimated using OLS and IV (instrumenting with planar distance)

*NOTES:
    *Trade = intermediate deliveries + all final-demand categories, across industries, and including goods and services
        *maybe we should do various different regressions with the NUTS2 data on just goods, just final goods, etc
            *however this is hard - the final goods demand is not split between goods and services, so we can only separate by intermediates vs final goods which might not be informative
        *this also isn't directly comparable with the ILT1 data, which is just goods
    *we use centroid to centroid times as our measure of time/distance, and the centroids are not population-weighted - there may be some inaccuracy induced by this
        *Monte et al (2018) use ton-miles divided by total tons shipped (see appendix D.1.3), which we don't have data for
        *where they are missing it, they estimate it using a regression of it on the Haversine distance between centroids for which both sets of data are available, and then extrapolate (but coefficient is 1.012)
        *using centroid-to-centroid road travel time seems like the best alternative given what we have
    *following e.g. Redding and Sturm (2024), we drop flows from regions to themselves in our estimation
    *the EUREGIO data exists from 2000-2010, so I use 2010 as the closest year to 2011 where the bulk of our data comes from
    *the 2010 data seems to use the 2006 classification of the NUTS2 regions (not clear but has the best match), hence why I use the 2006 shapefile to get the NUTS2 codes for the travel-time data
    *the IO data is very messy, with multiple tables in the same excel sheet, so the column/row numbers are hard-coded in the import statements
        *it consists of flows of intermediates and final-demand goods and services, both across industries
        *some of the final demand catgeories have missing values (e.g. consumption by government, inventory adjustment) - these are treated as zeros
    *less granular ITL1-level estimation is done in trade_cost_elasticity_ILT1.do, but this is more reliable (more observations, and possibly more holistic measure of trade flows)


*********************************
*please contact j.mcloughlin1@lse.ac.uk with any issues
*********************************






*** LOAD IN AND CLEAN THE DATA ***

*set cd and set up some temporary files for the intermediate steps.
cd "C:\Users\jpmcl\OneDrive\Documents\Economics\2026 Summer\Balboni RA\Code\BD WP code\model_local"
set type double
local io_data "model data/raw/trade_elasticity_estimation/PBL-EUREGIO-2000-2010-XLSB/xlsx conversions/RegionalIOtable_2010.xlsx"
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
tempfile trade_flows
save `trade_flows'





**** READ IN THE TRAVEL TIME DATA AT NUTS2 LEVEL ****

*now import the travel time data, which is in origin-destination long format, and keep only the relevant variables
import delimited using "model data/processed/travel times/NUTS2 times/NUTS2_2006_travel_cost_od_block_01.csv", varnames(1) case(lower) clear
keep originname destinationname total_time total_distance
rename originname origin
rename destinationname destination
rename total_time time_min
rename total_distance dist_meters

*we have 900 observations, i.e. 30 * 30 NUTS2 pairs, which is what we expect





**** MERGE THEM TOGETHER

*merge in the trade flows
*pairs with observations only for trade but not travel times (i.e. the ones in Wales, Scotland, NI) are excluded
*merge on the pair of origin and destination codes
merge 1:1 origin destination using `trade_flows', keep(master match)
assert _merge == 3
drop _merge
label variable time_min "Centroid-to-centroid road travel time (minutes)"
label variable dist_meters "Centroid-to-centroid road travel distance (metres)"
order origin destination time_min dist_meters trade_flow origin_name destination_name
sort origin destination





**** DO THE BASELINE OLS GRAVITY REGRESSION

*following e.g. Redding and Sturm (2024) we remove the zero-distance trips from a region to itself.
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
reghdfe ln_trade_flow ln_time, absorb(origin_id destination_id) vce(cluster origin_id destination_id)
estimates store gravity_time_ols





**** PLOT THE LOG-LOG RELATIONSHIP AFTER REMOVING FES

*Use the log-time gravity regression sample for both residualisations.
quietly reghdfe ln_trade_flow ln_time, absorb(origin_id destination_id) vce(cluster origin_id destination_id)
generate byte plot_sample = e(sample)

*Remove only origin and destination FEs from each variable.
quietly reghdfe ln_trade_flow if plot_sample, absorb(origin_id destination_id) residuals(ln_trade_flow_resid)
quietly reghdfe ln_time if plot_sample, absorb(origin_id destination_id) residuals(ln_time_resid)

*plot residualised quantities
twoway (scatter ln_trade_flow_resid ln_time_resid if plot_sample, mcolor(navy) msymbol(O)) (lfit ln_trade_flow_resid ln_time_resid if plot_sample, lcolor(maroon)), xtitle("Log travel time, net of origin and destination FEs") ytitle("Log trade value, net of origin and destination FEs") title("Trade and travel time within region fixed effects") legend(order(1 "Region pairs" 2 "Linear fit")) graphregion(color(white)) name(NUTS2_gravity_time_residuals, replace)

*export the graph to a pdf
graph export "estimation outputs/parameter_estimation/figures/trade_elasticity_residuals_NUTS2_2006.pdf", replace






**** IV GRAVITY REGRESSION: INSTRUMENT TRAVEL TIME WITH STRAIGHT-LINE DISTANCE

*Read the separate distance workbook without losing the existing analysis data.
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

*do the IV estimation and store results
ivregress 2sls ln_trade_flow i.origin_id i.destination_id (ln_time = ln_straight_line_dist), vce(cluster origin_id destination_id)
estimates store gravity_time_iv

*calculate a first stage F statistic for the regression table
quietly regress ln_time ln_straight_line_dist i.origin_id i.destination_id if e(sample), vce(cluster origin_id destination_id)
quietly test ln_straight_line_dist = 0
local first_stage_f = strtrim(string(r(F), "%9.3f"))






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
file open `results_table' using "estimation outputs/parameter_estimation/results/trade_elasticity_NUTS2_2006.tex", write replace text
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
file write `results_table' "F statistic & -- & `first_stage_f' \\" _n
file write `results_table' "Origin fixed effects & Yes & Yes \\" _n
file write `results_table' "Destination fixed effects & Yes & Yes \\" _n
file write `results_table' "\hline" _n
/* file write `results_table' "\multicolumn{3}{l}{\footnotesize Robust standard errors in parentheses.} \\" _n */
file write `results_table' "\multicolumn{3}{l}{\footnotesize \(^{*}\) p < 0.10, \(^{**}\) p < 0.05, \(^{***}\) p < 0.01.} \\" _n
file write `results_table' "\end{tabular}" _n
file write `results_table' "\end{table}" _n
file close `results_table'
