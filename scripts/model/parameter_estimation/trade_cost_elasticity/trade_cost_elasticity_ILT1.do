*********************************
* trade_cost_elasticity_ILT1.do *
*********************************
*DESCRIPTION: this script estimates zeta, the elasticity of trade costs wrt travel time
*it reads in the trade flows from the UK 2019 ILT1-level data, and the travel times from the Digimap solver output
*it then does the gravity estimation implied by the model, estimated using OLS and IV (instrumenting with planar distance)

*NOTES:
    *IMPORTANT: more granular NUTS2-level estimation is done in trade_cost_elasticity_NUTS2.do, with arguably better data. The analysis in this script therefore constitutes at best a robustness check
    *we use centroid to centroid times as our measure of time/distance, and the centroids are not population-weighted - there may be some inaccuracy induced by this
        *Monte et al (2018) use ton-miles divided by total tons shipped (see appendix D.1.3), which we don't have data for
        *where they are missing it, they estimate it using a regression of it on the Haversine distance between centroids for which both sets of data are available, and then extrapolate (but coefficient is 1.012)
        *using centroid-to-centroid road travel time seems like the best alternative given what we have
    *this isn't directly comparable with the NUTS2 data, which is goods and services - this is just goods
        *maybe do various different regressions with the NUTS2 data on just goods, just final goods, etc

*********************************
*please contact j.mcloughlin1@lse.ac.uk with any issues
*********************************




**** PREPARE THE TRADE FLOW DATA ****

*set cd
cd "C:\Users\jpmcl\OneDrive\Documents\Economics\2026 Summer\Balboni RA\Code\BD WP code\model_local"

*Import 2019 interregional trade in goods; row 8 contains the column headings.
import excel using "model data/raw/trade_elasticity_estimation/2019interregionaltradeuk.xlsx", sheet("Table 3 ITL1 Industry TiG") cellrange(A8:L398) allstring clear

*For imports, Region is the destination and Partner Region is the origin.
*Use the published all-industries total (column L), in GBP millions.
keep if strtrim(C) == "Imports"
keep A B L
rename B origin
rename A destination
rename L trade_flow
replace origin = strtrim(origin)
replace destination = strtrim(destination)

*Tidy up the data, including removing missing values
drop if strtrim(trade_flow) == "[z]"
destring trade_flow, replace
label variable origin "Origin ITL1 region (exporter)"
label variable destination "Destination ITL1 region (importer)"
label variable trade_flow "2019 trade in goods, all industries (GBP millions)"

*Keep all reported pairs, including those with unavailable flow values.
isid origin destination
assert origin != destination
assert trade_flow >= 0 if !missing(trade_flow)
order origin destination trade_flow
sort origin destination

*save as a tempfile
tempfile trade_flows
save `trade_flows'



**** READ IN THE TRAVEL TIME DATA AT ILT1 LEVEL ****

*Import the single ITL1 solver block (already in origin-destination long format).
import delimited using "model data/processed/travel times/ITL1 times/itl1_travel_cost_od_block_01.csv", varnames(1) case(lower) clear
keep originname destinationname total_time total_distance

rename originname origin
rename destinationname destination
rename total_time time_min
rename total_distance dist_meters

*Align the 2025 centroid names with the 2019 trade workbook names.
foreach region in origin destination {
    replace `region' = strtrim(subinstr(`region', " (England)", "", .))
    replace `region' = "East of England" if `region' == "East"
    replace `region' = "Greater London" if `region' == "London"
    replace `region' = "Yorkshire and the Humber" if `region' == "Yorkshire and The Humber"
}

*The trade table reports only interregional flows, so exclude self-pairs.
drop if origin == destination
isid origin destination
assert !missing(time_min, dist_meters)
assert time_min >= 0 & dist_meters >= 0



**** MERGE THEM TOGETHER ****

*Retain the travel sample; require a trade observation for every travel pair.
*Trade-only pairs involving Scotland, Wales or Northern Ireland are excluded.
merge 1:1 origin destination using `trade_flows', keep(master match)
assert _merge == 3
drop _merge

label variable time_min "Centroid-to-centroid road travel time (minutes)"
label variable dist_meters "Centroid-to-centroid road travel distance (metres)"
order origin destination time_min dist_meters trade_flow
sort origin destination



**** DO THE OLS GRAVITY REGRESSION ****

*Log-log specification: the time coefficient is the trade elasticity.
*Zero time values (i.e. own pairs) are excluded from this regression, in line with the literature (e.g. Redding Sturm 2024)
generate double ln_trade_flow = ln(trade_flow) if trade_flow > 0 & !missing(trade_flow)
generate double ln_time = ln(time_min) if time_min > 0 & !missing(time_min)
label variable ln_trade_flow "Log trade value"
label variable ln_time "Log road travel time"

*Numeric identifiers for the origin and destination fixed effects.
egen origin_id = group(origin)
egen destination_id = group(destination)

*do the regression and store results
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
twoway (scatter ln_trade_flow_resid ln_time_resid if plot_sample, mcolor(navy) msymbol(O)) (lfit ln_trade_flow_resid ln_time_resid if plot_sample, lcolor(maroon)), xtitle("Log travel time, net of origin and destination FEs") ytitle("Log trade value, net of origin and destination FEs") title("Trade and travel time within region fixed effects") legend(order(1 "Region pairs" 2 "Linear fit")) graphregion(color(white)) name(gravity_time_residuals, replace)

*export the graph to a pdf
graph export "estimation outputs/parameter_estimation/figures/trade_elasticity_residuals_ITL1.pdf", replace





**** IV GRAVITY REGRESSION: INSTRUMENT LOG TIME WITH LOG STRAIGHT-LINE DISTANCE

*Import the separate distance workbook while preserving the analysis data.
tempfile straight_line_distances
preserve
import excel using "model data/processed/planar distances/ITL1_straight_line_distances.xlsx", sheet("distances") firstrow clear
keep origin destination straight_line_dist_meters

*Apply the same region-name harmonisation used for the travel-time file.
foreach region in origin destination {
    replace `region' = strtrim(subinstr(`region', " (England)", "", .))
    replace `region' = "East of England" if `region' == "East"
    replace `region' = "Greater London" if `region' == "London"
    replace `region' = "Yorkshire and the Humber" if `region' == "Yorkshire and The Humber"
}
isid origin destination
assert !missing(straight_line_dist_meters) & straight_line_dist_meters >= 0
save `straight_line_distances'
restore

*Keep the existing interregional sample; exclude distance-only self-pairs.
merge 1:1 origin destination using `straight_line_distances', keep(master match)
assert _merge == 3
drop _merge
generate double ln_straight_line_dist = ln(straight_line_dist_meters) if straight_line_dist_meters > 0 & !missing(straight_line_dist_meters)
label variable straight_line_dist_meters "Centroid-to-centroid straight-line distance (metres)"
label variable ln_straight_line_dist "Log straight-line distance"

*do the IV regression and store results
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
file open `results_table' using "estimation outputs/parameter_estimation/results/trade_elasticity_ITL1.tex", write replace text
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
file write `results_table' "\multicolumn{3}{l}{\footnotesize Robust standard errors in parentheses.} \\" _n
file write `results_table' "\multicolumn{3}{l}{\footnotesize \(^{*}\) p < 0.10, \(^{**}\) p < 0.05, \(^{***}\) p < 0.01.} \\" _n
file write `results_table' "\end{tabular}" _n
file write `results_table' "\end{table}" _n
file close `results_table'
