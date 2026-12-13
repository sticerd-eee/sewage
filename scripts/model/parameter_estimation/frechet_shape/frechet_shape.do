*************************************************
*frechet_shape.do
*************************************************

*DESCRIPTION:
*this script estimates epsilon_g * nu for each group g, the composite of the Frechet shape parameters and the elasticity of commuting cost to travel time
*it does so using the gravity structure implied by the model, estimating using OLS and IV
*a preferred version is the PPML estimation in frechet_shape_PPML.do, which is robust to issues associated with zero flows
*the main specification also uses rush-hour travel times rather than midday ones - these are in the rush_hour scripts

*NOTES:
    *note that we use log distance as our instrument, not levels - this is a modelling choice but seems like the obvious one
    *find a better way to export the tables with stars - don't construct them in this manual way
    *we use the 12pm-2pm times throughout - for estimation at rush-hour, see the rush-hour-labelled files


*********************************
*please contact j.mcloughlin1@lse.ac.uk with any issues
*********************************






**** READ IN AND CLEAN THE MSOA TRAVEL TIME DATA ****

*Set the working directory, as in the trade-cost elasticity script.
cd "C:\Users\jpmcl\OneDrive\Documents\Economics\2026 Summer\Balboni RA\Code\BD WP code\model_local"

*digimap_02 exports blocks of origins, each with all reachable destinations.
*collect them all up, and merge them together
*we use the 12pm-2pm times travel times throughout
local block_folder "model data/processed/travel times/MSOA times"
local block_files : dir "`block_folder'" files "travel_cost_od_block_*.csv"
local block_files : list sort block_files

*Keep the OD data in long format for the subsequent merge with commuting flows.
tempfile travel_times
local first_block = 1
foreach file of local block_files {
    display as text "Reading `file'..."
    import delimited using "`block_folder'/`file'", varnames(1) case(lower) stringcols(1 2) clear
    keep originname destinationname total_time total_distance
    rename originname origin
    rename destinationname destination
    rename total_time time_min
    rename total_distance dist_meters

    if `first_block' == 0 {
        append using `travel_times'
    }
    save `travel_times', replace
    local first_block = 0
}

*tidy the data up and save as a tempfile for later merging with the commuting flows
label variable origin "Origin MSOA (2011 code)"
label variable destination "Destination MSOA (2011 code)"
label variable time_min "Centroid-to-centroid road travel time (minutes)"
label variable dist_meters "Centroid-to-centroid road travel distance (metres)"
order origin destination time_min dist_meters
sort origin destination
compress
save `travel_times', replace





**** READ IN AND CLEAN THE MSOA COMMUTING FLOWS DATA ****

*The tidy file contains England-only 2011 residence-to-workplace flows, aggregated into the three NS-SEC groups in preliminary_processing.do.
import delimited using "model data/processed/model_estimation/OD_matrix_NSSEC_2011_MSOA_tidy.csv", varnames(1) case(lower) stringcols(1 2) clear
keep origin destination high mid low
foreach group in high mid low {
    label variable `group' "2011 commuting flow, `group' NS-SEC group (people)"
}





**** MERGE TRAVEL FLOWS WITH TRAVEL TIMES ****

*retain all OD pairs for which travel times were calculated, by merging the commuting flows onto the travel times
merge 1:1 origin destination using `travel_times'
*note that some from the master (the flows) don't match because the times ignore isle of wight, wales, etc
keep if _merge == 3
drop _merge

*normalise within each group over the full retained OD universe, before restricting any estimation sample (including zero flows and self-pairs).
*note that our universe of locations is all MSOAs in England, minus those on islands, so our imputed probabilities should be the share of people of that group commuting within our MSOAs who go from O to D
foreach group in high mid low {
    *get the total number of commuters in the group
    quietly summarize `group', meanonly
    local group_total = r(sum)
    *get the fraction of each group commuting from O to D, and label it
    generate double prob_`group' = `group' / `group_total'
    label variable prob_`group' "Joint OD flow probability, `group' NS-SEC group"
}

*do some extra tidying
label variable origin "Residence MSOA (2011 code)"
label variable destination "Workplace MSOA (2011 code)"
order origin destination high mid low prob_high prob_mid prob_low time_min dist_meters
sort origin destination






**** DO THE LOG-LOG GRAVITY REGRESSION ****

*prepare the variables for the regression

*first generate indicators for which OD pairs should be used in each regression
    *they are used if they have positive flows, and are not self-pairs (following e.g. Redding and Sturm 2024, Heblich et al 2020)
*given these sample indicators, generate the logged variables for each pair within them
foreach group in high mid low {
    *Each regression uses its own positive-flow sample: if sample_`group'
    generate byte sample_`group' = `group' > 0 & origin != destination
    label variable sample_`group' "Positive commuting flow (dropping own flows) `group' NS-SEC group"
    generate double ln_prob_`group' = ln(prob_`group') if sample_`group'
    label variable ln_prob_`group' "Log joint OD flow probability, `group' NS-SEC group"
}

*also generate the logged travel time variable
generate double ln_time = ln(time_min) if time_min > 0
label variable ln_time "Log road travel time"

*get numeric identifiers for origin and destination fixed effects
egen origin_id = group(origin)
egen destination_id = group(destination)

*set a seed, so the random samples drawn for plotting are reproducible
set seed 29102026

*estimate each group's log-log gravity equation on its positive-flow sample
*note that we can use raw flows or probabilities; any groupwise scaling is captured in the fixed effects
*mapping the coefficient estimate to epsilon_g also requires the model's commuting-cost elasticity (taken from the literature)
foreach group in high mid low {

    *do the regression and store results
    reghdfe ln_prob_`group' ln_time if sample_`group', absorb(origin_id destination_id) vce(cluster origin_id destination_id)
    estimates store gravity_`group'_ols

    *now do the plotting:

    *capture the actual regression sample, accoutning for any singleton exclusions from reghdfe, and record coefficients
    generate byte plot_sample_`group' = e(sample)

    *record coefficients for the residual plots
    local full_slope = _b[ln_time]
    local slope_note = strtrim(string(_b[ln_time], "%9.3f"))

    *remove only origin and destination FEs from both variables, using the same sample so the plotted linear-fit slope equals the OLS coefficient.
    quietly reghdfe ln_prob_`group' if plot_sample_`group', absorb(origin_id destination_id) residuals(ln_prob_`group'_resid)
    quietly reghdfe ln_time if plot_sample_`group', absorb(origin_id destination_id) residuals(ln_time_`group'_resid)

    *sample only for plotting; estimation and residualisation use all observations.
    preserve
    keep if plot_sample_`group'
    keep ln_prob_`group'_resid ln_time_`group'_resid
    sample 5

    *the residual regression line passes through zero; retain the full-sample slope.
    twoway (scatter ln_prob_`group'_resid ln_time_`group'_resid, mcolor(navy%20) msymbol(O) msize(tiny)) (function y = `full_slope' * x, range(ln_time_`group'_resid) lcolor(maroon)), xtitle("Log travel time, net of origin and destination FEs") ytitle("Log flow probability, net of origin and destination FEs") title("Commuting and travel time: `group' NS-SEC group") legend(order(1 "Random 5% of MSOA pairs" 2 "Full-sample OLS fit")) note("Full-sample slope = `slope_note'") graphregion(color(white)) name(gravity_`group'_residuals, replace)
    graph export "estimation outputs/parameter_estimation/figures/frechet_shape_residuals_`group'_sample.pdf", replace
    restore

}

*display the three gravity regressions together
estimates table gravity_high_ols gravity_mid_ols gravity_low_ols, b(%9.3f) se(%9.3f) stats(N r2 r2_a)






**** EXPORT THE OLS RESULTS AS A LATEX TABLE ****

*use Stata's built-in file writer; no additional table package is required
*read statistics from each stored model so N reflects its estimation sample
foreach group in high mid low {
    estimates restore gravity_`group'_ols
    local b_`group' = strtrim(string(_b[ln_time], "%9.3f"))
    quietly test ln_time = 0
    local p_value = r(p)
    if !missing(`p_value') {
        if `p_value' < 0.01 local b_`group' "`b_`group''^{\(***\)} "
        else if `p_value' < 0.05 local b_`group' "`b_`group''^{\(**\)} "
        else if `p_value' < 0.10 local b_`group' "`b_`group''^{\(*\)} "
    }
    local se_`group' = strtrim(string(_se[ln_time], "%9.3f"))
    local n_`group' = strtrim(string(e(N), "%12.0fc"))
    local r2_`group' = strtrim(string(e(r2), "%9.3f"))
}

*now construct the table
capture mkdir "estimation outputs/parameter_estimation/results"
tempname results_table
file open `results_table' using "estimation outputs/parameter_estimation/results/commuting_gravity_OLS.tex", write replace text
file write `results_table' "\begin{table}[htbp]" _n
file write `results_table' "\centering" _n
file write `results_table' "\begin{tabular}{lccc}" _n
file write `results_table' "\hline" _n
file write `results_table' " & (1) & (2) & (3) \\" _n
file write `results_table' "\hline" _n
file write `results_table' "Log road travel time & `b_high' & `b_mid' & `b_low' \\" _n
file write `results_table' " & (`se_high') & (`se_mid') & (`se_low') \\" _n
file write `results_table' "\hline" _n
file write `results_table' "Group & High & Mid & Low \\" _n
file write `results_table' "Observations & `n_high' & `n_mid' & `n_low' \\" _n
file write `results_table' "\(R^2\) & `r2_high' & `r2_mid' & `r2_low' \\" _n
file write `results_table' "Origin fixed effects & Yes & Yes & Yes \\" _n
file write `results_table' "Destination fixed effects & Yes & Yes & Yes \\" _n
file write `results_table' "\hline" _n
/* file write `results_table' "\multicolumn{4}{l}{\footnotesize Standard errors in parentheses; clustered by origin and destination.} \\" _n */
file write `results_table' "\multicolumn{4}{l}{\footnotesize ^{\(*\)}  p < 0.10, ^{\(**\)}  p < 0.05, ^{\(***\)}  p < 0.01.} \\" _n
file write `results_table' "\end{tabular}" _n
file write `results_table' "\end{table}" _n
file close `results_table'
display as text "OLS results saved to output/parameter_estimation/results/commuting_gravity_OLS.tex"








**** IV GRAVITY REGRESSIONS: PLANAR DISTANCE INSTRUMENTS TRAVEL TIME ****

*Keep the OLS specification in logs, including group-specific positive-flow samples and origin/destination fixed effects

*first load in the planar distances

*The distance CSV contains all centroid pairs. Retain only the pairs already in the analysis data before saving a temporary distance dataset.
tempfile analysis_pairs planar_distances
preserve
*save the pairs used in the analysis (i.e. ones with positive flows for at least one group, and not on isle of wight etc)
keep origin destination
save `analysis_pairs', replace
*load the planar distances
import delimited using "model data/processed/planar distances/MSOA_straight_line_distances.csv", varnames(1) case(lower) stringcols(1 2) clear
keep origin destination straight_line_dist_meters
*merge them with the analysis pairs, keeping only the pairs used in the analysis
merge 1:1 origin destination using `analysis_pairs', keep(match) nogen
save `planar_distances', replace
restore

*now merge the planar distances with the analysis data from before
*we require distance coverage for every analysis pair; never silently drop pairs (via assert(match))
merge 1:1 origin destination using `planar_distances', assert(match) nogen
label variable straight_line_dist_meters "Centroid-to-centroid planar distance (metres)"

*get log distance, which will be our instrument
generate double ln_planar_dist = ln(straight_line_dist_meters) if straight_line_dist_meters > 0
label variable ln_planar_dist "Log centroid-to-centroid planar distance (metres)"

*do the regressions (also saving the first stage F statistic to be reported in the table)
foreach group in high mid low {
    *do the IV regression, with log planar distance as the instrument
    ivreghdfe ln_prob_`group' (ln_time = ln_planar_dist) if sample_`group', absorb(origin_id destination_id) vce(cluster origin_id destination_id) first

    *save the excluded-instrument first-stage F, for reporting later
    tempname first_stage_stats
    matrix `first_stage_stats' = e(first)
    local first_f_`group' = strtrim(string(`first_stage_stats'[rownumb(`first_stage_stats', "F"), colnumb(`first_stage_stats', "ln_time")], "%12.2f"))

    *save estimates
    estimates store gravity_`group'_iv
}

*display estimates
estimates table gravity_high_iv gravity_mid_iv gravity_low_iv, b(%9.3f) se(%9.3f) stats(N r2)





**** EXPORT THE IV RESULTS AS A LATEX TABLE ****

*same as for OLS
foreach group in high mid low {
    estimates restore gravity_`group'_iv
    local b_`group' = strtrim(string(_b[ln_time], "%9.3f"))
    quietly test ln_time = 0
    local p_value = r(p)
    if !missing(`p_value') {
        if `p_value' < 0.01 local b_`group' "`b_`group''^{\(***\)} "
        else if `p_value' < 0.05 local b_`group' "`b_`group''^{\(**\)} "
        else if `p_value' < 0.10 local b_`group' "`b_`group''^{\(*\)} "
    }
    local se_`group' = strtrim(string(_se[ln_time], "%9.3f"))
    local n_`group' = strtrim(string(e(N), "%12.0fc"))
    local r2_`group' = strtrim(string(e(r2), "%9.3f"))
}

*now construct the table
capture mkdir "estimation outputs/parameter_estimation/results"
tempname results_table
file open `results_table' using "estimation outputs/parameter_estimation/results/commuting_gravity_IV.tex", write replace text
file write `results_table' "\begin{table}[htbp]" _n
file write `results_table' "\centering" _n
file write `results_table' "\begin{tabular}{lccc}" _n
file write `results_table' "\hline" _n
file write `results_table' " & (1) & (2) & (3) \\" _n
file write `results_table' "\hline" _n
file write `results_table' "Log road travel time & `b_high' & `b_mid' & `b_low' \\" _n
file write `results_table' " & (`se_high') & (`se_mid') & (`se_low') \\" _n
file write `results_table' "\hline" _n
file write `results_table' "Group & High & Mid & Low \\" _n
file write `results_table' "Observations & `n_high' & `n_mid' & `n_low' \\" _n
file write `results_table' "\(R^2\) & `r2_high' & `r2_mid' & `r2_low' \\" _n
file write `results_table' "First-stage F-statistic & `first_f_high' & `first_f_mid' & `first_f_low' \\" _n
file write `results_table' "Origin fixed effects & Yes & Yes & Yes \\" _n
file write `results_table' "Destination fixed effects & Yes & Yes & Yes \\" _n
file write `results_table' "\hline" _n
/* file write `results_table' "\multicolumn{4}{l}{\footnotesize Standard errors in parentheses; clustered by origin and destination. Instrument = log(planar distance)} \\" _n */
file write `results_table' "\multicolumn{4}{l}{\footnotesize ^{\(*\)}  p < 0.10, ^{\(**\)}  p < 0.05, ^{\(***\)}  p < 0.01.} \\" _n
file write `results_table' "\end{tabular}" _n
file write `results_table' "\end{table}" _n
file close `results_table'
display as text "IV results saved to output/parameter_estimation/results/commuting_gravity_IV.tex"
