*************************************************
*frechet_shape_rush_hour_PPML.do
*************************************************

*DESCRIPTION:
*this script estimates epsilon_g * nu for each group g, the composite of the Frechet shape parameters and the elasticity of commuting cost to travel time
*it does so using the gravity structure implied by the model, estimating using pseudo-Poisson maximum likelihood (PPML) and its control function variant from Wooldridge (2014)

*NOTES:
    *note that we use log distance as our instrument, not levels - this is a modelling choice but seems like the obvious one
    *need to fix the control function estimation - too many FEs to use ivpoisson
        *the SEs are too small in the manual two-stage procedure because they do not account for variation in the control function residual from the first stage
        *this needs to be fixed - either get ivpoisson to work, or use bootstrap (but this will take ages to run)
        *another alternative is to estimate on a subsample. the code to do this is also in the archive at the bottom of the script
    *diagnostic at the end: looks like PPML predicts relatively fewer flows to nearby places than we see in the data
    *also see notes after the plotting of the diagnostic plot at the end
        *we could perhaps plot commuter-weighted or fixed-effect-weighted log time on the x-axis, but it won't make a big difference to the qualitative conclusion of the plot
    *maybe remove the redundant normalising step
    *see the archive at the bottom - this is how we can get valid control function SEs, but we need Stata/MP
    *observations get dropped in the diagnostic plots - this is not a problem (explained in the comments at the plotting) but they could maybe be removed beforehand, for elegance


*********************************
*please contact j.mcloughlin1@lse.ac.uk with any issues
*********************************






**** READ IN AND CLEAN THE MSOA TRAVEL TIME DATA ****

*Set the working directory, as in the trade-cost elasticity script.
cd "C:\Users\jpmcl\OneDrive\Documents\Economics\2026 Summer\Balboni RA\Code\BD WP code\model_local"


*digimap_02 exports blocks of origins, each with all reachable destinations.
*collect them all up, and merge them together
*we use the rush hour times for this!
local block_folder "model data/processed/travel times/MSOA rush hour times"
local block_files : dir "`block_folder'" files "rush_hour_travel_cost_od_block_*.csv"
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





**** READ IN AND CLEAN THE MSOA TRAVEL FLOWS DATA ****

*The tidy file contains England-only 2011 residence-to-workplace flows, aggregated into the three NS-SEC groups in preliminary_processing.do
import delimited using "model data/processed/model_estimation/OD_matrix_NSSEC_2011_MSOA_tidy.csv", varnames(1) case(lower) stringcols(1 2) clear
keep origin destination high mid low
foreach group in high mid low {
    label variable `group' "2011 commuting flow, `group' NS-SEC group (people)"
}






**** MERGE TRAVEL FLOWS WITH TRAVEL TIMES ****

*retain matched pairs and travel-time-only pairs, including all zero flows
*flow-only pairs (e.g. to/from Wales/Isle of Wight) have no computed travel time and are outside our universe.
merge 1:1 origin destination using `travel_times'
drop if _merge == 1

*the tidy flows file is sparse: absent OD records represent zero recorded flows.
foreach group in high mid low {
    replace `group' = 0 if _merge == 2
}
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
*note we don't need to do this step - we can just do the PPML regression on raw counts, as scaling only affects the intercept term


*do some extra tidying
label variable origin "Residence MSOA (2011 code)"
label variable destination "Workplace MSOA (2011 code)"
order origin destination high mid low prob_high prob_mid prob_low time_min dist_meters
sort origin destination





**** DO THE PPML GRAVITY REGRESSIONS ****

*Log time enters the exponential conditional mean; the outcome stays in levels.
*As in the OLS script, exclude self-pairs
*pairs with zero flows remain eligible in every group - this is the point of PPML!
generate double ln_time = ln(time_min) if time_min > 0
label variable ln_time "Log road travel time"
generate byte sample_ppml = origin != destination
label variable sample_ppml "Inter-MSOA pairs with positive computed travel time"

*get numeric identifiers for origin, destination FEs
egen origin_id = group(origin)
egen destination_id = group(destination)


*E[flow_gij | X, FEs] = exp(origin_FE_gi + destination_FE_gj - nu*epsilon_g*ln(time_ij)).
*it is equivalent to use within-group OD probabilities or raw counts, because the group-wide rescaling is absorbed by the FEs.
*cluster by residence and workplace, following RS24 appendix's specification.
foreach group in high mid low {
    *do the regression and store its results
    ppmlhdfe `group' ln_time if sample_ppml, absorb(origin_id destination_id) vce(cluster origin_id destination_id)
    estimates store gravity_`group'_ppml
}

*display estimates
estimates table gravity_high_ppml gravity_mid_ppml gravity_low_ppml, b(%9.3f) se(%9.3f) stats(N r2_p)







**** EXPORT THE PPML RESULTS AS A LATEX TABLE ****

*Use Stata's built-in file writer; no additional table package is required.
*Read statistics from each stored model so N reflects its estimation sample.
foreach group in high mid low {
    estimates restore gravity_`group'_ppml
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
    local r2_`group' = strtrim(string(e(r2_p), "%9.3f"))
}

*now construct the table
capture mkdir "estimation outputs/parameter_estimation/results"
tempname results_table
file open `results_table' using "estimation outputs/parameter_estimation/results/commuting_gravity_rush_hour_PPML.tex", write replace text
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
file write `results_table' "Pseudo \(R^2\) & `r2_high' & `r2_mid' & `r2_low' \\" _n
file write `results_table' "Origin fixed effects & Yes & Yes & Yes \\" _n
file write `results_table' "Destination fixed effects & Yes & Yes & Yes \\" _n
file write `results_table' "\hline" _n
/* file write `results_table' "\multicolumn{4}{l}{\footnotesize Standard errors in parentheses; clustered by origin and destination.} \\" _n */
file write `results_table' "\multicolumn{4}{l}{\footnotesize ^{\(*\)}  p < 0.10, ^{\(**\)}  p < 0.05, ^{\(***\)}  p < 0.01.} \\" _n
file write `results_table' "\end{tabular}" _n
file write `results_table' "\end{table}" _n
file close `results_table'
display as text "PPML results saved to output/parameter_estimation/results/commuting_gravity_rush_hour_PPML.tex"







**** CONTROL FUNCTION ESTIMATION: PLANAR DISTANCE INSTRUMENTS LOG TRAVEL TIME ****

*import and clean the planar distances
tempfile planar_distances
preserve
import delimited using "model data/processed/planar distances/MSOA_straight_line_distances.csv", varnames(1) case(lower) stringcols(1 2) clear
keep origin destination straight_line_dist_meters
save `planar_distances', replace
restore

*merge the planar distances with the analysis data
merge 1:1 origin destination using `planar_distances', assert(match) nogen
label variable straight_line_dist_meters "Centroid-to-centroid planar distance (metres)"

*get the log distance as an instrument
generate double ln_planar_dist = ln(straight_line_dist_meters) if straight_line_dist_meters > 0
label variable ln_planar_dist "Log centroid-to-centroid planar distance (metres)"


*we do the control function estimation manually, in two stages, because ivpoisson cannot handle the high-dimensional FEs in our data
*note that the SEs are smaller than they should be here, because they do not account for variation in the control function residual from the first stage

*NOTE: ivpoisson only doesn't work because the matrix (c. 14000 rows) is too large for Stata/SE
*a better alternative to the manual two-stage estimation is just to run the ivpoisson version in Stata/MP, which can handle larger matrices
*the archive at the end gives the ivpoisson code

*first stage: regress log travel time on log distance and both sets of FEs, with the PPML sample (ie. only excluding self-pairs)
quietly reghdfe ln_time ln_planar_dist if sample_ppml & !missing(ln_planar_dist), absorb(origin_id destination_id) residuals(cf_resid)
*store the regression sample
generate byte cf_sample = e(sample)

*second stage: do a Poisson regression of the flows on both log time and the control function residual
foreach group in high mid low {

    *do the estimation and store estimates
    ppmlhdfe `group' ln_time cf_resid if cf_sample, absorb(origin_id destination_id) vce(cluster origin_id destination_id)
    estimates store gravity_`group'_control
}
*NOTE - the SEs are too small here because they do not account for variation in the control function residual from the first stage. This needs to be fixed

*display estimates
estimates table gravity_high_control gravity_mid_control gravity_low_control, b(%9.3f) se(%9.3f) stats(N r2)







**** EXPORT THE CONTROL-FUNCTION RESULTS AS A LATEX TABLE ****

*Use Stata's built-in file writer; no additional table package is required.
*Read statistics from each stored model so N reflects its estimation sample.
foreach group in high mid low {
    estimates restore gravity_`group'_control
    local b_`group' = strtrim(string(_b[ln_time], "%9.3f"))
    quietly test ln_time = 0
    local p_value = r(p)
    if !missing(`p_value') {
        if `p_value' < 0.01 local b_`group' "`b_`group''^{\(***\)} "
        else if `p_value' < 0.05 local b_`group' "`b_`group''^{\(**\)} "
        else if `p_value' < 0.10 local b_`group' "`b_`group''^{\(*\)} "
    }
    local se_`group' = strtrim(string(_se[ln_time], "%9.3f"))
    local cf_b_`group' = strtrim(string(_b[cf_resid], "%9.3f"))
    quietly test cf_resid = 0
    local p_value = r(p)
    if !missing(`p_value') {
        if `p_value' < 0.01 local cf_b_`group' "`cf_b_`group''^{\(***\)} "
        else if `p_value' < 0.05 local cf_b_`group' "`cf_b_`group''^{\(**\)} "
        else if `p_value' < 0.10 local cf_b_`group' "`cf_b_`group''^{\(*\)} "
    }
    local cf_se_`group' = strtrim(string(_se[cf_resid], "%9.3f"))
    local n_`group' = strtrim(string(e(N), "%12.0fc"))
}

*now construct the table
capture mkdir "estimation outputs/parameter_estimation/results"
tempname results_table
file open `results_table' using "estimation outputs/parameter_estimation/results/commuting_gravity_rush_hour_PPML_control.tex", write replace text
file write `results_table' "\begin{table}[htbp]" _n
file write `results_table' "\centering" _n
file write `results_table' "\begin{tabular}{lccc}" _n
file write `results_table' "\hline" _n
file write `results_table' " & (1) & (2) & (3) \\" _n
file write `results_table' "\hline" _n
file write `results_table' "Log road travel time & `b_high' & `b_mid' & `b_low' \\" _n
file write `results_table' " & (`se_high') & (`se_mid') & (`se_low') \\" _n
file write `results_table' "Control-function residual & `cf_b_high' & `cf_b_mid' & `cf_b_low' \\" _n
file write `results_table' " & (`cf_se_high') & (`cf_se_mid') & (`cf_se_low') \\" _n
file write `results_table' "\hline" _n
file write `results_table' "Group & High & Mid & Low \\" _n
file write `results_table' "Observations & `n_high' & `n_mid' & `n_low' \\" _n
file write `results_table' "Origin fixed effects & Yes & Yes & Yes \\" _n
file write `results_table' "Destination fixed effects & Yes & Yes & Yes \\" _n
file write `results_table' "\hline" _n
/* file write `results_table' "\multicolumn{4}{l}{\footnotesize Standard errors in parentheses; as reported by the control-function estimator.} \\" _n */
file write `results_table' "\multicolumn{4}{l}{\footnotesize ^{\(*\)}  p < 0.10, ^{\(**\)}  p < 0.05, ^{\(***\)}  p < 0.01.} \\" _n
file write `results_table' "\end{tabular}" _n
file write `results_table' "\end{table}" _n
file close `results_table'
display as text "Control-function results saved to output/parameter_estimation/results/commuting_gravity_rush_hour_PPML_control.tex"









**** DIAGNOSTICS - FUNCTIONAL FORM ****

*to check functional form, run the same PPML regression (without control function) but replace travel time with travel time bins
*we would hope that when we plot the coefficients on each bin against log travel time, we get a linear decay (with slope = our coefficient)

*for computational speed, we do this with only flows between a random sample of 10% of MSOAs

*first select the sample
preserve
tempfile msoa_sample
*draw from the union of origin and destination MSOA codes.
keep origin destination
rename origin msoa
tempfile origins
save `origins', replace
rename msoa origin
rename destination msoa
append using `origins'
keep msoa
duplicates drop
sort msoa
set seed 12345
sample 10
save `msoa_sample', replace
restore


*now keep only flows between selected MSOAs (using the same draw for both origins and destinations)
preserve
rename origin msoa
merge m:1 msoa using `msoa_sample', keep(match) nogen
rename msoa origin
rename destination msoa
merge m:1 msoa using `msoa_sample', keep(match) nogen
rename msoa destination


*now construct bins for plotting
*we use log-spaced bins, so they are roughly even on the plot
*space them by scaling of e^0.25: we go exp(0) to exp(0.25), exp(0.25) to exp(0.5), and so on
*we also restrict to positive travel times, matching the sample eligible for the original regression
generate int time_bin = max(0, floor(ln_time / 0.25)) if !missing(ln_time)
label variable time_bin "Road travel time, log-spaced bins"

*use the bin with the most commuters across all three groups as the common reference
egen double pair_flow = rowtotal(high mid low)
bysort time_bin: egen double bin_flow = total(pair_flow) if sample_ppml & !missing(time_bin)
quietly summarize bin_flow, meanonly
local max_bin_flow = r(max)
quietly summarize time_bin if bin_flow == `max_bin_flow' & !missing(bin_flow), meanonly
local reference_bin = r(min)
drop pair_flow bin_flow

*now do the estimation on the sample for each group
*save the coefficient, standard error and mean log travel time for each bin in each case
tempfile bin_results
tempname bin_output
postfile `bin_output' str4 group int time_bin double mean_ln_time coefficient standard_error using `bin_results', replace
foreach group in high mid low {
    
    *do the estimation
    display as text "Estimating binned PPML for `group' group..."
    ppmlhdfe `group' ib`reference_bin'.time_bin if sample_ppml & !missing(ln_time), absorb(origin_id destination_id) vce(cluster origin_id destination_id)
    estimates store gravity_`group'_bins
    *notes on the estimation:
    * - for time_bin groups with no observations in them (i.e. for all retained pairs with commute time in the time bin, no one in the NS-SEC group commutes between them), ppmlhdfe drops its indicator variable (as that bin causes separation in PPML)
    * - for origins/destinations with no nonzero flows from/to any destination/origin in the sample but possibly itself (i.e. observations which are singletons or separated by a fixed effect), then in the estimation sample the origin/destination fixed effect can't be estimated and all observations for that origin/destination are dropped too
    * - these points explain why bin 25 is dropped (no one commutes to anywhere within this bin) and why 6077 (1352) obs are dropped in the mid (low) estimation too

    *save the coefficients
    display as text "Collecting bin coefficients for `group' group..."
    levelsof time_bin if e(sample), local(bins)
    foreach bin of local bins {
        quietly summarize ln_time if e(sample) & time_bin == `bin', meanonly
        local mean_time = r(mean)
        local bin_coefficient = _b[`bin'.time_bin]
        local bin_se = _se[`bin'.time_bin]
        post `bin_output' ("`group'") (`bin') (`mean_time') (`bin_coefficient') (`bin_se')
    }
    display as text "Finished `group' group."
}
postclose `bin_output'

*now plot the bin coefficients against the mean log travel time in each estimation sample
*construct and show 95% normal-approximation confidence intervals
use `bin_results', clear
*show only bins whose mean log travel time is between 1.5 and 5.5, to avoid noisy estimates in the tails
keep if inrange(mean_ln_time, 1.5, 5.5)
generate double ci_lower = coefficient - invnormal(0.975) * standard_error
generate double ci_upper = coefficient + invnormal(0.975) * standard_error
twoway (rcap ci_lower ci_upper mean_ln_time if group == "high", lcolor(red%50)) (connected coefficient mean_ln_time if group == "high", sort lcolor(red) mcolor(red)) (rcap ci_lower ci_upper mean_ln_time if group == "mid", lcolor(maroon%50)) (connected coefficient mean_ln_time if group == "mid", sort lcolor(maroon) mcolor(maroon)) (rcap ci_lower ci_upper mean_ln_time if group == "low", lcolor(black%50)) (connected coefficient mean_ln_time if group == "low", sort lcolor(black) mcolor(black)), xlabel(2(1)5) ylabel(-10(2)2) xtitle("Mean log road travel time (rush-hour)") ytitle("Coefficient estimate") title("Rush-hour travel time bins by NS-SEC group") legend(order(2 "High" 4 "Mid" 6 "Low")) graphregion(color(white)) name(gravity_bins, replace)
*notes, omitted from the plot but to be added in the caption of the figure: note("Omitted group: most populated travel-time bin" "PPML estimation done with all pairs of a random 10% sample of MSOAs" "Error bars show 95% confidence intervals" "Plot restricted to bands within exp(1.5) to exp(5.5) minutes (c. 5 minutes - c. 4 hours)")
graph export "estimation outputs/parameter_estimation/figures/commuting_gravity_PPML_bins_rush_hour_sample_10.pdf", replace
restore

*note that we plot mean log time on the x-axis - by Jensen, this is not technically where the point should be
*however, the differences due to Jensen will approximately cancel out when differencing relative to omitted category
*also note that since the bins are very fine, and we know the appropriate x-coordinate lies somewhere within the bin, then although it's a bit heuristic it's still informative









*****************
**** ARCHIVE ****
*****************

*in theory we can do the estimation in one step with correct SEs using ivpoisson:

/*
assert !missing(straight_line_dist_meters) if sample_ppml
foreach group in high mid low {
    *do the regression
    ivpoisson cfunction `group' i.origin_id i.destination_id (ln_time = ln_planar_dist) if sample_ppml & !missing(ln_planar_dist), vce(robust)
    *save the results
    estimates store gravity_`group'_control
} 
*/

*however, in practice the matrix that has to be generated is too large for stata (due to high dimentional FEs)
*specifically, Stata/SE has a limit of matrices of 11000 rows/columns, and the relevant matrix here with origin and destination FEs is roughly 14000 I think
*Stata/MP can deal with up to 64000 rows/columns - on Stata/MP we could just run this and avoid the issues of manual two-stage estimation
*this should be done!


*we could also do the parameter estimation with ivpoisson on all pairs of a random subset of MSOAs
*the code to do this below: this follows from line 234

*ISSUE: this takes very long. Doing it with a 5% sample takes >1hr for a single group. I haven't run it on a larger sample.
*best option for now - use the R bootstrap while we find something better

/* 
*first select the sample: take a 50% sample
preserve
tempfile msoa_sample
*draw from the union of origin and destination MSOA codes.
keep origin destination
rename origin msoa
tempfile origins
save `origins', replace
rename msoa origin
rename destination msoa
append using `origins'
keep msoa
duplicates drop
sort msoa
set seed 12345
sample 50
save `msoa_sample', replace
restore


*now keep only flows between selected MSOAs (using the same draw for both origins and destinations)
preserve
rename origin msoa
merge m:1 msoa using `msoa_sample', keep(match) nogen
rename msoa origin
rename destination msoa
merge m:1 msoa using `msoa_sample', keep(match) nogen
rename msoa destination

*do the regression
foreach group in high mid low {
    *do the regression
    ivpoisson cfunction `group' i.origin_id i.destination_id (ln_time = ln_planar_dist) if sample_ppml & !missing(ln_planar_dist), vce(robust)
    *save the results
    estimates store gravity_`group'_control
} 

*store the results
*FILL IN

restore */
