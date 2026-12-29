***************************************
*preliminary_processing.do
***************************************

*DESCRIPTION: this does the preliminary processing to get from the raw data to the data required to begin quantifying our model
*it does the following:
    *extracts from the raw commuting flow data only the relevant pairs
    *creates a list of the MSOAs we keep
    *extracts from the data on coordinates of MSOAs only the relevant ones
    *imputes rental rates from HM Land Registry Price Paid data, following Redding and Sturm (2024), and saves them

*NOTES:
    * - should try to improve merge rate in the postcode-to-MSOA map: likely due to terminated/new postcodes not being in the lookup file
    * - should find more characteristics to put in the hedonic regression (maybe EPC?)
    * - we're using house prices to get rental rates - RS24 do this (but call their rental rates the price of residential floorspace), but would it be better to use e.g. rental asking prices from Zoopla?
        * - e.g. get in EPC data for house prices! But note that RS main specification doesn't use it
    * - maybe add some explicit checks for e.g. no missings in the final exported FEs, no MSOAs with no transactions (though there aren't any for either, but if the sample changes to e.g. LSOAs there might be) 
    * - throughout, our sample of MSOAs of interest are the ones on the England mainland
        * - England because this corresponds to our reduced form analysis
        * - mainland because we compute travel times by road
    * - need to get the quasi-workplaces in (i.e. people who work from home)
        * - the temporary code at the bottom goes through the influence of the QWPs 
        * - commented out for now but will be included where appropriate when the QWPs are accounted for
    * - RS24-style robustness tests of house price imputation - different periods
    * - get some summary stats for the RS24 estimation, as in RS24 appendix


*please contact j.mcloughlin1@lse.ac.uk with any issues


*************************************************************

*set cd
* cd "C:\Users\jpmcl\OneDrive\Documents\Economics\2026 Summer\Balboni RA\Code\BD WP code"
cd "C:\Users\jpmcl\sewage"




*************************************************************

*first do the proccessing for the MSOA level OD data
*extract from the raw commuting flow data only the pairs where both MSOAs are in our sample of interest
*also make a list of all such MSOAs


*read in the raw OD data
import delimited "data\raw\model_estimation\OD_matrix_NSSEC_2011_MSOA.csv", clear

*remove Irish SOAs, Welsh MSOAs and Scottish IZs
*also remove all those with quasi-workplaces, apart from those who work from home (i.e. have destination code OD0000001)
*i.e. keep if the origin and destination are both in England (i.e. have destination code starting with E) or origin is in England and destination has code OD0000001
*note that those who work from home should be assigned the destination MSOA of their residence, so we can make this change then keep all flows with origin and destination starting with E
replace v2 = v1 if v2 == "OD0000001"
keep if substr(v1, 1, 1) == "E" & substr(v2, 1, 1) == "E"

*flows from an MSOA to itself now have two observations - one for those who actually commute to somewhere in their MSOA, and one for those who WFH
*sum these
collapse (sum) v3-v17, by(v1 v2)

*now drop all MSOAs on the Isle of Wight or Scilly Isles, for which travel times cannot be computed
*do this by just running through the relevant MSOA codes
foreach msoa in E02003581 E02003582 E02003583 E02003584 E02003585 E02003586 E02003587 E02003588 E02003589 E02003590 E02003591 E02003592 E02003593 E02003594 E02003595 E02003596 E02003597 E02003598 E02006781 {
    drop if v1 == "`msoa'" | v2 == "`msoa'"
}

*group together different NS-SEC categories, according to the official three group classification
*we also include the long term unemployed in the low group but not full time students, in line with Redding and Sturm
    *employers in large orgs to higher supervisory occupations = high
    *intermediate occupations to own account workers = mid
    *lower supervisory to long term unemployed = low
egen high = rowtotal(v4-v9)
egen mid = rowtotal(v10-v12)
egen low = rowtotal(v13-v17)
*however, there are no observations of a flow of a long-term unemployed person in the data (intuitively, given that we use commuting flows)
*as such, we are effectively omitting them too

*display the total number of commutes in each group, and in total, across all retained pairs
foreach group in high mid low {
    quietly summarize `group', meanonly
    display as text "Total `group' commutes: " as result %15.0fc r(sum)
}
quietly summarize high, meanonly
local total_commutes = r(sum)
quietly summarize mid, meanonly
local total_commutes = `total_commutes' + r(sum)
quietly summarize low, meanonly
local total_commutes = `total_commutes' + r(sum)
display as text "Total commutes across all groups: " as result %15.0fc `total_commutes'
*counts:
    * high = 9.3m
    * mid = 5.4m
    * low = 7.4m
    * total = 22.1m

keep v1 v2 high mid low
rename v1 origin
rename v2 destination

*export as csv
export delimited using "data\processed\model_estimation\OD_matrix_NSSEC_2011_MSOA_tidy.csv", replace

*the necessary reshaping will be done in Matlab

*get the set of unique MSOA names in the OD data, to use as a reference for other data
tempfile flows
save `flows'
*get the unique names in the set of origins
keep origin
rename origin place
duplicates drop
tempfile p1
save `p1'
*now get the unique names in the set of destinations
use `flows', clear
keep destination
rename destination place
duplicates drop
*merge them
append using `p1'
duplicates drop
*sort in alphabetical order
sort place
*save as a tempfile
tempfile places
save `places'

*also save this explicitly as a lookup
gen label = _n
* save "data\input\places_lookup.csv", replace
export delimited using "data\processed\model_estimation\places_lookup.csv", replace





*************************************************************

*now pre-process the MSOA coordinates data, again keeping only those in the places vector (i.e. in our sample of interest)


*load in data
import delimited "data\raw\model_estimation\PW_centroids_MSOA_2011.csv", clear

*rename msoa11cd to place for the merge, and rename other variables
rename msoa11cd place
rename x easting
rename y northing

*merge on place, keeping only those with a successful merge
merge 1:1 place using `places', keep(3) nogen

*sort by place
sort place

*export as csv
export delimited using "data\processed\model_estimation\PW_centroids_MSOA_2011_tidy.csv", replace




*************************************************************

*now get the rental rates from house prices
*the approach here is taken from Redding-Sturm (2024) - see appendix G7 of their paper

*load in the postcode lookup csv file and get the relevant variables
* import delimited "data\pre-processing\postcode_lookup_2011.csv", clear
import delimited "data\raw\model_estimation\postcode_lookup_2011.csv", clear
keep pcd7 msoa11cd
rename pcd7 postcode
replace postcode = subinstr(postcode, " ", "", .)
* save "data\pre-processing\postcode_lookup_2011.dta", replace
save "data\temp\postcode_lookup_2011.dta", replace

*load in the price paid data file and do some minor cleaning
* import delimited "data\pre-processing\price_paid.csv", clear
import delimited "data\raw\model_estimation\price_paid.csv", clear
drop v1 v8-v14
rename v4 postcode
replace postcode = subinstr(postcode, " ", "", .)

*merge with the postcode lookup file to get the MSOA for each postcode, keeping only matches
* merge m:1 postcode using "data\pre-processing\postcode_lookup_2011.dta"
merge m:1 postcode using "data\temp\postcode_lookup_2011.dta"
    *c.92% match rate - try to improve
keep if _merge == 3

*get the first 4 digits of v3 - i.e. the saleyear
gen year = substr(v3, 1, 4)

*now continue as usual, following Redding and Sturm (2024)

*regress house price on PPD characteristics, MSOA dummies and year dummies
*the characteristics from the PPD data are the following:
    *v5 = property type (detached, semi-detached, terraced, flat, other)
    *v6 = new build (yes/no)
    *v7 = tenure (freehold/leasehold)
    *v15 = PPD category type (standard entry/additional entry)
encode v5, generate(v5_num)
encode v6, generate(v6_num)
encode v7, generate(v7_num)
encode v15, generate(v15_num)
encode year, generate(year_num)
gen log_v2 = log(v2)
reghdfe log_v2 i.v5_num i.v6_num i.v7_num i.v15_num i.year_num, absorb(FE_msoa = msoa11cd, savefe)

*add the constant back and take the exponential
gen FE_msoa_level = exp(FE_msoa + _b[_cons])
    *it doesn't matter if we add the constant back or not - these FEs enter the amenity expression linearly
    *and amenities are identified up to scale - would only matter if we want to decompose into components
    *but this is the equivaleent to what RS do - can we run the regression explicitly with no constant so we don't have to do it like this?


*now prepare for export and then export as csv
preserve

*keep one row per MSOA with its estimated fixed effect
keep msoa11cd FE_msoa_level
duplicates drop

*keep only those MSOAs that feature in the OD data - merge with places and keep the merges
rename msoa11cd place
merge 1:1 place using `places', keep(3) nogen
sort place

*export as csv
* export delimited using "data\input\msoa_fixed_effects.csv", replace
export delimited using "data\processed\model_estimation\msoa_fixed_effects.csv", replace
restore

