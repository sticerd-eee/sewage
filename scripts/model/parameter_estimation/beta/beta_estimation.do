*********************************
* beta_estimation.do            *
*********************************

*DESCRIPTION: 
*this script calibrates housing expenditure shares by skill group from ONS Family Spending
*Workbook 4, Table A22 (UK, financial year ending 2011). We calculate beta to the average expenditure
*on housing for all people within the group, using averages and population sizes of subgroups


*NOTES:
    *we count as housing expenditure in the following categories: housing (net), fuel and power; and household goods and services.
    *we map the 8-group NS-SEC classification to the 3-group one as in preliminary_processing.do
        *in the data this corresponds to: E-G = high, H-I = mid, J-L = low
        *we exclude the long-term unemployed / never worked, as well as students and those whose occupation is not stated, as we don't observe these in our commuting flows
    *this is a mapping from household reference person categories to the model's skill groups, but it is the best we can do
    *an old version of the file used unequal weighting - this is in the commented out archive below
    *the old version of this data used 2019 data - I keep the reference in for completeness

*******************************
*please contact j.mcloughlin1@lse.ac.uk with any issues
*******************************



clear all
set more off

*set cd and path of the data
cd "C:\Users\jpmcl\sewage"

*old: 2019 version of the data
*local workbook "data/raw/beta_estimation/familyspendingworkbook4expenditurebyhouseholdcharacteristics.xlsx"
*we use 2011 version of the data (default)
local workbook "data/raw/beta_estimation/a22final2011_tcm77-282470.xls"

*import the table in its original layout
*allstring retains Excel column letters and makes checks on the row labels straightforward.
import excel using "`workbook'", sheet("A22") cellrange(A1:M55) allstring clear
assert strpos(lower(A[2]), "socio-economic classification") > 0
assert strpos(lower(A[13]), "weighted number of households") > 0
assert strpos(lower(B[30]), "housing (net)") > 0
assert strpos(lower(B[32]), "household goods") > 0
assert lower(strtrim(A[55])) == "total expenditure"

*four rows become variables after transposition; nine columns become the detailed subcategories
*column M includes both long-term unemployed and those who have never worked, as stated in the workbook's note 1
*we drop them, as mentioned in the notes above
keep if inlist(_n, 13, 30, 32, 55)
keep E F G H I J K L
destring E F G H I J K L, replace
xpose, clear varname
rename _varname excel_column
rename v1 households_thousands
rename v2 housing_fuel_power
rename v3 household_goods_services
rename v4 total_expenditure
assert !missing(households_thousands, housing_fuel_power, household_goods_services, total_expenditure)
assert households_thousands > 0 & total_expenditure > 0
isid excel_column
assert _N == 8

*generate the skill groups, using the three group classification
generate str4 skill_group = "high" if inlist(excel_column, "E", "F", "G")
replace skill_group = "mid" if inlist(excel_column, "H", "I")
replace skill_group = "low" if inlist(excel_column, "J", "K", "L")
assert skill_group != ""

*calculate the total expenditure for each subgroup on housing, and on everything
generate double housing_group = households_thousands * (housing_fuel_power + household_goods_services)
generate double expenditure_group = households_thousands * total_expenditure

*now sum variables by groups in order to get group-specific averages
collapse (sum) housing_group expenditure_group households_thousands, by(skill_group)

*now compute averages - these are our betas
generate double beta_group_expenditure = housing_group / expenditure_group

*tidy and export the estimates (unrounded)
format beta_group_expenditure %9.4f
sort skill_group
list skill_group beta_group_expenditure, noobs
keep skill_group beta_group_expenditure
export delimited using "output/parameter_estimation/results/beta_estimates.csv", replace




**** ARCHIVE

*the old version of the code computed averages weighted as below
*presumably better to give each household within a group equal weighting when averaging, regardless of their subgroup

/* 
*calculate the total weighted expenditure for each subgroup on housing, and on everything
generate double weighted_share = households_thousands * (housing_fuel_power + household_goods_services) / total_expenditure

*now sum variables by groups in order to get group-specific averages
collapse (sum) weighted_share households_thousands, by(skill_group)

*now compute averages
generate double beta_household_weighted = weighted_share / households_thousands

format beta_household_weighted %9.4f
sort skill_group
list skill_group beta_group_expenditure beta_household_weighted, noobs
 */
