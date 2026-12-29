*********************************
* beta_estimation_alt.do        *
*********************************

* Calibrate group housing expenditure shares using ONS Family Spending
* Table 2.6, UK, 2011. As in beta_estimation.do,
* calculate the ratio of total housing expenditure to total expenditure
* across households in each group. Exclude the long-term unemployed / never
* worked, students, and households whose occupation is not stated.

*NOTES:
    *we map the 8-group NS-SEC classification to the 3-group one as in preliminary_processing.do
        *in the data this corresponds to: E-G = high, H-I = mid, J-L = low
        *we exclude the long-term unemployed / never worked, as well as students and those whose occupation is not stated, as we don't observe these in our commuting flows
    *this is a mapping from household reference person categories to the model's skill groups, but it is the best we can do

*******************************
*please contact j.mcloughlin1@lse.ac.uk with any issues
*******************************


clear all
set more off

cd "C:\Users\jpmcl\sewage"
local workbook "data/raw/beta_estimation/table26final2011_tcm77-284617.xls"

*check the table layout before extracting household counts and expenditure.
import excel using "`workbook'", sheet("2.6") cellrange(A1:P75) allstring clear
assert strpos(lower(A[2]), "socio-economic classification") > 0
assert strpos(lower(A[2]), "2011") > 0
assert strpos(lower(A[11]), "weighted number of households") > 0
assert lower(strtrim(A[73])) == "housing expenditure"
assert strpos(lower(A[75]), "total expenditure") > 0

*get the household count, average housing expenditure, and average total expenditure, for each household group
*E-G are high, H-I are mid, and J-L are low
keep if inlist(_n, 11, 73, 75)
keep E F G H I J K L
destring E F G H I J K L, replace
xpose, clear varname
rename _varname excel_column
rename v1 households_thousands
rename v2 housing_expenditure
rename v3 total_expenditure
assert !missing(households_thousands, housing_expenditure, total_expenditure)
assert households_thousands > 0 & total_expenditure > 0
isid excel_column
assert _N == 8

*record the skill group of each
generate str4 skill_group = "high" if inlist(excel_column, "E", "F", "G")
replace skill_group = "mid" if inlist(excel_column, "H", "I")
replace skill_group = "low" if inlist(excel_column, "J", "K", "L")
assert skill_group != ""

*calculate the total expenditure for each subgroup on housing, and on everything
generate double housing_group = households_thousands * housing_expenditure
generate double expenditure_group = households_thousands * total_expenditure

*now sum variables by groups in order to get group-specific averages
collapse (sum) housing_group expenditure_group households_thousands, by(skill_group)

*now compute averages - these are our betas
generate double beta_group_expenditure = housing_group / expenditure_group

*export the estimates (unrounded)
format beta_group_expenditure %9.4f
sort skill_group
list skill_group beta_group_expenditure, noobs
keep skill_group beta_group_expenditure
export delimited using "output/parameter_estimation/results/beta_estimates_alt.csv", replace
