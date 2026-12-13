The housing expenditure share for each skill group, $\beta_{g}$, is calibrated using Family Spending Workbook 4 (Expenditure by Household Characteristics) of the Office for National Statistics Social Surveys (2021). We add total expenditures on `housing (net), fuel and power` and `household goods and services`, and calculate this as a share of total expenditure. Calculating this ratio separately for the three National Statistics Socio-economic classifications used in the analysis yields values of 0.19, 0.21 and 0.23 respectively for the highest, intermediate and lowest groups.


The relevant data is in the `data/raw/beta_estimation` folder, relative to the project root:
- `familyspendingworkbook4expenditurebyhouseholdcharacteristics.xlsx` (available [here](https://www.ons.gov.uk/peoplepopulationandcommunity/personalandhouseholdfinances/expenditure/datasets/familyspendingworkbook4expenditurebyhouseholdcharacteristic/fye2001tofye2019)) gives household expenditure by various household characteristics - Table A22 (Household expenditure by socio-economic classification of household reference person) is the relevant table
- `NS-SEC classifications.xls` (available as Table 3 [here](https://www.ons.gov.uk/methodology/classificationsandstandards/otherclassifications/thenationalstatisticssocioeconomicclassificationnssecrebasedonsoc2010)) gives the aggregation from the 8-class version of NS-SEC to the 3-class version we use in our analysis

The script writes the estimates to `output/parameter_estimation/results/beta_estimates.csv`.
