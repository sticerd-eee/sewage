NOTE: at the moment, it is unclear which of the alternative estimates for $\beta_g$ are best. This will be resolved asap.

---

In `beta_estimation.do`, the housing expenditure share for each skill group, $\beta_{g}$, is calibrated using Table A22 of Family Spending Workbook 4 (Expenditure by Household Characteristics) from the Office for National Statistics, 2011. We add total expenditures on `housing (net), fuel and power` and `household goods and services`, and calculate this as a share of total expenditure. Calculating this ratio separately for the three National Statistics Socio-economic classifications used in the analysis yields values of 0.157, 0.189 and 0.215 respectively for the highest, intermediate and lowest groups.


The relevant data is in the `data/raw/beta_estimation` folder, relative to the project root:
- `a22final2011_tcm77-282470.xls` (available [here](https://webarchive.nationalarchives.gov.uk/ukgwa/20160204094749/http:/ons.gov.uk/ons/rel/family-spending/family-spending/family-spending-2012-edition/rft---table-a22.xls)) gives household expenditure by NS-SEC of household reference person (Table A22) from 2011
- `NS-SEC classifications.xls` (available as Table 3 [here](https://www.ons.gov.uk/methodology/classificationsandstandards/otherclassifications/thenationalstatisticssocioeconomicclassificationnssecrebasedonsoc2010)) gives the aggregation from the 8-class version of NS-SEC to the 3-class version we use in our analysis
- `familyspendingworkbook4expenditurebyhouseholdcharacteristics.xlsx` (available [here](https://www.ons.gov.uk/peoplepopulationandcommunity/personalandhouseholdfinances/expenditure/datasets/familyspendingworkbook4expenditurebyhouseholdcharacteristic/fye2001tofye2019)) gives household expenditure by various household characteristics from 2019 - Table A22 (Household expenditure by socio-economic classification of household reference person) is the relevant table. It also gives an Annex from which previous downloads can be obtained, which is how I found the 2011 file above
- `table26final2011_tcm77-284617.xls` (available [here](https://webarchive.nationalarchives.gov.uk/ukgwa/20160204094749/http:/ons.gov.uk/ons/rel/family-spending/family-spending/family-spending-2012-edition/rft---table-2-6.xls)) gives 2011 data for an alternative way to impute household expenditure, as set out in the alternative below.

The script writes the estimates to `output/parameter_estimation/results/beta_estimates.csv`.

Points worth noting:
- Mortgage interest and council tax are left out of the numerator (bundled instead into 'other expenditure items' - see [here](https://cy.ons.gov.uk/peoplepopulationandcommunity/personalandhouseholdfinances/incomeandwealth/compendium/familyspending/2014-12-02/chapter1overview)), but are in the denominator
- Long-term unemployed omitted from our averaging - because they aren't observed in commuting flows, so effectively aren't in our model (despite notionally being in RS24)
- We include household goods in the numerator - debatable whether these constitute housing or goods expenditure
- Slight discrepancy: the data records NS-SEC of household reference person; the model has it for everyone. Nothing we can do about it
- Roughly a third of people in 'occupation not stated', who must be dropped. Again nothing we can do
- It appears (eg in the detailed categorisation of the expenditure categories in Table A1 [here](https://www.ons.gov.uk/peoplepopulationandcommunity/personalandhouseholdfinances/expenditure/datasets/familyspendingworkbook1detailedexpenditureandtrends)) that this method omits mortgage payments, keeping only the interest in category 13. This is problematic, given that rent is included in housing expenditure and so richer groups will systematically have their main housing expenditure less frequently recorded and therefore underreported

---

ALTERNATIVE

In `beta_estimation_alt.do`, the housing expenditure share for each skill group, $\beta_{g}$, is instead calibrated using Table 2.6 from ONS Family Spending Workbook 4 (Housing expenditure by socio-economic classification of household reference person) from 2011, available [here](https://webarchive.nationalarchives.gov.uk/ukgwa/20160204094749/http:/ons.gov.uk/ons/rel/family-spending/family-spending/family-spending-2012-edition/rft---table-2-6.xls). The share is computed from dividing total household-weighted housing expenditure by total household-weighted expenditure within each broad group, both of which are quantities explicitly reported.

We presumably prefer this to the same share imputed from Table A22 of Family Spending Workbook 4 (Expenditure by Household Characteristics), since it is clearer what is housing expenditure and what isn't. However, results seem strange (mid and low have the same share), so we need to check what's being incorporated and what isn't. This is why this remains an alternative for now.

Issues:
- total expenditure here includes tax payments (income tax, etc) and saving, both of which are not captured in our model.
- the numerator also includes capital repayments/home purchases/home improvements, which are not captured in the model (though we can omit these if needs be)

