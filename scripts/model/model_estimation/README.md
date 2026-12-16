# Model estimation codes

Given the travel times and parameter estimates from the `model/parameter_estimation` folder, this folder estimates the spatial model, with appropriate preparation of the data beforehand.

Please note: 
- the inversion is a work in progress
- the counterfactuals have not yet been started

Please contact j.mcloughlin1@lse.ac.uk with any issues.

---

### Folder structure

The folder contains four files and a folder. These are as follows:

- `preliminary_processing.do` does some initial preparation of data for model estimation: it prepares commuting flows, MSOA centroids and housing-price fixed effects.
- `master.m` sets and saves the model parameters, then calls the inversion and counterfactual scripts below.
- `inversion.m` reads the model inputs, imputes wages and expenditure, and recovers productivities and amenities. It also produces maps and diagnostic checks.
- `counterfactuals.m` is a placeholder for future counterfactual exercises.

The `helper_functions/` subfolder contains MATLAB functions used by the inversion:

- `solve_wages.m` solves for wages and commuting probabilities that clear the commuting market, as in Ahlfeldt et al (2015).
- `solve_amenities.m` recovers productivities, the price index and amenities; the recovery of productivities and price indices is as in Monte et al (2018), and the subsequent recovery of amenities is as in Redding and Sturm (2024).
- `MSOAMAPIT.m` maps MSOA-level results and saves them as PNGs - this function is based closely on the analogous `MAPIT.m` function in Gabriel Ahlfeldt's github [here](https://github.com/Ahlfeldt/MRRH2018-toolkit/tree/main/progs).
- the `archive` folder contains an older version of the `solve_wages.m` function closer to the original version in Gabriel Ahlfeldt's ARSW15-toolkit github (specifically the `comegaoptC.m` function, which our function derived from) - it is retained for its potentially useful comments

To do the whole model estimation, run `preliminary_processing.do` to prepare the inputs, then run `master.m` in MATLAB.

---

### To-do list

_Note: I will go through Jacopo's code checker, which has run on this code, and add to this list_

The following tasks need completing before we can be done with the baseline model inversion:
- Pin down relative wages for each group in the imputation of location-level expenditure while inverting - at the moment we set the average wage for each group to 1.
- Merge the `solve_wages_fast.m` and `solve_wages.m` functions together; they do the same thing but currently one is fast and one is transparent
- Calculate the travel time from an MSOA to itself - at the moment we normalise to 1.
- Incorporate those with quasi-workplaces; i.e. those who work from home.
- After Poisson regression, determine whether we need to use implied vs true commuting flows in the inversion procedure, as in Redding and Sturm (2024)
- Decide on how we parametrise the amenity spillovers, and calibrate the parameters
- Make some diagnostic plots to check assumptions
- Check correlation of recovered amenities with things we think of as amenities; weather, proximity to coastline, pollution exposure etc
- Check model-imputed quantities (e.g. wages, commuting flows) with observed ones (at an aggregated level), as a specification check.