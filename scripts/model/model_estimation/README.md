# Model estimation codes

**Contents**

- [Folder structure](#folder-structure)
- [Notes on inversion](#notes-on-inversion)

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

### Notes on inversion

The `inversion.m` file recovers composite amenities as outlined above, following Redding and Sturm (2024), Monte et al (2018) and Ahlfeldt et al (2015). Having done this, it then recovers fundamental amenities (in logs, with mean zero) in two ways, corresponding to different parametrisations of amenity spillovers in two different papers:

**Ahlfeldt et al (2015)**: following this paper, and introducing group-varying fundamentals (the natural extension to a multigroup case), we first parametrise amenities as:
$$
B_{gi} = b_{gi} \Omega_i^{\eta}, \qquad \Omega_i := \sum_{r=1}^{S} e^{-\rho \cdot time_{ir}} \left( \frac{L_r}{K_r} \right),
$$
where $time_{ir}$ is the (midday, road) travel time from $i$ to $r$, $L_r := \sum_g L_{gr}$ is the total mass of residents of MSOA $r$, and $K_r$ is the land area of MSOA $r$. Taking values of $\rho, \eta$ from the paper, we can calculate $\Omega_i^\eta$ and subtract it off the composite amenities (in logs) to recover log fundamentals.

**Redding and Sturm (2024)**: this paper uses the same three groups as us, and parametrises amenities as depending on fundamentals, local socioeconomic composition, and wartime destruction (as well as controls and fixed effects which allow them to identify their effect of interest, but are effectively part of the fundamentals). They construct a socioeconomic index $S_i$ following Orford et al (2022) (details in their appendix G3). Given this, the natural parametrisation of amenities for us, in logs, is then:
$$
log(B_{gi}) = \eta_g log(S_i) + log(b_{gi})
$$
In their paper, they replace $S_i$ with a weighted average of S_i over local output areas, but only as far as 500m, and the median (smallest) MSOA in the UK is 3.04km^2 (0.295km^2) - as such it seems sensible to just take the own-location index directly. Again, we can take the $\eta_g$ parameters from the paper, then subtract the scaled socioeconomic index to recover fundamentals.

The composite amenities, and fundamentals under both approaches, are stored in `output/model_estimation/recovered_amenities`, and maps of them for each group are in `output/model_estimation/maps`.

---

### To-do list

_Note: I will go through Jacopo's code checker, which has run on this code, and add to this list_

The following tasks need completing before we can be done with the baseline model inversion:
- Pin down relative wages for each group in the imputation of location-level expenditure while inverting - at the moment we set the average wage for each group to 1.
- Make the master.m script read parameter values directly from the parameter estimation outputs?
- Calculate the travel time from an MSOA to itself - at the moment we normalise to 1.
- Incorporate those with quasi-workplaces; i.e. those who work from home. Maybe we shouldn't be taking residents and employment from the marginals of the commuting flow data
- After Poisson regression, determine whether we need to use implied vs true commuting flows in the inversion procedure, as in Redding and Sturm (2024)
- Decide on how we parametrise the amenity spillovers, and calibrate the parameters
- Make some diagnostic plots to check assumptions
- Check correlation of recovered amenities with things we think of as amenities; weather, proximity to coastline, pollution exposure etc
- Check model-imputed quantities (e.g. wages, commuting flows) with observed ones (at an aggregated level), as a specification check.
