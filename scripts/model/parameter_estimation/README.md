## Parameter estimation details

---

**Contents**

- [Intro](#intro)
- [Subfolder details](#subfolder-details)
    - [`beta/`](#beta)
    - [`trade_cost_elasticity/`](#trade_cost_elasticity)
    - [`frechet_shape/`](#frechet_shape)
    - [`travel_time_computation/`](#travel_time_computation)
- [To-do list](#to-do-list)

---

### Intro

Data and output paths below are relative to the project root.

This folder contains code to estimate the following parameters:
- $\beta_g$, the group-specific housing expenditure share
    - contained in `beta/`
- $\zeta$, the elasticity of trade cost with respect to travel time
    - contained in `trade_cost_elasticity/`
- $\epsilon_g$, the group-specific Frechet shape parameter
    - contained in `frechet_shape/`
- $\nu$, the elasticity of commuting cost with respect to travel time
    - contained in `frechet_shape/`

To do many of these, we require estimates of the travel time between relevant points. These are computed in `travel_time_computation/`, which has its own README inside - please see this for details.

---

### Subfolder details

#### `beta/`

The code in `beta/` uses the following data:
- ONS Family Spending Workbook 4, Table A22: 2019 household expenditure by socio-economic classification (`data/raw/beta_estimation/familyspendingworkbook4expenditurebyhouseholdcharacteristics.xlsx`).

This folder contains the calibration of group-specific housing expenditure shares:
- `beta_estimation.do` uses ONS household expenditure data to calculate and export our estimate of $\beta_g$ for each skill group.
- `beta_estimation.md` describes the calibration and its data sources in more detail.

The estimates are written to `output/parameter_estimation/results/beta_estimates.csv`.

#### `trade_cost_elasticity/`

The scripts in `trade_cost_elasticity/` use the following data:
- 2010 PBL EUREGIO interregional input-output data (`data/raw/trade_elasticity_estimation/PBL-EUREGIO-2000-2010-XLSB/xlsx conversions/RegionalIOtable_2010.xlsx`).
- 2019 UK interregional trade in goods by ITL1 region (`data/raw/trade_elasticity_estimation/2019interregionaltradeuk.xlsx`).
- Midday (weekday, 12pm-2pm) road travel times and straight-line distances between NUTS2 and ITL1 centroids, computed in `travel_time_computation/arcgis` and stored in `data/processed/travel times` and `data/processed/planar distances`.

This folder estimates the elasticity of trade costs with respect to travel time, using gravity regressions with origin and destination fixed effects. Each script estimates OLS and instrumental-variable specifications, using straight-line distance as an instrument for travel time:
- `trade_cost_elasticity_NUTS2.do` uses 2010 NUTS2 interregional input-output data.
- `trade_cost_elasticity_ILT1.do` uses 2019 ITL1 interregional trade-in-goods data as a robustness exercise.

#### `frechet_shape/`

The Stata scripts in `frechet_shape/` use the following data:
- 2011 MSOA residence-to-workplace commuting flows, aggregated into three NS-SEC groups (`data/processed/model_estimation/OD_matrix_NSSEC_2011_MSOA_tidy.csv`).
- Morning rush-hour (weekday 7am-9am) and midday (weekday 12pm-2pm) road travel times and straight-line distances between MSOA centroids, computed in `travel_time_computation/arcgis` and stored in `data/processed/travel times` and `data/processed/planar distances`.

The trade-cost and Fréchet scripts write tables to `output/parameter_estimation/results` and figures to `output/parameter_estimation/figures`.

This folder estimates the group-specific composite $\epsilon_g\nu$ from MSOA commuting flows and road travel times:
- `frechet_shape_rush_hour.do` estimates log-linear gravity regressions using OLS and instrumental variables, with straight-line distance as the instrument, using the rush-hour travel times. Note that we use the log of straight line distance to instrument for log of travel time: this is a modelling choice but seems like the obvious one.
- `frechet_shape_rush_hour_PPML.do` estimates PPML gravity regressions and a control-function specification, retaining zero flows. It also runs a diagnostic check of the parametrisation of the commuting costs.
- `frechet_shape.do` does the same as `frechet_shape_rush_hour.do` but at midday times, for robustness
- `frechet_shape_PPML.do` does the same as `frechet_shape_rush_hour_PPML.do` but at midday times, for robustness

Note that in both PPML scripts, the control-function standard errors do not yet account for error in the estimation of the first-stage residuals. This can be accounted for by using the `ivpoisson` function, but the matrix is too big to run it in Stata/SE. Anyone with Stata/MP can run this function and recover the appropriate standard errors.

However, for now we can do the two stage estimation procedure manually, using a pigeonhole bootstrap following e.g. Davezies et al (2018), to estimate the appropriate standard errors. This is implemented in `frechet_shape_rush_hour_PPML.R`, which does the same as `frechet_shape_rush_hour_PPML.do`, but implements the bootstrap. It is in R only because it is faster - doing this in Stata would take ages. Note that it isn't entirely clear the theoretical properties of the pigeonhole bootstrap of Davezies et al (2018) transfer to this estimator (i.e. whether the estimator fits the conditions of the theorem), but it is a temporary fix until someone runs the code in Stata/MP.
- See [here](https://arxiv.org/pdf/1807.07925) for the Davezies et al (2018) paper (also see their 2021 paper in Annals of Statistics [here](https://projecteuclid.org/journalArticle/Download?urlid=10.1214%2F20-AOS1981&referringURL=https%3A%2F%2Fprojecteuclid.org%2Fjournals%2Fannals-of-statistics%2Fvolume-49%2Fissue-2&isResultClick=True))

Note also that the coefficients are highly significant, and the bootstrap in R barely moved the standard errors. This issue therefore doesn't seem to be problematic, but should still be fixed.


#### `travel_time_computation/`

Please see the README within this folder.

---

### To-do list

The following are important things that should be done:
- Run the control function estimation in Stata/MP for proper SEs - or else formalise the bootstrap procedure, or determine another way to get a proper estimate of SEs
    - options:
        - add the bootstrap procedure to Stata (probably dominated by the below, due to speed)
        - do the bootstrapping separately in R (as we're doing at the moment), but possibly with some more formalisation
        - convert all parameter estimation files to R and do the bootstrapping in that
        - use ivpoisson in Stata/MP
        - use ivpoisson on a random subsample in Stata/SE
    - note the lack of an analogue to ivpoisson cfunction in R; if one existed, it would seem best to transfer the do-files to R and use that
    - another option: we could look through ivpoisson cfunction documentation to see how they compute SEs and just implement that in R 
- Once a solution to the above is found, apply this to the midday times PPML estimation too: either make an analogous R script for this, or run the Stata code for this in Stata/MP too, etc
- More formal confirmation of the Jensen inequality issue when using the plotted results of the diagnostic check estimation in `frechet_shape_rush_hour_PPML.do` to inform our parametrisation (though clear it won't matter much)
    - for reference, see the comment in the slides, which I have also commented out immediately below in this README

<!-- Suppose the parametrisation was correct: $d_{ij} = time_{ij}^\nu$. Then for some $k$, from the PPML FOC the coefficient is $-\delta_k\epsilon_g = \log \left(\frac{\sum \alpha_{gi}\beta_{gj}time_{ij}^{-\epsilon_g\nu}}{\sum \alpha_{gi}\beta_{gj}}\right)$. Let $\tilde x_k$ be the point such that plotting $(x_k, -\delta_k\epsilon_g)$ gives a straight line with slope $-\nu\epsilon_g$: this would be $\tilde x_k = -\frac{1}{\epsilon_g\nu}\log \left(\frac{\sum \alpha_{gi}\beta_{gj}time_{ij}^{-\epsilon_g\nu}}{\sum \alpha_{gi}\beta_{gj}}\right)$. This is hard to measure and the alternative would be to plot the point at the fixed-effect weighted average of log time, $x_k = \frac{\sum \alpha_{gi}\beta_{gj}\log(time_{ij})}{\sum \alpha_{gi}\beta_{gj}}$, and by Jensen's inequality, we have that $\tilde x_k \leq x_k$. As noted above, this applies to all points and so relative to the normalised coefficient we don't know if this 'true' point lies to the left or the right of where we plot it. In fact, for simplicity we plot the unweighted average, but regardless the true point lies between the endpoints of the distance band and therefore owing to the fine bands, we are (very) close to the true point in the plot above - the shape remains very informative. -->


The following are things that could be done in the future, but aren't important:
- Remove the arbitrary checks for missings in the code unless necessary (in general nothing is ever missing, but it looks a bit suspicious to be conditioning on no missings)
- Write the tables in Stata much more nicely - use a package with good formatting options rather than just writing semi-manually
- Put the OLS and IV results in the same table in frechet_shape and frechet_shape_rush_hour
- Possibly convert the parameter estimation code to R, for speed and elegance
- Possibly plot commuter-flow-weighted or fixed-effect-weighted average of log travel time on the x-axis of the diagnostic plot, rather than raw average log time
- Can add another diagnostic plot of observed versus PPML-implied commuting flows, in time bins - this might complement the existing one by showing more clearly the size and location of discrepancies
