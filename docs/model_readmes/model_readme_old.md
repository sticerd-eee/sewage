# Details on the model code

### Notes (14/12/2026)

This is an old README from when the model data, code, output was separate from the rest of the project. It contains some useful additional info but a lot of it is now redundant, and it needs homogenising into the other READMEs in the project. I will do this asap.

Further model-relevant READMEs with more details, which are updated so that they reflect the structure of the project, are available in the following locations:
- `scripts\model\parameter_estimation`, describing the parameter estimation procedure
- `scripts\model\parameter_estimation\travel_time_computation`, describing the travel time estimation procedure
- `scripts\model\parameter_estimation\beta`, describing briefly the procedure used to estimate housing expenditure shares
- `scripts\model\model_estimation` (SOON), which will describe the procedure used to estimate the model
- `docs\model_readmes\model_data_sources`, describing the sources and uses of all data relevant to the model

If there are any issues, please contact j.mcloughlin1@lse.ac.uk

------------------------------------------------------------
------------------------------------------------------------


### Outline

This folder contains the data and codes used in the estimation of the model. At the moment it contains the resources required to invert the model to recover the unobserved amenities, and to estimate relevant parameters of the model. I have also added some notes to support the approach taken to recover amenities.

The codes for model inversion and counterfactuals (not yet developed) are adapted from Gabriel Ahlfeldt's Github page: https://github.com/Ahlfeldt/MRRH2018-toolkit/tree/main

The file paths used in the scripts may not yet match the data they are trying to call, since I am currently moving things to the Dropbox. This will be resolved asap.


------------------------------------------------------------


### Folder Structure

The folder has the following structure:

```
model/
├── README.md
│
├── model data/
│   ├── data_sources.md              # Data sources and generated-data guide
│   ├── raw/                         # Original source datasets
│   │   ├── beta_estimation/
│   │   ├── model_estimation/
│   │   ├── shapefiles/
│   │   ├── trade_elasticity_estimation/
│   │   └── travel_time_computation/
│   ├── processed/                   # Cleaned and prepared datasets
│   │   ├── planar distances/
│   │   ├── travel times/
│   │   ├── model_estimation/
│   │   ├── r5r/
│   └── temp/                        # Intermediate working data
│       ├── combined gpkgs/
│       ├── GDBs/
│       └── time blocks/   (redundant)
│
├── model estimation codes/
│   ├── model_estimation/
│   │   ├── preliminary_processing.do
│   │   ├── master.m
│   │   ├── inversion.m
│   │   ├── counterfactuals.m
│   │   ├── solve_wages.m
│   │   ├── solve_wages_fast.m
│   │   ├── solve_amenities.m
│   │   └── MSOAMAPIT.m
│   └── parameter_estimation/
│       ├── frechet_shape/
│       │   ├── frechet_shape_rush_hour.do
│       │   ├── frechet_shape_rush_hour_PPML.do
│       │   ├── frechet_shape.do
│       │   ├── frechet_shape_PPML.do
│       │   └── frechet_shape_PPML.R
│       ├── trade_cost_elasticity/
│       │   ├── trade_cost_elasticity_ILT1.do
│       │   └── trade_cost_elasticity_NUTS2.do
│       └── travel_time_computation/
│           ├── arcgis/
│           │   ├── digimap_00.py
│           │   ├── digimap_01.py
│           │   └── digimap_02.py
│           └── r5r/
│               ├── r5r_prep.r
│               └── r5r_run.r
│
├── estimation outputs/
│   ├── model_estimation/            # Model maps and diagnostic figures
│   └── parameter_estimation/
│       ├── figures/                 # Diagnostic plots
│       └── results/                 # Exported estimation tables
│
├── modelling notes
│
└── reference papers
```

### Folder contents

In more detail, the `model data` folder contains the following:
- `raw/` subfolder, containing raw downloads of all data used in either model or parameter estimation. This includes:
    - all shapefiles used at any point, in `shapefiles/`
    - all data used for model estimation, in `model_estimation/`
    - all data used to estimate the beta parameter, in `beta_estimation/`
    - all data used to compute the relevant travel times, in `travel_time_computation/`
    - all additional trade data used in the estimation of the trade cost elasticity, in `trade_elasticity_estimation/`
- `temp/` subfolder, containing all semi-processed data awaiting further processing
- `processed/` subfolder, containing all processed data ready to be used directly in either model or parameter estimation
- `data_sources.md`, a markdown file giving the sources of all data used
- `parameter calibration/` subfolder containing data required to calibrate the housing expenditure shares (to be merged into the rest)

The `model estimation codes` folder then contains code for model estimation and parameter estimation, in two folders:
- `model_estimation/`, which contains the following:
    - `preliminary_processing.do` converts the raw data to data ready to be used to quantify the model
    - `master.m` is the main Matlab script that runs everything. It sets parameter values, then calls the below
    - `inversion.m` imports the processed data and inverts the model at the MSOA level to recover amenities. This relies on some functions, in the same folder:
        - `solve_wages.m` solves the commuting market clearing system to recover wages (a faster version of the program above is in solve_wages_fast.m, which does the same thing, and I will merge these together soon)
        - `solve_amenities.m` inverts to recover amenities
        - `MSOAMAPIT.m` produces maps to illustrate results
    - `counterfactuals.m` (empty at the moment)
- `parameter_estimation/`, which contains the following:
    - code used to estimate the group-specific Frechet shape and commuting cost elasticity parameters, in `frechet_shape/`:
        - `frechet_shape.do` estimates the parameters using OLS and IV
        - `frechet_shape_PPML.do` estimates the parameters using PPML and PPML with a control function
        - analogous files to estimate the parameters at rush hour times, rather than midday-2pm times
        - (temporarily) an R script that bootstraps the standard errors of the rush-hour PPML control function estimation
    - code used to estimate the trade cost elasticity parameter, in `trade_cost_elasticity/`:
        - `trade_cost_elasticity_ILT1.do` estimates it using ITL1-level regional trade data from 2019
        - `trade_cost_elasticity_NUTS2.do` estimates it using NUTS2-level inpout-output data from 2010 (preferred)
    - code used to estimate travel times, which are inputs into both the above parameter estimation regimes, in `travel_time_computation/`:
        - the `arcgis/` folder contains three scripts to compute the shortest travel time between all pairs of MSOAs, ITL1 centroids and NUTS2 centroids in England via car, using the Digimap road network data
        - the `r5r/` folder contains two scripts to compute the shortest travel time between all pairs of MSOAs in England via public transport, using the r5r routing algorithm (DOESN'T WORK YET)

Results and graphs are stored in the `estimation outputs` folder:
- `model_estimation/` gives maps and diagnostic plots relating to the model inversion (e.g. maps of recovered amenities)
- `parameter_estimation/` gives regression results and diagnostic plots relating to the parameter estimation

It also includes reference papers relevant to the code, and notes on the model and the procedure used to estimate parameters and invert the model. The notes need cleaning (an updated version will be added soon)

------------------------------------------------------------


### Notes


The inversion procedure runs but is incomplete, for the following reasons:
    - The procedure to get rental rates needs checking
    - The choice of procedure to impute wages needs checking

It is also subject to derivations in the model_notes document being correct, which I am continuously checking

The code needs more cleaning which will be done in due course

The contents in each of the data subfolders are old and need updating - I will do this soon and refresh the description above to explain what each file represents and where it comes from
