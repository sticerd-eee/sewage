%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% inversion.m
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

%%% DESCRIPTION:
% - this script loads in and processes the data required to recover fundamental amenities from the model                                      
% - it then does the inversion to recover amenities   

%%% NOTES:
    % need to merge together the slow and fast solve_wages functions (i.e. drop one)
    % can the extra commuting flows data could be put to better use than just a diagnostic check at the end?
    % why are recovered residential amenities so low in London, for high skill people? Is it just a parameter calibration issue? Doesn't seem weird that they'd be low
    % is the inversion for amenities (and productivities) unique? Using our procedure it seems to be, but unclear if there are other ways to do it
    % set the diagonal travel times to something better than 1 - see RS24
    % we are currently imposing that wages for each group are the same on average
        % we need to calibrate this average difference - can use wage data by occupation
    % why do we not get convergence at tol = 1e-6? 
        % presumably due to non-zero tolerance in the wage function
        % to be investigated
    % plotting of wages and productivities may be unreliable as we may only identify their ratio
        % to be investigated
    % need to clean up the further plots section - make the plot nice and move the notes below it up to here
    % when we rescale in logs, should we rescale to have mean 0 (i.e. subtract mean of log), or subtract the log of the mean?
    % in the plotting, the low group looks like it has systematically lower amenities
        % however, this is only because the lower deciles for the low group cover more land area than for the high group
        % e.g. (from Codex) for composite amenities, the lowest decile is 11% of land for low vs 4% for high, and the highest decile is 39% for high vs 23% for low
    % throughout this script, the ordering of MSOAs is given by the places vector (which we create)
        % no operation ever reorders rows, so the ordering remains the same throughout the script
        % however, there may be a better way to do this - look into it

% please contact j.mcloughlin1@lse.ac.uk with any issues



%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% Preliminaries

clear;

% set root folder of working directory
cd 'C:\Users\jpmcl\sewage'

% add relevant paths
addpath('scripts/model/model_estimation');
addpath('scripts/model/model_estimation/helper_functions');
addpath('data/processed/model_estimation');
addpath('output/model_estimation');

% read in the parameters
load('data/temp/parameters');



%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% Read in data on endogenous variables

% denote i = residence, j = workplace, g = group

% to do the inversion we need data on the following:
    % employment by MSOA by group L_gj
    % residence count by MSOA by group N_gi
        % we will impute these from data on bilateral commuting flows
    % residential land prices r_i
    % bilateral commuting costs d_ij  (where entry i,j denotes cost of commuting from residence i to workplace j)
    % bilateral trade costs tau_ij  (where entry i,j denotes iceberg cost of shipping goods from workplace j to residence i)

% we will then impute, using the structure of the model, the following:
    % wages w_gj
    % expected location-level expenditure Y^R_gi
    % price indices P_i
    % model-implied commuting probabilities s_gij (where entry i,j,g denotes flow from residence i to workplace j of group g workers)
    % productivity A_j
    % amenities B^g_i

%%%%%%%%%%%%%%%%%%%%%%%%%%


% first read in the NS-SEC-specific commuting flows data, and turn it into an origin-destination matrix

% load in the data
T = readtable('data/processed/model_estimation/OD_matrix_NSSEC_2011_MSOA_tidy.csv', 'VariableNamingRule', 'preserve');

% get the list of MSOAs
places = unique([string(T.origin); string(T.destination)]);
    % the set of unique names in the origins file is identical to the set of unique names in the destinations file

% sort them into alphabetical order
places = sort(places);

% get the position of each origin in the places vector, and the same for destination
[~, io] = ismember(string(T.origin),      places);
[~, id] = ismember(string(T.destination), places);
    % note that places serves as our directory of MSOAs: the order of the MSOAs in places is the order of the rows and columns in the commuting flows matrix
    % this mapping is also given in the 'places_lookup.dta' file
    % this vector will be used as a reference to check all subsequent data either loaded or computed is in the same order

% make the matrices, via accumarray, which places each flow into the position indexed by [io id]
% first for the high skill group
F_high = accumarray([io id], T.high, [J J]);

% now for the mid skill group
F_mid = accumarray([io id], T.mid, [J J]);

% now for the low skill group
F_low = accumarray([io id], T.low, [J J]);

% now make a 3D array that stacks these, with the third dimension being the group index (with high skill first, low skill second)
commuting_flows = cat(3, F_high, F_mid, F_low);
    % entry i,j,g denotes flow from residence i to workplace j of group g workers

%%%%%%%%%%%%%%%%%%%%%%%%%%


% now get residence and employment counts by group, imputed from the commuting flows

% first residence: collapse by dimension 2 (the destinations/workplaces) by summing over them, then remove the singleton dimension
resident_count = squeeze(sum(commuting_flows, 2));

% next employment: collapse by dimension 1 (the origins/residences) by summing over them, then remove the singleton dimension
employment = squeeze(sum(commuting_flows, 1));

%%%%%%%%%%%%%%%%%%%%%%%%%%



% now read in the travel times and build the commuting and trade costs as matrices

% read in MSOA-pair travel times

% read in the travel-time blocks for midday (for trade costs) and rush-hour (for commuting costs)
block_folder_midday = fullfile('data', 'processed', 'travel times', 'MSOA times');
files_midday = dir(fullfile(block_folder_midday, 'travel_cost_od_block_*.csv'));

block_folder_rushhour = fullfile('data', 'processed', 'travel times', 'MSOA rush hour times');
files_rushhour = dir(fullfile(block_folder_rushhour, 'rush_hour_travel_cost_od_block_*.csv'));


% make a matrix to hold the times (rows = origins; columns = destinations)
travel_times_midday = nan(J, J);
travel_times_rushhour = nan(J, J);

% read in the times and fill the matrix
for b = 1:numel(files_midday)
    T_time = readtable(fullfile(files_midday(b).folder, files_midday(b).name), 'VariableNamingRule', 'preserve');

    % Map MSOA codes to their positions in places
    [keep_origin, io] = ismember(string(T_time.OriginName), places);
    [keep_destination, id] = ismember(string(T_time.DestinationName), places);
    keep = keep_origin & keep_destination;

    % Fill the corresponding matrix entries
    idx = sub2ind([J, J], io(keep), id(keep));
    travel_times_midday(idx) = T_time.Total_Time(keep);
end

for b = 1:numel(files_rushhour)
    T_time = readtable(fullfile(files_rushhour(b).folder, files_rushhour(b).name), 'VariableNamingRule', 'preserve');

    % Map MSOA codes to their positions in places
    [keep_origin, io] = ismember(string(T_time.OriginName), places);
    [keep_destination, id] = ismember(string(T_time.DestinationName), places);
    keep = keep_origin & keep_destination;

    % Fill the corresponding matrix entries
    idx = sub2ind([J, J], io(keep), id(keep));
    travel_times_rushhour(idx) = T_time.Total_Time(keep);
end


% fill the diagonals: for now, set them equal to 1
travel_times_midday(1:size(travel_times_midday,1)+1:end) = 1;
travel_times_rushhour(1:size(travel_times_rushhour,1)+1:end) = 1;

% check no NA entries left (i.e. that all entries have been filled)
if ~(sum(isnan(travel_times_midday), 'all') == 0)
    error('Some NAs exist in the midday travel times');
end

if ~(sum(isnan(travel_times_rushhour), 'all') == 0)
    error('Some NAs exist in the rushhour travel times');
end


% now compute both trade and commuting costs, using our parametrisation and estimated parameters
trade_costs = (travel_times_midday').^zeta;   % trade costs are time^zeta
    % recall entry i,j denotes iceberg cost of shipping goods from workplace j to residence i
    % this is why we need to use the transpose
commuting_costs = travel_times_rushhour.^nu;  % commuting costs are time^nu
    % recall entry i,j denotes cost of commuting from residence i to workplace j

%%%%%%%%%%%%%%%%%%%%%%%%%%




% now load in the rental rates, imputed by taking MSOA fixed effects from a hedonic regression as in Redding and Sturm (2024)
    % the code to do this is in the preliminary_processing.do file

T = readtable('data/processed/model_estimation/msoa_fixed_effects.csv', 'VariableNamingRule', 'preserve');
labels = string(T{:,1});    % 1st column: MSOA labels
land_price = T{:,2};            % 2nd column: imputed rental rate

% confirm the labels match the places vector
if ~isequal(labels, places)
    error('Labels do not match places vector');
end

%%%%%%%%%%%%%%%%%%%%%%%%%%



% now impute wages

% solve the commuting market clearing condition directly, imputing wages from residence, employment and commuting costs
% it also returns conditional commuting probabilities in Ecprob
% this process mimics Ahlfeldt et al (2015)
[wage, Ecprob] = solve_wages(resident_count, employment, commuting_costs);


% % experimental: we normalised wages to be mean-1 within each group - this is not the case in reality
% % reintroduce aggregate differences in wages across groups
% % suppose wage for high is 30, for mid is 20, and for low is 15
% wage = wage .* [30, 20, 15];
% note - better to do this in the solve_wages function itself, not here

%%%%%%%%%%%%%%%%%%%%%%%%%%



% now impute expenditures

% first get the model-implied commuting flows from the imputed conditional commuting probabilities and the observed residence counts
% note we use model-implied commuting flows to do this, not the true commuting flows, to remain consistent with the structure of the model (i.e. to satisfy the model's equilibrium conditions at baseline)
imputed_commuting_flows = zeros(J, J, G);
for g = 1:G
    imputed_commuting_flows(:,:,g) = Ecprob(:,:,g) .* resident_count(:,g);
end

% get expenditures by just multiplying commuting flows by the wage
expenditure = zeros(J, G);
for g = 1:G
    expenditure(:,g) = imputed_commuting_flows(:,:,g) * wage(:,g);
end

%%%%%%%%%%%%%%%%%%%%%%%%%%



% now impute productivity shifters phi_gj

% we have a closed form expression for within-location ratios, and use the normalisation phi_Mj = 1

relemp = employment ./ employment(:, 2);  % normalise by the mid skill group
relwage = wage ./ wage(:, 2);  % normalise by the mid skill group
prod_shifters = relemp.^(mu/(1-mu)) .* relwage.^(1/(1-mu));




%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% Invert the model for amenities

% we now have all data required to invert for amenities
% to do this, we have to first solve for productivities and the price index, as in Monte et al (2018)
% since the recovery of amenities up to scale is easy once we have these, we bundle them all together into one solver function

% to recover the amenities via recovering productivities, call the solve_amenities function
[productivities, price_index, log_amenity] = solve_amenities(employment, resident_count, wage, expenditure, trade_costs, commuting_costs, land_price, prod_shifters);




%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% Extract fundamentals from amenities

% to recover exogenous fundamental amenities, we use two parametrisations of amenities
% - the one from Ahlfeldt et al (2015)
% - the one from Redding and Sturm (2024)


% first Ahlfeldt et al (2015):

% read in land area, retaining only the MSOAs in the model (in the same order as places)
land_area_file = 'data/raw/model_estimation/SAM_MSOA_DEC_2011_EW.csv';
land_area_options = detectImportOptions(land_area_file);
land_area_options.SelectedVariableNames = {'MSOA11CD', 'AREALHECT'};
land_area_data = readtable(land_area_file, land_area_options);
[found_land_area, land_area_rows] = ismember(places, string(land_area_data.MSOA11CD));
if ~all(found_land_area)
    error('Land area is missing for one or more model MSOAs.');
end
land_area = land_area_data.AREALHECT(land_area_rows);  % numeric vector in hectares

% get residential density (residents per hectare)
residential_density = sum(resident_count, 2) ./ land_area;

% compute the spillover term, from ARSW's equation 21 (this is Omega_i ^ eta)
% sum over all destinations the residential density, weighted by each destination's travel time from the origin
rho = 0.7595;  % residential decay
eta = 0.1553;  % residential elasticity
omega = ( exp(-rho * travel_times_midday) * residential_density ) .^ eta;

% subtract it off the amenities (matlab takes care of compatibility here)
log_exog_amenity_ARSW = log_amenity - log(omega);

% rescale to have mean 0
for g = 1:G
    log_exog_amenity_ARSW(:, g) = log_exog_amenity_ARSW(:, g) - mean(log_exog_amenity_ARSW(:, g));
end




% now Redding and Sturm (2024):

% in their equation 22, they parametrise recovered amenities as:
% log B^g = alpha_1^g D + alpha_2^g log B_tilde + controls + FEs + fundamentals^g
% (omitting location subscripts; g indexes group) with D = wartime destruction
% they then parametrise B_tilde, the endogenous component of amenities, as a distance-weighted average of socioeconomic status in the output area and those surrounding
% they define the socioeconomic index following Orford et al (2022) - see their Appendix G3

% for our purposes, we can parametrise amenities analogously to them but with some simplification:
% log B^g = beta_1^g log B_tilde + fundamentals
% also, they find socioeconomic spillovers die out beyond 500m and don't include further distance bands, and for us the median MSOA is 3.04 km^2 (smallest = 0.295 km^2)
% as such, it seems best to ignore spillovers here and just compute B_tilde as the own-location socioeconomic index
% with this, we can begin the construction:

% construct the local socioeconomic index for each MSOA, following RS24 and Orford et al (2022)
% resident_count columns are high, mid and low; calculate group shares across all MSOAs
group_totals = sum(resident_count, 1);
group_shares = group_totals / sum(group_totals);

% score each group at the midpoint of its position in the overall distribution
score_low = 0.5 * group_shares(3);
score_mid = group_shares(3) + 0.5 * group_shares(2);
score_high = group_shares(3) + group_shares(2) + 0.5 * group_shares(1);

% weight the scores by each MSOA's resident shares, then rescale the endpoints
local_resident_shares = resident_count ./ sum(resident_count, 2);
socioeconomic_index = (local_resident_shares * [score_high; score_mid; score_low]);

% rescale the endpoints so all low = 0, all high = 1
socioeconomic_index = (socioeconomic_index - score_low) / (score_high - score_low);

% the next step is to take parameters from Redding and Sturm (2024)
% this may be problematic for the following reasons:
% - we are implicitly accounting for socioeconomic composition much further away than RS24, by using whole MSOAs
% - their inversion for log amenities uses slightly different parameters and is in a slightly different model (they include commercial floorspace), so there may be different dispersion and so coefficients may not directly transfer
% holding these constant, we can use the parameters from column (5) of table (5), for post-war neighbourhood effects
% these are: 0.861 for H, 0.515 for M, 0.329 for L

% now remove group-specific socioeconomic composition effects from log amenities
% the logarithm is undefined when the index is zero or non-finite
if any(isnan(socioeconomic_index) | isinf(socioeconomic_index) | socioeconomic_index <= 0)
    error('Socioeconomic index must be finite and positive to compute log amenities.');
end
composition_elasticities_RS = [0.861, 0.515, 0.329];
log_exog_amenity_RS = log_amenity - log(socioeconomic_index) * composition_elasticities_RS;

% normalise log fundamentals to mean zero within each group
log_exog_amenity_RS = log_exog_amenity_RS - mean(log_exog_amenity_RS, 1);




%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% Save recovered fundamental amenities

% for each set of recovered amenities above, create a table with MSOA codes, and export to csv

% first the composite amenities
composite = table( ...
    places, ...
    log_amenity(:, 1), ...
    log_amenity(:, 2), ...
    log_amenity(:, 3), ...
    'VariableNames', { ...
        'msoa11cd', ...
        'log_amenity_high', ...
        'log_amenity_mid', ...
        'log_amenity_low' ...
    });

% export them to csv
writetable(composite, ...
    'output/model_estimation/recovered_amenities/amenities_composite.csv');


% now Ahlfeldt et al (2015)
fundamentals_ARSW = table( ...
    places, ...
    log_exog_amenity_ARSW(:, 1), ...
    log_exog_amenity_ARSW(:, 2), ...
    log_exog_amenity_ARSW(:, 3), ...
    'VariableNames', { ...
        'msoa11cd', ...
        'log_exog_amenity_high', ...
        'log_exog_amenity_mid', ...
        'log_exog_amenity_low' ...
    });

% write to csv
writetable(fundamentals_ARSW, ...
    'output/model_estimation/recovered_amenities/amenities_exogenous_ARSW.csv');



% now Redding and Sturm (2024)
fundamentals_RS = table( ...
    places, ...
    log_exog_amenity_RS(:, 1), ...
    log_exog_amenity_RS(:, 2), ...
    log_exog_amenity_RS(:, 3), ...
    'VariableNames', { ...
        'msoa11cd', ...
        'log_exog_amenity_high', ...
        'log_exog_amenity_mid', ...
        'log_exog_amenity_low' ...
    });

% write to csv
writetable(fundamentals_RS, ...
    'output/model_estimation/recovered_amenities/amenities_exogenous_RS.csv');



%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% Map the amenities, productivities and other relevant quantities

msoa_shapefile = 'data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp';
map_folder = 'output/model_estimation/maps';
group_names = {'high', 'mid', 'low'};
amenity_map_note = 'Log amenities are normalised to mean zero within group.';

% composite and exogenous amenities under each specification, for each skill group
for g = 1:G
    MSOAMAPIT(msoa_shapefile, places, log_amenity(:, g), ...
        sprintf('Log amenity index - %s', group_names{g}), ...
        map_folder, sprintf('log_amenity_%s', group_names{g}), ...
        'EdgeColor', 'none', 'Colormap', parula(256), 'Note', amenity_map_note);
    MSOAMAPIT(msoa_shapefile, places, log_exog_amenity_ARSW(:, g), ...
        sprintf('Log exogenous amenity (ARSW) - %s', group_names{g}), ...
        map_folder, sprintf('log_exog_amenity_ARSW_%s', group_names{g}), ...
        'EdgeColor', 'none', 'Colormap', parula(256), 'Note', amenity_map_note);
    MSOAMAPIT(msoa_shapefile, places, log_exog_amenity_RS(:, g), ...
        sprintf('Log exogenous amenity (RS) - %s', group_names{g}), ...
        map_folder, sprintf('log_exog_amenity_RS_%s', group_names{g}), ...
        'EdgeColor', 'none', 'Colormap', parula(256), 'Note', amenity_map_note);
end

% productivity map (uncomment to plot)
% MSOAMAPIT(msoa_shapefile, places, productivities, 'Productivity', ...
%     map_folder, 'productivities', 'EdgeColor', 'none', 'Colormap', parula(256));

% wage map (uncomment to plot)
% for g = 1:G
%     MSOAMAPIT(msoa_shapefile, places, wage(:, g), ...
%         sprintf('Wage - %s', group_names{g}), ...
%         map_folder, sprintf('wage_%s', group_names{g}), ...
%         'EdgeColor', 'none', 'Colormap', parula(256));
% end

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%




%% Further plots

% NOTE - I've not been through these in a while
% I will update them soon

% first plot the imputed commuting flows from the model-implied wages, against the true commuting flows from the data
% this serves as a diagnostic check of the model's ability to replicate the commuting flows in the data
% we take only those routes with at least 10 imputed and observed commuters, to avoid the issue of the model predicting very small probabilities for routes that have a few commuters by chance in the data, which look miles off 45 degree line once logged
    % i.e. could be the case that the bulk of people are close to the 45 degree line, but just not pairs because so many have such a low commute probability
keep = commuting_flows > 10 & imputed_commuting_flows > 10;    % keep only observations with positive conditional commuting probabilities in the model and in the data
figure;
binscatter(log10(commuting_flows(keep)), log10(imputed_commuting_flows(keep)));  % now plot, in logs
hold on
xlabel('log_{10} data'); ylabel('log_{10} model');
xlim([1 4]);
ylim([1 4]);
plot([1 4], [1 4], 'b--', 'LineWidth', 2);   % overlay a line y=x
title(sprintf('Commuting flows by group, all groups, model vs data'));
saveas(gcf, "output/model_estimation/commuting_flows_model_vs_data.jpg");

% we're systematically missing the 45 degree line - maybe a parameter issue?

% notes:
    % surely this extra data could be put to better use than this? Can we use it to estimate parameters, e.g. through some sort of minimum distance thing?
    % if we compare conditional commute probabilities, then it looks a bit weird because in the data the very unlikely commuting flows are either zero or small, but in the model they are tiny
        % i.e. a lot of points that survive the filtering have e.g. one commuter by chance, and so data-implied prob isn't too small but the model-implied one is tiny
        % thus better to use commuting flows



%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

%% verify baseline equilibrium solves

% we now show the recovered fundamentals and observed and imputed data satisfy the model's equations, given data on N^g_it, L^g_jt and r_it

% working from labels in the draft:

% ---- (BE1) Residence counts:  N^g_i = Nbar_g * sum_j s_gij -------------
residents_model = reshape(sum(imputed_commuting_flows, 2), J, G);
BE1 = max(abs(residents_model(:) - resident_count(:)))

% ---- (BE2) Employment counts:  L^g_j = Nbar_g * sum_i s_gij ------------
employment_model = reshape(sum(imputed_commuting_flows, 1), J, G);
BE2 = max(abs(employment_model(:) - employment(:)))

% ---- (BE3) Local labour market clearing -------------------------------
emp_bundle = ( sum( (employment .* prod_shifters).^(1 - mu), 2 ) ).^(1 / (1 - mu));
wage_index = ( sum( (wage ./ prod_shifters).^((mu - 1) / mu),  2 ) ).^(mu / (mu - 1));

employment_demand = prod_shifters.^(1/mu - 1) .* (wage ./ wage_index).^(-1/mu) .* emp_bundle;
BE3 = max(abs(employment_demand(:) - employment(:)))

% ---- (BE4) Neighbourhood price index ----------------------------------
unit_cost = (wage_index ./ productivities).';
price_model = ( sum( (trade_costs .* unit_cost).^(1 - sigma), 2 ) ).^(1 / (1 - sigma));
BE4 = max(abs(price_model(:) - price_index(:)))

% ---- (BE5) Total residential income -----------------------------------
res_income = zeros(J, G);
for g = 1:G
    res_income(:, g) = imputed_commuting_flows(:, :, g) * wage(:, g);
end
BE5 = max(abs(res_income(:) - expenditure(:)))

% ---- (BE6) Housing market clearing ------------------------------------
% unsolved for - we have a closed form expression so vacuously true

% ---- (BE7) Income = expenditure ---------------------------------------
num = (wage_index ./ productivities) .^ (1 - sigma);
num = repmat(num', J, 1);                                 
nummat = trade_costs.^(1 - sigma) .* num;
denom = sum(nummat, 2);                                        
denommat = repmat(denom, 1, J);                                
tradeshares = nummat./denommat;                             

income_j = sum(wage .* employment, 2);              % J x 1, by workplace j
expend_j = tradeshares' * sum(res_income, 2);     % J x 1, by source j
BE7 = max(abs(income_j(:) - expend_j(:)))
