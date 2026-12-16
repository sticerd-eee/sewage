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

% for ARSW15:

% read in land area
% get residential density
% get the sum term 
% subtract it off the amenities
% rescale (or just recover it in levels and do all this in levels, then get mean = 1? how do we do it in the solver? we demean in logs - maybe do the same here then)

% for AA14:

% subtract off beta*labour (CHECK this is right)
log_exog_amenity = log_amenity + 0.3 .* squeeze(log(sum(resident_count, 2)));

% rescale
for g = 1:G
    log_exog_amenity(:, g) = log_exog_amenity(:, g) - mean(log_exog_amenity(:, g));
end

% export

% for RS24? can we do this in a nice way?




%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% Save recovered fundamental amenities

% write the code to do this - make sure the MSOA labels are also included and correct


%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% Map the amenities, productivities and other relevant quantities

% these calls are commented out for now - uncomment to plot

% amenities
% RESULT = MSOAMAPIT('data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, log_amenity(:, 1), 'Log amenity index - high', 'output/model_estimation', 'log_amenity_high', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, log_amenity(:, 2), 'Log amenity index - mid', 'output/model_estimation', 'log_amenity_mid', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, log_amenity(:, 3), 'Log amenity index - low', 'output/model_estimation', 'log_amenity_low', 'EdgeColor', 'none', 'Colormap', parula(256));

% productivities
% RESULT = MSOAMAPIT('MSOA_shapefile_2011\MSOA_2011_EW_BGC_V3.shp', places, productivities, 'Productivity', 'figures', 'productivities', 'EdgeColor', 'none', 'Colormap', parula(256));

% wages
% RESULT = MSOAMAPIT('data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, wage(:, 1), 'Wage - high', 'output/model_estimation', 'wage_high', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, wage(:, 2), 'Wage - mid', 'output/model_estimation', 'wage_mid', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, wage(:, 3), 'Wage - low', 'output/model_estimation', 'wage_low', 'EdgeColor', 'none', 'Colormap', parula(256));


%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%




%% Further plots

% first plot the imputed commuting flows from the model-implied wages, against the true commuting flows from the data
% this serves as a diagnostic check of the model's ability to replicate the commuting flows in the data
% we take only those routes with at least 10 imputed and observed commuters, to avoid the issue of the model predicting very small probabilities for routes that have a few commuters by chance in the data, which look miles off 45 degree line once logged
    % i.e. could be the case that the bulk of people are close to the 45 degree line, but just not pairs because so many have such a low commute probability
keep = commuting_flows > 10 & imputed_commuting_flows > 10;    % keep only observations with positive conditional commuting probabilities in the model and in the data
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
