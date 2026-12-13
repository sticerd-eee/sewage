%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%% This script loads in the data                                        
%%% This script also does the inversion to recover amenities            
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

% notes:
    % we solve for wages using only employment and residence counts (and parametrised commuting costs) from the commuter market clearing condition:
        % should we use residence and employment imputed from commuting flows, or the separate measures?
        % should we be using the imputed commuting flows when computing expenditures? Or the ones from the data?
        % is there an alternative way to solve for wages?
    % need to merge together the slow and fast solve_wages functions (i.e. drop one)
    % surely the extra commuting flows data could be put to better use than just a diagnostic check at the end? Can we use it for parameter estimation?
    % why are recovered residential amenities so low in London, for high skill people? Is it just a parameter calibration issue? Doesn't seem weird that they'd be low
    % is the inversion for amenities (and productivities) unique? Using our procedure it seems to be, but unclear if there are other ways to do it
    % set the diagonal travel times to something better than 1 - see RS24

% TO BE TIDIED!

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%



%% Read in the parameters

% read in the parameters
clear;
load('model data/temp/parameters');


%% Read in data on endogenous variables

% denote i = residence, j = workplace, g = group (t = time period is omitted)
% we require at various points in the code data on the following endogenous variables, either raw or model-implied:
    % wages w_gj
    % expected location-level expenditure Y^R_gi
    % land prices r_i
    % employment L_gj
    % resident count N_gi
    % price indices P_i
    % commuting flows s_gij  (where entry i,j,g denotes flow from residence i to workplace j of group g workers)
% we also parameterise the following fundamentals:
    % commuting costs d_ij  (where entry i,j denotes cost of commuting from residence i to workplace j)
    % trade costs tau^G_ij  (where entry i,j denotes iceberg cost of shipping goods from workplace j to residence i)

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%



% first read in the NS-SEC-specific commuting flows data, and turn it into an origin-destination matrix

% load in the data
% T = readtable('OD_matrix_NSSEC_2011_MSOA_tidy.csv', 'VariableNamingRule', 'preserve');
T = readtable('model data/processed/model_estimation/OD_matrix_NSSEC_2011_MSOA_tidy.csv', 'VariableNamingRule', 'preserve');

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

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%



% now get residence and employment counts by group, imputed from the commuting flows

% first residence: collapse by dimension 2 (the destinations/workplaces) by summing over them, then remove the singleton dimension
resident_count = squeeze(sum(commuting_flows, 2));

% next employment: collapse by dimension 1 (the origins/residences) by summing over them, then remove the singleton dimension
employment = squeeze(sum(commuting_flows, 1));

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%


% now read in the travel times and build the commuting and trade costs as a matrix

% read in MSOA-pair travel times

% % read in the travel-time blocks
% block_folder = fullfile('model data', 'temp', 'time blocks');
% files = dir(fullfile(block_folder, 'full_travel_cost_od_block_*.csv'));

% NEED TO EDIT THE ABOVE
% - we need to read from the processed > travel times folder, not the above
% - we need rush hour travel times for commuting
% - then uncomment the above



% make a matrix to hold the times (rows = origins; columns = destinations)
travel_times = nan(J, J);

% read in the times and fill the matrix
for b = 1:numel(files)
    T_time = readtable(fullfile(files(b).folder, files(b).name), 'VariableNamingRule', 'preserve');

    % Map MSOA codes to their positions in places
    [keep_origin, io] = ismember(string(T_time.OriginName), places);
    [keep_destination, id] = ismember(string(T_time.DestinationName), places);
    keep = keep_origin & keep_destination;

    % Fill the corresponding matrix entries
    idx = sub2ind([J, J], io(keep), id(keep));
    travel_times(idx) = T_time.Total_Time(keep);
end

% fill the diagonals: for now, set them equal to 1
travel_times(1:size(travel_times,1)+1:end) = 1;

% check no NA entries left (i.e. that all entries have been filled)
if ~(sum(isnan(travel_times), 'all') == 0)
    error('Some NAs exist in the travel times');
end

% now compute both trade and commuting costs, using our parametrisation and estimated parameters
trade_costs = (travel_times').^zeta;   % trade costs are time^zeta
    % recall entry i,j denotes iceberg cost of shipping goods from workplace j to residence i
    % this is why we need to use the transpose
commuting_costs = travel_times.^nu;  % commuting costs are time^nu
    % recall entry i,j denotes cost of commuting from residence i to workplace j




% OLD VERSION:

% % now load in the MSOA centroids and build a pairwise distance matrix, to impute commuting and trade costs

% % T = readtable('PW_centroids_MSOA_2011_tidy.csv', 'VariableNamingRule', 'preserve');
% T = readtable('data/processed/model_estimation/PW_centroids_MSOA_2011_tidy.csv', 'VariableNamingRule', 'preserve');
% labels = string(T{:,2});    % 1st column: point labels
% E      = T{:,5};            % 2nd column: easting  (m)
% N      = T{:,6};            % 3rd column: northing (m)

% dist_mat = pdist2([E N], [E N])./1000;  % pairwise distance matrix in km - we can do this because the coordinates are planar

% % note the order and therefore the index is retained in labels: everything is ordered alphabetically, so matches the ordering in places
% % confirm the labels match the places vector
% if ~isequal(labels, places)
%     error('Labels do not match places vector');
% end

% % get the trade and commuting costs
% % for now, deal with zero distances on the diagonal by parametrising the cost as (1+dist)^x
%     % other options:
%         % calculate a distance within each MSOA, as in ARSW15?
%         % use dist/min_dist excluding the diagonal, and set the diagonal to 1?

% trade_costs = (1 + dist_mat).^zeta;   % trade costs are (1+distance)^zeta
%     % recall entry i,j denotes iceberg cost of shipping goods from workplace j to residence i
% commuting_costs = (1 + dist_mat).^nu;  % commuting costs are (1+distance)^nu
%     % recall entry i,j denotes cost of commuting from residence i to workplace j

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%




% load in the rental rates, imputed by taking MSOA fixed effects from a hedonic regression as in Redding and Sturm (2024)
    % the code to do this is in the preliminary_processing.do file

% T = readtable('msoa_fixed_effects.csv', 'VariableNamingRule', 'preserve');
T = readtable('model data/processed/model_estimation/msoa_fixed_effects.csv', 'VariableNamingRule', 'preserve');
labels = string(T{:,1});    % 1st column: MSOA labels
land_price = T{:,2};            % 2nd column: imputed rental rate

% confirm the labels match the places vector
if ~isequal(labels, places)
    error('Labels do not match places vector');
end

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%




% now impute wages

% solve the commuting market clearing condition directly, imputing wages from residence, employment and commuting costs
% this process mimics Ahlfeldt et al (2015)

% a relatively slow but more transparent version of this function is as follows:
% [wage, Ecprob] = solve_wages(resident_count, employment, commuting_costs);

% a faster adapted version of the above is used here:
[wage, Ecprob] = solve_wages_fast(resident_count, employment, commuting_costs);


% % experimental: we normalised wages to be mean-1 within each group - this is not the case
% % reintroduce aggregate differences in wages across groups
% % suppose wage for high is 30, for mid is 20, and for low is 15
% wage = wage .* [30, 20, 15];

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%




% now impute expenditures

% first get the model-implied commuting flows from the imputed conditional commuting probabilities and the observed residence counts
imputed_commuting_flows = zeros(J, J, G);
for g = 1:G
    imputed_commuting_flows(:,:,g) = Ecprob(:,:,g) .* resident_count(:,g);
end

% get expenditures by just multiplying commuting flows by the wage
expenditure = zeros(J, G);
for g = 1:G
    expenditure(:,g) = imputed_commuting_flows(:,:,g) * wage(:,g);
end
    % this form assumes commuting costs enter the utility function, i.e. don't discount the wage

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%




% now impute productivity shifters phi_gj

% we have a closed form expression for within-location ratios, and use the normalisation phi_Mj = 1

relemp = employment ./ employment(:, 2);  % normalise by the mid skill group
relwage = wage ./ wage(:, 2);  % normalise by the mid skill group
prod_shifters = relemp.^(mu/(1-mu)) .* relwage.^(1/(1-mu));



%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%


%% Invert the model for amenities

% to recover the amenities via recovering productivities, call the solve_amenities function
[productivities, price_index, log_amenity] = solve_amenities(employment, resident_count, wage, expenditure, trade_costs, commuting_costs, land_price, prod_shifters);

% notes:
    % why do we not get convergence at tol = 1e-6? presumably due to non-zero tolerance in the wage function



%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

%% Map the amenities, productivities and other relevant quantities

% RESULT = MSOAMAPIT('MSOA_shapefile_2011\MSOA_2011_EW_BGC_V3.shp', places, log_amenity(:, 1), 'Log amenity index - high', 'figures', 'log_amenity_high', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, log_amenity(:, 1), 'Log amenity index - high', 'figures', 'log_amenity_high', 'EdgeColor', 'none', 'Colormap', parula(256));
RESULT = MSOAMAPIT('model data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, log_amenity(:, 1), 'Log amenity index - high', 'estimation outputs/model_estimation', 'log_amenity_high', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('MSOA_shapefile_2011\MSOA_2011_EW_BGC_V3.shp', places, log_amenity(:, 2), 'Log amenity index - mid', 'figures', 'log_amenity_mid', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, log_amenity(:, 2), 'Log amenity index - mid', 'figures', 'log_amenity_mid', 'EdgeColor', 'none', 'Colormap', parula(256));
RESULT = MSOAMAPIT('model data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, log_amenity(:, 2), 'Log amenity index - mid', 'estimation outputs/model_estimation', 'log_amenity_mid', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('MSOA_shapefile_2011\MSOA_2011_EW_BGC_V3.shp', places, log_amenity(:, 3), 'Log amenity index - low', 'figures', 'log_amenity_low', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, log_amenity(:, 3), 'Log amenity index - low', 'figures', 'log_amenity_low', 'EdgeColor', 'none', 'Colormap', parula(256));
RESULT = MSOAMAPIT('model data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, log_amenity(:, 3), 'Log amenity index - low', 'estimation outputs/model_estimation', 'log_amenity_low', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('MSOA_shapefile_2011\MSOA_2011_EW_BGC_V3.shp', places, productivities, 'Productivity', 'figures', 'productivities', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('MSOA_shapefile_2011\MSOA_2011_EW_BGC_V3.shp', places, wage(:, 1), 'Wage - high', 'figures', 'wage_high', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, wage(:, 1), 'Wage - high', 'figures', 'wage_high', 'EdgeColor', 'none', 'Colormap', parula(256));
RESULT = MSOAMAPIT('model data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, wage(:, 1), 'Wage - high', 'estimation outputs/model_estimation', 'wage_high', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('MSOA_shapefile_2011\MSOA_2011_EW_BGC_V3.shp', places, wage(:, 2), 'Wage - mid', 'figures', 'wage_mid', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, wage(:, 2), 'Wage - mid', 'figures', 'wage_mid', 'EdgeColor', 'none', 'Colormap', parula(256));
RESULT = MSOAMAPIT('model data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, wage(:, 2), 'Wage - mid', 'estimation outputs/model_estimation', 'wage_mid', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('MSOA_shapefile_2011\MSOA_2011_EW_BGC_V3.shp', places, wage(:, 3), 'Wage - low', 'figures', 'wage_low', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, wage(:, 3), 'Wage - low', 'figures', 'wage_low', 'EdgeColor', 'none', 'Colormap', parula(256));
RESULT = MSOAMAPIT('model data/raw/shapefiles/MSOA_shapefile_2011/MSOA_2011_EW_BGC_V3.shp', places, wage(:, 3), 'Wage - low', 'estimation outputs/model_estimation', 'wage_low', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('MSOA_shapefile_2011\MSOA_2011_EW_BGC_V3.shp', places, employment(:, 1), 'Employment - high', 'figures', 'employment_high', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('MSOA_shapefile_2011\MSOA_2011_EW_BGC_V3.shp', places, employment(:, 2), 'Employment - mid', 'figures', 'employment_mid', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('MSOA_shapefile_2011\MSOA_2011_EW_BGC_V3.shp', places, employment(:, 3), 'Employment - low', 'figures', 'employment_low', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('MSOA_shapefile_2011\MSOA_2011_EW_BGC_V3.shp', places, resident_count(:, 1), 'Resident Count - high', 'figures', 'resident_count_high', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('MSOA_shapefile_2011\MSOA_2011_EW_BGC_V3.shp', places, resident_count(:, 2), 'Resident Count - mid', 'figures', 'resident_count_mid', 'EdgeColor', 'none', 'Colormap', parula(256));
% RESULT = MSOAMAPIT('MSOA_shapefile_2011\MSOA_2011_EW_BGC_V3.shp', places, resident_count(:, 3), 'Resident Count - low', 'figures', 'resident_count_low', 'EdgeColor', 'none', 'Colormap', parula(256));

% notes:
    % why are amenities so low in London? 
        % it does seem like wages are exceptionally high - maybe this forces amenities to be low, and therefore fixing commuting costs might help this
        % i.e. might just be a parameter calibration issue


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
% saveas(gcf, "figures/commuting_flows_model_vs_data.jpg");
saveas(gcf, "estimation outputs/model_estimation/commuting_flows_model_vs_data.jpg");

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



%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

% %% ARCHIVE: temporary diagnostics

% % this was for the code from before making phi location-varying

% % we need all equations in the eq system to be satisfied
% % however, local labour market clearing (eq 7) was not used and therefore is unlikely to hold at given parameter values
% % check this - calculate both sides

% %  left hand side
% LHS = employment;
% % right hand side
% rho = 1 - 1/mu;
% theta = 1 - mu;
% wage_index = sum( (wage ./ phi).^rho, 2 ).^(1/rho);
% labour_index = sum( (employment .* phi).^theta, 2 ).^(1/theta);
% RHS = ( phi .^ ((1-mu)/mu) ) .* ( wage .^ (-1/mu) .* ( (wage_index .^ (1/mu)) .* labour_index ) );

% gap = RHS - LHS;

% % often quite big gaps
% prop_gap = gap ./ LHS;
% % plot histogram of the proportional gap
% figure;
% histogram(prop_gap(:), 100);
% title('Proportional gap in local labour market clearing condition');
% xlabel('Proportional Gap');
% ylabel('Frequency');

% % get the proportion of those such that the error is less than 20% of the LHS
% count = sum(abs(prop_gap(:)) < 0.2)
% prop = count / length(prop_gap(:))
%     % only 24%
