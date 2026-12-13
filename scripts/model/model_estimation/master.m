%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%% This is the master script that calls all other scripts in the folder
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%% Notes
% This file structure is based closely on the code from Gabriel Ahlfeldt's github page
% This code is available at https://github.com/Ahlfeldt/MRRH2018-toolkit/tree/main

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%


%% Preliminaries

clear;

% Root folder of working directory
% cd 'C:\Users\jpmcl\OneDrive\Documents\Economics\2026 Summer\Balboni RA\Code\BD WP code'
cd 'C:\Users\jpmcl\OneDrive\Documents\Economics\2026 Summer\Balboni RA\Code\BD WP code\model_local'

% add relevant paths
% addpath('scripts');
addpath('model estimation codes/model_estimation');
% addpath('data/input');
addpath('model data/processed/model_estimation');
% addpath('data/output');
addpath('estimation outputs/model_estimation');
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%


%% Set Parameters

% for now, we set parameters either from the literature or arbitrarily
% for this three group (H, M, and L) case, in the vectors, the order is [H, M, L]

global beta epsi mu sigma nu zeta G J                    
beta = [0.19, 0.21, 0.24];   % Cobb-Douglas parameters for both groups (calibrated)
epsi = [4.78, 5.25, 5.34];   % shape parameters of the Frechet distribution for both groups  (estimated)               
mu = 0.709;   % inverse elasticity of substitution between labour types (from Katz and Murphy 1992)
sigma = 4;    % elasticity of substitution in consumption (from Monte et al 2018)
nu = 0.53;   % elasticity of commuting cost with respect to distance (estimated)
zeta = 0.43;   % elasticity of trade cost with respect to distance (estimated)
G = numel(beta);   % number of groups g
J = 6772;   % number of locations = number of MSOAs in England we have OD data and travel time data on

save('model data\temp\parameters')  % save the parameters so they can be accessed by other scripts

% to-do:
    % add the remaining parameters
    % quantify them properly

%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%


%% Read in the data and invert for amenities
inversion
% this reads in the data and inverts the model to get amenities and productivities

%% Do counterfactuals
counterfactuals
% this executes our counterfactual exercises