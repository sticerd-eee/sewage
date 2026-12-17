%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% master.m
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

%%% DESCRIPTION:
% - this is the master script that sets parameters and calls all other scripts in the folder   

%%% NOTES:
    % the file structure is based closely on the code from Gabriel Ahlfeldt's github page
        % see https://github.com/Ahlfeldt/MRRH2018-toolkit/tree/main
    % the inversion script runs but is a work in progress
    % the counterfactual script is empty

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



%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% Set Parameters

% set parameter values, and save them so they can be accessed across scripts
% for this three group (H, M, and L) case, in the vectors, the order is [H, M, L]

global beta epsi mu sigma nu zeta gamma G J                    
beta = [0.188, 0.209, 0.234];   % Cobb-Douglas parameters for both groups (calibrated)
epsi = [4.77, 5.25, 5.33];   % shape parameters of the Frechet distribution for both groups  (estimated)               
mu = 0.709;   % inverse elasticity of substitution between labour types (from Katz and Murphy 1992)
sigma = 4;    % elasticity of substitution in consumption (from Monte et al 2018)
nu = 0.540;   % elasticity of commuting cost with respect to distance (estimated)
zeta = 0.438;   % elasticity of trade cost with respect to distance (estimated)
gamma = 0.1;   % agglomeration elasticity in production
G = numel(beta);   % number of groups g
J = 6772;   % number of locations = number of MSOAs in England we have OD data and travel time data on

save('data\temp\parameters')  % save the parameters so they can be accessed by other scripts



%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% Read in the data and invert for amenities
inversion
% this reads in the data and inverts the model to get amenities and productivities


%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% Do counterfactuals
counterfactuals
% this executes our counterfactual exercises