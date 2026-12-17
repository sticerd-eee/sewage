%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% solve_wages.m
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

%%% DESCRIPTION:
% - this function solves for wages that clear the commuting market, given workplace employment, residence employment, and bilateral commuting costs

%%% NOTES:
    % the function loops over groups - it solves the commuter market clearing condition for every group separately
    % this function has been adapted from the comegaoptC.m function in the ARSW2015-toolkit repository on Gabriel Ahlfeldt's github
        % initially I used a slower version of this function, closer to comegaopt.m, which is in the archive of this folder: solve_wages_old. It produces the same results as this, but much slower
    % yields the same result with wildly different initial guesses (the ones commented out above), tentatively suggesting the solution is unique as in ARSW15 for these parameters
    % with crazy initial guesses (e.g. ones + exp(100*randn(J,G))) we get NaNs in the updating (coming from spiralling in the iteration) - I think the excessive dispersion undoes the effect of the power in the update step
        % it may be worth thinking how to deal with this as is done in the original script from Ahlfeldt's github (or otherwise), or just guess sensibly
    % there is no convex combination parameter here - this is because we implicitly set it to 1 (i.e. start from exactly the updated version)
        % instead, we do the dampening using a power on the ratio of observed/implied employment
            % formal justification: makes imp_emp = emp exactly holding constant multilateral resistance
            % intuition: with a few places with high commuting inflows, we get very large differences between imp_emp and emp in these places, and the large correction in these places (when power = 1) skews the following tradeshares, causing further big differences which leads to divergence
                % if we introduce a convex combination parameter below 1, then convergence becomes very slow
                % solution - use the power to dampen the correction of large distances relative to smaller ones, protecting from divergence
    % wage normalisation between groups should be done here, rather than manually in the inversion script
        % at the moment we normalise wages within group to have mean 1, and therefore implicitly assume they all have the same average wage
    % all MSOAs have positive employment and resident count, so we don't need to worry about cases where it isn't
        % if this changes, see the original code from Ahlfeldt github
    % maybe best not to report wages if no convergence within our number of iterations - break and report an error instead


% please contact j.mcloughlin1@lse.ac.uk with any issues


%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

function [wage, Ecprob] = solve_wages(resident_count, employment, commuting_costs)
    % This program uses the following inputs
        % resident_count is a J x G matrix of resident counts for each residence and group
        % employment is a J x G matrix of observed workplace employment for each workplace and group
        % commuting_costs is a J x J matrix of bilateral commuting costs
    % This program produces the following outputs
        % wage is a J x G matrix of implied wages for each workplace and group
        % Ecprob is a J x J x G matrix of conditional commuting probabilities for each workplace and residence and group

    % print a starting announcement
    fprintf('<<<<<<<< Solving for wages... >>>>>>>>\n');
    
    % load in parameters and convert epsilon to column vector
    global J G epsi
    epsi = epsi(:);
 
    % set some parameters for the iteration
    precision = 6;         % precision of distance to check if it is almost zero
        % note that precision = 6 corresponds to a tolerance of 5*10^-7
    maxiter     = 30000;    % maximum iterations per group
    report_iter = 1000;      % print progress every n iterations
 
    % initialise outputs
    wage = ones(J, G);
    Ecprob = zeros(J, J, G);

    % begin loop over groups
    for g = 1:G

        % print group announcement
        fprintf('<<<<<<<< Starting group %d >>>>>>>>\n', g);

        % get the group-specific data required to compute the conditional commuting probabilities and implied employment (which doesn't depend on the wage)
        T = commuting_costs .^ (-epsi(g));  % inverse commuting costs, as this is how they appear in the equation
        N = resident_count(:, g);
        E = employment(:, g);
        e = epsi(g);

        % initialise the wage vector for this group, and the gap variable to check convergence
        w   = ones(J, 1);
            % some other ones, for testing:
            % rng(42)
            % w = ones(J, 1) + exp(5*randn(J, 1));
            % w = geornd(0.05, J, 1) + 1;
        gap = Inf;

        % loop over iterations until convergence or maxiter is reached
        for count = 1:maxiter

            % calculate implied employment at each workplace given the current wage vector
            we  = w .^ e;                    % J x 1 vector giving adjusted wages w_j^eps
            den = T * we;                    % J x 1 vector giving the multilateral resitnance term Phi_i, residence i's denominator in the commuting market clearing condition
            imp = we .* (T' * (N ./ den));   % J x 1 vector giving implied employment at workplace j - the right-hand side of the commutiing market clearing condition
        
            % get the distance between true employment and implied employment, and round to specified precision
            dist = abs(E - imp);
            gap = round(dist, precision);   

            % end the group-specific loop if convergence is achieved
            if gap == 0
                fprintf('Convergence achieved after %d iterations.\n', count);
                break
            end

            % otherwise update wages, using the same update step (with conPar = 1) as in solve_wages.m
            w = w .* (E ./ imp) .^ (1/e);
                % note that this update is doing:
                    % w .* (E ./ imp) scales w according to whether employment in reality is greater or less than what is implied by current wages
                        % if it is higher, wages must be higher - thus the new wage guess is higher
                    % rather than multiplying by (E ./ imp), we multiply by a power of it between 0 and 1, to dampen the adjustment
                        % we choose the power 1/epsilon_g, because this then makes implied employment equal to employment holding constant multilateral resistance term (i.e. if this didn't also update)
                    % there is also no dampening of the update through a convex combination - we do the dampening multiplicatively though the power

            % note that if we have NaNs, we can deal with them as in the original code - see Ahlfeldt's script

            % normalise wages to have mean 1, as wages identified up to scale
            w = w ./ mean(w);                

            % print iteration count and max abs distance if count is a multiple of report_iter
            if mod(count, report_iter) == 0
                fprintf('Iteration %d: max abs gap: %.6f\n', count, max(abs(dist)));
            end

            % print failure message if we have reached the maximum number of iterations
            if count == maxiter
                fprintf('Maximum number of iterations (%d) reached without convergence.\n', maxiter);
            end
        end

        % collect the wages together
        wage(:, g) = w;

        % collect the conditional commuting probabilities together
        we  = w .^ e;
        den = T * we;
        Ecprob(:, :, g) = (we' .* T) ./ den;

        % free the kernel before the next group
        clear T                              

    end

end
