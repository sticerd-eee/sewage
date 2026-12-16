%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%%% This function solves for wages that clear the commuting market, given
%%% workplace employment, residence employment, and bilateral commuting costs

%%% This function has been adapted from the solve_wages.m function to be
%%% faster, but produces the same results - I intend to merge these two 
%%% together but have not got round to it yet
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

function [wage, Ecprob] = solve_wages_fast(resident_count, employment, commuting_costs)
    % This program uses the following inputs
        % resident_count is a J x G matrix of resident counts for each workplace and group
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
        T = commuting_costs .^ (-epsi(g));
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
            w = w ./ mean(w);                % normalise to have mean 1, as wages identified up to scale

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


% notes:
    % need better justification of the power and the degeneracy of the convex combination (i.e. just taking the new values) in the update step - it seems to work well though and makes sense intuitively
        % formality: makes imp_emp = emp exactly holding constant multilateral resistance
        % intuition: with a few places with high commuting inflows, we get very large differences between imp_emp and emp in these places, and the large correction in these places (when power = 1) skews the following tradeshares, causing further big differences which leads to divergence
            % if we cut the conPar then convergence becomes very slow
            % solution - use the power to dampen the correction of large distances relative to smaller ones, protecting from divergence
    % produces the same max distance evolution as the slower version, suggesting it is correct (as long as the slow one is correct)
    % yields the same result with wildly different initial guesses (the ones commented out above), tentatively suggesting the solution is unique as in ARSW15 for these parameters
    % with crazy initial guesses (e.g. ones + exp(100*randn(J,G))) we get NaNs in the updating (coming from spiralling in the iteration) - I think the excessive dispersion undoes the effect of the power in the update step
        % it may be worth thinking how to deal with this as is done in the original script from Ahlfeldt's github (or otherwise), or just guess sensibly
    % do we need to demonstrate uniqueness of the solution here?