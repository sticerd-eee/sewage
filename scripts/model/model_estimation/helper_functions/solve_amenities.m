%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
%% solve_amenities.m
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

%%% DESCRIPTION:
% - this function recovers fundamental productivities A_j that satisfy the income equals expenditure condition
% - it then uses them to compute the tradable goods price index and the amenities index
% - this function is adapted from the solveProductTradeTK function on Gabriel Ahlfeldt's github page (in the MRRH18 repo)


%%% NOTES:
    % since productivities and price indices are group-invariant, the only place we do things separately by group is when we impute amenities at the end
    % should write the amenity calculation in a more elegant way (e.g. using matrix algebra)
    % the code yields the same result with wildly different initial guesses (the ones commented out under the initial guess)
        % this tentatively suggests the solution is unique for these parameters
        % with very strange initial guesses (e.g. ones + exp(100*randn(J, 1))) that undoes the effect of the power in the update step, it diverges (i.e. we get NaNs) - is this a problem? Or can we just guess sensibly?
    % normalisation of productivities scales the price index arbitrarily and therefore amenities, but amenities get normalised and so this isn't a problem
        % why do we have to normalise productivities?
    % defence of the square root in the update step: with a few places with high commuting inflows, we get very large differences between imp_emp and emp in these places, and the large correction in these places (when power = 1) skews the following tradeshares, causing further big differences which leads to divergence
        % if we cut the conPar then convergence becomes very slow
        % solution - use the power to dampen the correction of large distances relative to smaller ones, protecting from divergence
    % struggles to converge to very high precision - why?
        % potentially due to non-zero tolerance in the wage function?


% please contact j.mcloughlin1@lse.ac.uk with any issues


%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%



function [productivities, price_index, log_amenity] = solve_amenities(employment, resident_count, wage, expenditure, trade_costs, commuting_costs, land_price, prod_shifters)
 % This program uses the following inputs
        % employment is a group-specific J x G matrix of workplace employment
        % resident_count is a J x G matrix of resident counts by group
        % wage is a group-specific J x G matrix of observed wages at the workplace
        % expenditure is a group-specific J x G matrix of expected expenditure at residence (not discounted by commuting costs - see inversion script)
        % trade_costs is a J x J matrix of bilateral trade costs (with entry i,j denoting the cost of shipping goods from workplace j to residence i)
        % commuting_costs is a J x J matrix of bilateral commuting costs (with entry i,j denoting the cost of commuting from residence i to workplace j)
        % land_price is a J x 1 vector of observed land prices
    % This program produces the following outputs
        % productivities is a J x 1 vector of productivities A_j
        % price_index is a J x 1 vector of price indices
        % log_amenity is a J x G matrix of group-specific log amenities

    % print a starting announcement
    fprintf('<<<<<<<< Solving for amenities... >>>>>>>>\n');

    % Make global scalars accessible
    global sigma beta epsi mu J G

    % convert parameter vectors to columns
    beta = beta(:);
    epsi = epsi(:);
    
    % Maximum number of iterations before ending the loop and throwing a nonconverge error.
    maxiter = 1000;
    % Number of iterations between reports on distance to convergence
    report_iter = 25;
    % Rounding precision of distance to check if it is almost zero.
    precision = 5;
        % precision = 5 corresponds to a tolerance of 5*10^-6
    % parameter to compute the convex combination between old and updated productivities
    conPar = 0.1;

    % Initialize productivity vector
    productivities = ones(J, 1);   % Set productivity A_i guesses to 1
        % other productivity vectors for testing:
        % rng(42)
        % productivities = exp(5*randn(J, 1));
        % productivities = geornd(0.05, J, 1) + 1;

    % Initialize iteration count
    count = 0;         

    % compute the variables which can be directly computed from the inputs, for speed
        % wage index (W_j)
        rho = 1 - 1/mu;
        wage_index = sum( (wage ./ prod_shifters).^rho, 2 ).^(1/rho);
        % total expenditure (sum_g Y_gi)
        expenditure_total = sum(expenditure, 2);       % just a sum across columns (i.e. over groups)


    % The following loop takes the productivity vector, computes the implied tradeshares
    % and hence expenditure on goods from each workplace, and then updates the productivity 
    % vector based on the difference between income and expenditure at each workplace

    % The loop runs as long as distance is not (almost) zero for some locations, and the iteration count is lower than maxiter
    while count < maxiter

        % Compute tradeshares pi_ij with current productivity vector

        num = (wage_index ./ productivities) .^ (1 - sigma);    % Get an expression for the numerator, omitting trade costs, for each location (as a column vector)
        num = repmat(num', J, 1);                                       % Duplicate the (transposed) vector above to give a JxJ matrix where each row is the same (reflecting the fact that aside from the trade costs, the numerator only depends on the source location j)
        nummat = trade_costs.^(1 - sigma) .* num;                       % Multiply by trade cost component to obtain the numerator in matrix form (each row will be the same if there are homogeneous trade costs across destinations, i.e. tau_ij = tau_j)
                
        denom = sum(nummat, 2);                                         % Compute the denominator by taking the sums across rows (i.e. across source locations j) for each destination i - note that under homogeneous trade costs across destinations, these will all be the same)
        denommat = repmat(denom, 1, J);                                % Now replicate this vector J times to get a JxJ matrix, with all columns the same (as the denominator is the same for every origin j for a given destination i)
        
        tradeshares = nummat./denommat;                             % piecewise division yields the result
        

        % Compute expenditure at each workplace by taking the product of total expenditure with the tradeshares
        expenditure_at_workplace = tradeshares' * expenditure_total;         % standard matrix multiplication, with the transpose of tradeshares, to get sum_i ( pi_{ij} * (sum_g Y_gi) )

        % Compute income sourced from each workplace j (i.e. total payments to labour)
        income = sum(wage .* employment, 2);   % just row sums of the elementwise product: sum group-specific labour income payments over all groups

        % Update distance
        dist = round(abs(income - expenditure_at_workplace), precision);   
            % dist is a J x 1 vector of the absolute difference between income and expenditure at each workplace, whose minimisation is the objective of the algorithm

        % Check convergence
        if dist == 0           % i.e. if every entry is zero to our specified precision
            
            % If converged, compute price index and amenities

            % get the own tradeshare
            owntradeshares = diag(tradeshares);

            % get own trade cost (presumably we normalise to 1? I've done this below)

            % now compute price indices
            price_index = (owntradeshares .^ ( 1./(sigma-1) )) .* ( wage_index./productivities );

            % finally compute amenities: this is done as in the notes at the end of the inversion file
                % we just sub everything we have into the expression for amenities derived in the notes

            % initialise the amenity matrix
            log_amenity = zeros(J, G);

            % impute relevant quantities
            resident_shares = resident_count ./ sum(resident_count, 1);  % divide by the column sum (= total number of group-g residents in the economy)
            log_commuting_costs = log(commuting_costs);

            % begin the loop over groups to compute group-specific log amenities
            for g = 1:G
                beta_g = beta(g);
                epsi_g  = epsi(g);

                % compute the commuting-access term: sum_j w_gjt^epsi * exp(-kappa_ij * epsi)
                w_epsi = (wage(:, g)').^epsi_g;
                access = (exp(-log_commuting_costs * epsi_g)) * w_epsi';

                log_amenity(:, g) = (1/epsi_g) .* log(resident_shares(:, g)) ...
                            + (1 - beta_g) .* log(price_index) ...
                            + beta_g .* log(land_price) ...
                            - (1/epsi_g) .* log(access);
                % we omit the utility term here - log amenities are identified up to an additive constant

                % subtract off the mean to normalise within-group
                log_amenity(:, g) = log_amenity(:, g) - mean(log_amenity(:, g));
            end

            % If converged print a completion message and break the loop
            fprintf('Convergence achieved after %d iterations.\n', count);
            return

        else % continue
            % Update productivities
            product_up = productivities .* ((income./expenditure_at_workplace).^(1/2));           
                % intuition: if worker income exceeds expenditure, firms in j are not attracting enough revenues. Need to be more productive to attract more revenues and rationalise wage bill under zero profits
                % we use a square root in the update step to dampen the correction of large distances relative to smaller ones, protecting from divergence - see the note at the end
            productivities = conPar .* product_up + (1 - conPar) .* productivities;       % Update guess to convex combination of old and new guesses
            productivities = productivities ./ mean(productivities);                      % Productivity is identified up to a constant. Therefore we normalize by the mean

            % Update iteration count
            count = count + 1;
        end

        % print iteration count and max abs distance if count is a multiple of report_iter
        if mod(count, report_iter) == 0
            fprintf('Iteration count: %d, max abs distance: %.6f\n', count, max(abs(dist)));
        end

    end

    % If not converged within 'maxiter' iterations, throw an error
    error('No convergence achieved within the maximum number of iterations!');

end
