%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%
% solve_wages_old.m
%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

%%% DESCRIPTION: 
% - This function solves for wages that clear the commuting market, given workplace employment, residence employment, and bilateral commuting costs

%%% NOTES:
    % this function has been adapted from the comegaoptC.m function in the ARSW2015-toolkit repository on Gabriel Ahlfeldt's github
    % it has now been superseded by the solve_wages.m function in the helper_functions folder
        % solve_wages.m does the same thing (when we set conPar = 1 below), but faster
        % as a result, PLEASE REFER TO THIS NEWER VERSION


% please contact j.mcloughlin1@lse.ac.uk with any issues



%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%%

function [wage, Ecprob] = solve_wages_old(resident_count, employment, commuting_costs)
    % This program uses the following inputs
        % resident_count is a J x G matrix of resident counts for each workplace and group
        % employment is a J x G matrix of observed workplace employment for each workplace and group
        % commuting_costs is a J x J matrix of bilateral commuting costs
    % This program produces the following outputs
        % wage is a J x G matrix of implied wages for each workplace and group
        % Ecprob is a J x J x G matrix of conditional commuting probabilities for each workplace and residence and group

    
    % Make global scalars accessible
    global J G epsi

    % convert parameter vectors to columns
    epsi = epsi(:);

    % initialise relevant counters, the wages, and other relevant variable

    % Maximum number of iterations before ending the loop and throwing a nonconverge error.
    maxiter = 2000;
    % Number of iterations between reports on distance to convergence
    report_iter = 50;
    % Count variable
    count = 0;  
    % Rounding precision of distance to check if it is almost zero.
    precision = 2;
    % parameter to compute the convex combination between old and updated productivities
    conPar = 1;
    % an empty array to hold implied employment from resident counts and current conditional commuting probabilities
    imp_employment = zeros(J, G);
    % an empty array to hold conditional commuting probabilities
    Ecprob = zeros(J, J, G);
    % take the commuting costs to the power of epsilon for each group
    commuting_costs_power = zeros(J, J, G);
    for g = 1:G
        commuting_costs_power(:,:,g) = commuting_costs.^epsi(g);
    end
    % initalise wages
    wage = ones(J, G);


    % All MSOAs have positive employment and resident count, so we don't need to worry about cases where it isn't
        % if this changes, see the original code from Ahlfeldt github


    % Run loop as long as distance is not (almost) zero and iteration count is lower than *maxiter*.
    while count < maxiter

        %%% Alternative faster code is available - see original script from Ahlfeldt %%%

        % for now, compute all of this in a loop over groups, but try to speed this up later
        
        % for each group, get implied employment from conditional commuting probabilities (themselves implied by wages) and resident counts
        for g = 1:G

            % % compute conditional commuting probabilities under current wages
            % % this is commented out because we have a faster version below!

            %     % Rows (indexed i) are residence locations, columns (indexed j) are workplace locations - corresponds to our (i,j) notation
            % Eomegamat=repmat(wage(:, g)', J, 1);                                           % we create a J x J matrix containing in entry (i,j) the wage in workplace j
            % Ecnummat= (Eomegamat.^epsi(g)) ./ commuting_costs_power(:,:,g);                % we take the wage to the power epsi(g), then divide by the commmuting cost for (i,j) also raised to epsi(g). Corresponds to computing the numerator in the commuting market clearing condition
            % Ecdenom=sum(Ecnummat, 2);                                                      % we compute the multilateral resistance term for each pair (i,j) - this is the sum over all commuting-cost-deflated transformed wages from the residence i (i.e. we sum over all workplaces for each residence)
            % Ecdenommat=repmat(Ecdenom, 1, J);                                              % we create a J x J matrix that has the column vector from above copied into J columns (as for a given origin i, the multilateral resistance term doesn't depend on the destination j). This matrix contains the denominator in the commuting market clearing condition for each pair (i,j)
            % Ecprob(:, :, g)=Ecnummat./Ecdenommat;                                          % we create the conditional commuting probabilities by dividing
                        
            % % Calculate implied employment from commuting probabilities and resident counts, by multiplying with a transpose
            % imp_employment(:,g)=Ecprob(:, :, g)' * resident_count(:,g);                 % this is just the summation over residences i in the commuting market clearing condition


            % an equivalent, but faster, way to do the above is as follows (which is why the above is commented out):
            we  = wage(:,g).^epsi(g);                      % J x 1 vector of transformed wages for group g
            num = we' ./ commuting_costs_power(:,:,g);     % computes the numerator: (i,j) = w_j^eps / d_ij^eps
            Ecprob(:,:,g) = num ./ sum(num,2);             % computes the conditional commuting probability more directly, via implicit expansion in this element-wise division
            imp_employment(:,g) = num' * (resident_count(:,g) ./ sum(num,2));    % computes implied employment

        end

        % Compute absolute distance between true employment and implied employment, to specified precision
        gap = round(abs(employment - imp_employment), precision);   

        % Check convergence
        if gap == 0         % i.e. if every element is 0

            % If converged print a completion message and break the loop
            fprintf('Convergence achieved after %d iterations.\n', count);
            return

        else

            % If not converged, update our guess (CLAUDE SUGGESTS THIS EXPONENT - MAKES IMP_EMP = EMP EXACTLY HOLDING CONSTANT MULTILATERAL RESISTANCE)
            wage_up = ((employment ./ imp_employment).^ (1./epsi(:)')) .* wage;                                          % Create new gesses of transformed wages. We inflate current guess by the ratio of observed workplace emloyment over predicted workplace employment
            % Intuitively, we will need greater transformed wages to rationalize data if we observe more workplace employment than we predict
        
            % if we have NaNs, we can deal with them as in the original code - see the script

            % take a convex combination
            wage = conPar * wage_up + (1 - conPar) * wage;

            % normalise to have mean 1 (as wages are only identified up to scale)
            wage = wage ./ mean(wage);

            % update count
            count = count + 1;

            % print iteration count and max abs distance if count is a multiple of 100
            if mod(count, report_iter) == 0
                fprintf('Iteration %d: max abs gap by group: %s\n', count, num2str(max(abs(gap), [], 1), '%12.2f'));
            end

            % print failure message if we have reached the maximum number of iterations
            if count == maxiter
                fprintf('Maximum number of iterations (%d) reached without convergence.\n', maxiter);
            end

        end     
    
    end
        
    % more work has to be done here if we have some employment/workplace counts with zeros
    % if this is required, see original code

% notes:
    % need better justification of the power in the update step - it seems to work well though and makes sense intuitively
        % formality: with conPar = 1, this makes imp_emp = emp exactly holding constant multilateral resistance
        % intuition: with a few places with high commuting inflows, we get very large differences between imp_emp and emp in these places, and the large correction in these places (when power = 1) skews the following tradeshares, causing further big differences which leads to divergence
            % if we cut the conPar then convergence becomes very slow
            % solution - use the power to dampen the correction of large distances relative to smaller ones, protecting from divergence
    % unless crazy initial guess (e.g. ones + exp(100*randn(J,G))) that undoes the effect of the power in the update step, it seems to converge nicely regardless of initial guess
    % with crazy initial guesses we get NaNs in the updating (coming from spiralling in the iteration) - may be worth thinking how to deal with this as is done in the original script from Ahlfeldt's github (or otherwise), or just guess sensibly
    % do we need to demonstrate uniqueness of the solution here?