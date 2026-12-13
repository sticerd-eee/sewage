################################################
# frechet_shape_rush_hour_PPML.R
################################################

# this is TEMPORARY:
  # - either someone runs the ivpoisson estimation in Stata/MP to get the standard errors more reliably
  # - or we think more carefully about the applicability of this bootstrap procedure, and clean the code up more

# DESCRIPTION: exactly the same as frechet_shape_rush_hour_PPML.do, but
#   we also estimate the standard errors of the control function estimate
#   using a pigeonhole bootstrap, following Davezies et al (2018). The
#   control-function standard errors bootstrap both estimation stages.

# NOTES
#   - need to confirm that this is the appropriate bootstrap to be using
#   - need to investigate the extent to which the regularity properties of Davezies et al (2018) go through to this setting

##################################
# please contact j.mcloughlin1@lse.ac.uk with any issues
##################################



################################################

# install packages
library(data.table)
library(fixest)

# set the working directory and input/output paths
root <- "C:/Users/jpmcl/OneDrive/Documents/Economics/2026 Summer/Balboni RA/Code/BD WP code/model_local"
setwd(root)
block_folder <- "model data/processed/travel times/MSOA rush hour times"
output_folder <- "estimation outputs/parameter_estimation/results"
groups <- c("high", "mid", "low")

# write a function to read in csvs
read_csv <- function(path) {
  x <- fread(path, colClasses = list(character = 1:2), showProgress = TRUE)
  setnames(x, tolower(names(x)))
  x
}


# READ IN DATA

# Read all exported OD blocks, retaining the travel-time universe, including
# self-pairs and zero flows. The first two CSV columns are the MSOA codes.
block_files <- sort(list.files(block_folder,
  pattern = "^rush_hour_travel_cost_od_block_.*\\.csv$", full.names = TRUE))

travel_times <- rbindlist(lapply(block_files, function(path) {
  message("Reading ", path, "...")
  x <- read_csv(path)
  x <- x[, .(originname, destinationname, total_time, total_distance)]
  setnames(x, c("origin", "destination", "time_min", "dist_meters"))
  x
}))

# read in the commuting flows
flows <- read_csv("model data/processed/model_estimation/OD_matrix_NSSEC_2011_MSOA_tidy.csv")
flows <- flows[, .(origin, destination, high, mid, low)]





# MERGE TRAVEL FLOWS WITH TRAVEL TIMES

# A left join on travel times implements Stata's merge followed by dropping
# flow-only records. Only genuinely unmatched flow records are set to zero.
flows[, flow_record := TRUE]
analysis <- merge(travel_times, flows, by = c("origin", "destination"),
                  all.x = TRUE, sort = TRUE)
for (group in groups) {
  set(analysis, i = which(is.na(analysis$flow_record)), j = group, value = 0)
  # Stata's summarize ignores missing values; missing matched flows stay missing.
  group_total <- sum(analysis[[group]], na.rm = TRUE)
  analysis[, (paste0("prob_", group)) := get(group) / group_total]
}

# clean up and make new variables
analysis[, flow_record := NULL]
rm(travel_times, flows)
gc()

analysis[, ln_time := fifelse(!is.na(time_min) & time_min > 0, log(time_min), NA_real_)]
analysis[, sample_ppml := origin != destination]
analysis[, origin_id := match(origin, sort(unique(origin)))]
analysis[, destination_id := match(destination, sort(unique(destination)))]



# DO THE BASELINE PPML REGRESSION

# Both cluster dimensions are the fixed-effect dimensions. fixest removes
# singleton and all-zero FE groups; its separation detection and finite-sample
# corrections may differ from ppmlhdfe, so compare samples and inference.
estimate_ppml <- function(data, extra_term = FALSE) {
  rhs <- if (extra_term) "ln_time + cf_resid" else "ln_time"
  result <- lapply(groups, function(group) {
    formula <- as.formula(paste(group, "~", rhs, "| origin_id + destination_id"))
    fepois(formula, data = data, vcov = ~origin_id + destination_id,
           fixef.rm = "perfect_fit")
  })
  setNames(result, groups)
}

ppml_data <- analysis[sample_ppml & !is.na(ln_time)]
gravity_ppml <- estimate_ppml(ppml_data)
rm(ppml_data)
print(etable(gravity_ppml, digits = 3, fitstat = ~ n + pr2))

# fixest can write the LaTeX tables directly using the clustered standard
# errors stored in each model. The control-function table omits pseudo R2,
# matching the Stata output.
write_table <- function(models, path, control = FALSE, vcov = NULL) {
  etable(models, vcov = vcov, tex = TRUE, file = path, replace = TRUE,
         depvar = FALSE,
         style.tex = style.tex(model.title = "", var.title = "\\midrule",
                               fixef.title = "", stats.title = "",
                               tablefoot = TRUE,
                               tablefoot.value = "$^{*}$ p < 0.10, $^{**}$ p < 0.05, $^{***}$ p < 0.01."),
         extralines = list(":tex:\\midrule\nGroup" = c("High", "Mid", "Low")),
         dict = c(ln_time = "Log road travel time",
                  cf_resid = "Control-function residual",
                  origin_id = "Origin fixed effects",
                  destination_id = "Destination fixed effects"),
         digits = "r3", digits.stats = 3,
         fitstat = if (control) ~ n else ~ n + pr2,
         signif.code = c("***" = 0.01, "**" = 0.05, "*" = 0.10))
  message("Results saved to ", path)
}

write_table(gravity_ppml, file.path(output_folder, "commuting_gravity_rush_hour_PPML_R.tex"))






# CONTROL FUNCTION PPML WITH TWO-WAY (PIGEONHOLE) CLUSTER BOOTSTRAP


# Match each OD pair to its straight-line distance.
distances <- read_csv("model data/processed/planar distances/MSOA_straight_line_distances.csv")
distances <- distances[, .(origin, destination, straight_line_dist_meters)]
if (anyDuplicated(distances, by = c("origin", "destination"))) {
  stop("Straight-line distances contain duplicate origin-destination pairs.")
}
analysis <- merge(analysis, distances, by = c("origin", "destination"), sort = TRUE)
rm(distances)
analysis[, ln_planar_dist := fifelse(!is.na(straight_line_dist_meters) & straight_line_dist_meters > 0,
                                     log(straight_line_dist_meters), NA_real_)]

# Keep the common first-stage sample, including zero commuting flows.
cf_data <- analysis[sample_ppml & !is.na(ln_time) & !is.na(ln_planar_dist),
                    .(origin_id, destination_id, ln_time, ln_planar_dist, high, mid, low)]
rm(analysis)
gc()


# write a function that estimates both stages of the PPML control function model, on a specified sample (ie. the weights)
fit_control <- function(data, weighted = FALSE) {

  # allow for bootstrap weights (i.e. selected pairs)
  weights <- if (weighted) ~boot_weight else NULL

  # do the first stage estimation
  first_stage <- feols(ln_time ~ ln_planar_dist | origin_id + destination_id,
                       data = data, weights = weights, fixef.rm = "singletons")
  data[, cf_resid := NA_real_]
  set(data, i = obs(first_stage), j = "cf_resid", value = as.numeric(resid(first_stage)))
  rm(first_stage)
  gc()

  # do the second stage estimation, for each group
  models <- lapply(groups, function(group) {
    formula <- as.formula(paste(group, "~ ln_time + cf_resid | origin_id + destination_id"))
    fepois(formula, data = data, weights = weights, vcov = ~origin_id + destination_id, fixef.rm = "perfect_fit")
  })
  setNames(models, groups)  # name each of the estimation results according to their group
}


# estimate the model on the overall sample
gravity_control <- fit_control(cf_data)
# terms <- c("ln_time", "cf_resid")
# if (any(vapply(gravity_control, function(model) !all(terms %in% names(coef(model))), logical(1)))) {
#   stop("A control-function coefficient was omitted from the original estimates.")
# }
write_table(gravity_control, file.path(output_folder, "commuting_gravity_rush_hour_PPML_control_R.tex"), control = TRUE)
rm(gravity_control)


# now do the bootstrap
# we use a two-way/pidgeonhole bootstrap, which draws origins and destinations separately
# this is the equivalent of clustering by origin and destination

# set parameters
bootstrap_replications <- 30
bootstrap_file <- file.path(output_folder, "commuting_gravity_rush_hour_PPML_bootstrap.csv")
terms <- c("ln_time", "cf_resid")
# note that we set the seed within the iteration procedure


# define a function that does it, with arguments for the iteration we start and end at
# i.e. existing iterations are skipped, so an interrupted or failed iteration can be run again
# each iteration has a reproducible seed.
run_bootstrap <- function(start, end, path = bootstrap_file) {
  if (start < 1 || end < start || start != as.integer(start) || end != as.integer(end)) {
    stop("Choose whole iteration numbers with 1 <= start <= end.")
  }

  # read and check existing results
  previous <- if (file.exists(path)) fread(path) else NULL
  if (!is.null(previous)) {
    if (!identical(names(previous), c("iteration", "group", terms)) ||
        anyDuplicated(previous, by = c("iteration", "group")) ||
        any(!previous$group %in% groups) ||
        any(!is.finite(previous$ln_time) | !is.finite(previous$cf_resid)) ||
        any(previous[, .N, by = iteration]$N != length(groups))) {
      stop("The bootstrap CSV has missing, duplicate or invalid rows; inspect it before resuming.")
    }
  }

  # identify origins and destinations
  origins <- unique(cf_data$origin_id)
  destinations <- unique(cf_data$destination_id)
  origin_index <- match(cf_data$origin_id, origins)
  destination_index <- match(cf_data$destination_id, destinations)

  # loop through the requested iterations
  for (iteration in seq.int(start, end)) {

    if (!is.null(previous) && iteration %in% previous$iteration) {
      message("Skipping saved iteration ", iteration)
      next
    }

    message("Bootstrap iteration ", iteration)

    # set iteration seed
    set.seed(iteration) # iteration 1 uses seed 1, regardless of where the run starts
    
    # draw the bootstrap sample
    origin_counts <- tabulate(sample.int(length(origins), replace = TRUE), nbins = length(origins))
    destination_counts <- tabulate(sample.int(length(destinations), replace = TRUE), nbins = length(destinations))
    boot_weight <- origin_counts[origin_index] * destination_counts[destination_index]
    boot_data <- cf_data[boot_weight > 0]
    boot_data[, boot_weight := boot_weight[boot_weight > 0]]

    # estimate both stages (with fit_control) and extract coefficients
    estimates <- local({
      models <- fit_control(boot_data, weighted = TRUE)
      sapply(models, function(model) coef(model)[terms])
    })
    if (any(!is.finite(estimates))) stop("A bootstrap coefficient is missing or non-finite.")
    
    # save the iteration, writing it to the file, and clear temporary objects
    results <- data.table(iteration = iteration, group = groups,
                          ln_time = estimates["ln_time", ], cf_resid = estimates["cf_resid", ])
    fwrite(results, path, append = file.exists(path))
    rm(boot_data, boot_weight, estimates, results)
    gc()
  }
}


# run the function
run_bootstrap(start = 1, end = bootstrap_replications)


# read in the csv of results
bootstrap_results <- fread(bootstrap_file)[iteration %in% seq_len(bootstrap_replications)]

# check them
if (uniqueN(bootstrap_results$iteration) != bootstrap_replications) {
  stop("Some requested bootstrap iterations are missing; run them before calculating standard errors.")
}
if (uniqueN(bootstrap_results$iteration) < 2) stop("At least two bootstrap iterations are needed.")

# calculate a covariance matrix for each group
bootstrap_vcov <- lapply(groups, function(group_name) {
  cov(as.matrix(bootstrap_results[group == group_name, ..terms]))
})
names(bootstrap_vcov) <- groups


# reestimate the model on the overall sample
gravity_control <- fit_control(cf_data)

# produce and save the table
print(etable(gravity_control, vcov = bootstrap_vcov, digits = "r3", fitstat = ~n))
write_table(gravity_control,
            file.path(output_folder, "commuting_gravity_rush_hour_PPML_control_R_bootstrap.tex"),
            control = TRUE, vcov = bootstrap_vcov)
