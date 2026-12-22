source(here::here("docs","reports","2026-12-14-002-hedonic-control-explorer","estimate.R"))
args <- as.integer(commandArgs(TRUE))
stopifnot(length(args)==3,args[1]>=0,args[2]>args[1],args[3]%in%radii)
run_grid(args[1],args[2],args[3])
