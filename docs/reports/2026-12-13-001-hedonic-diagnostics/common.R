# Shared conventions for the local 250 m diagnostics. Run from the repository root.
suppressPackageStartupMessages({
  library(arrow)
  library(dplyr)
  library(fixest)
  library(here)
})
source(here::here("scripts", "R", "09_analysis", "utils_table_formatting.R"))
root <- here::here("docs", "reports", "2026-12-13-001-hedonic-diagnostics")
dir.create(file.path(root,"cache"), showWarnings = FALSE)
dir.create(file.path(root,"results"), showWarnings = FALSE)
setFixest_nthreads(2)
data.table::setDTthreads(2)
arrow::set_cpu_count(2)
markets <- c("Sales","Rentals")
time_names <- c("None","Linear trend","Linear trend + calendar quarter","Year",
                "Year-quarter","LAD x year","LAD x year + calendar quarter")
fe <- c("lsoa","lsoa","lsoa + cq","lsoa + year","lsoa + yq",
        "lsoa + lad^year","lsoa + lad^year + cq")
cache_path <- function(market, radius) file.path(root,"cache",paste0(market,radius,".rds"))
get_data <- function(market, radius=250L, complete=TRUE) {
  d <- readRDS(cache_path(market,radius))
  if (complete) d <- d[is.finite(d$x) & is.finite(d$hours),]
  d
}
base_ctrl <- function(market, spec) {
  pc <- switch(market, Sales="property_type + old_new + duration",
               Rentals="property_type + bedrooms + bathrooms",stop("Unknown market"))
  if (spec %in% c(2,3)) paste(pc,"+ trend") else pc
}
model_formula <- function(market,spec,rhs="x",outcome="log_price") {
  as.formula(paste(outcome,"~",rhs,"+",base_ctrl(market,spec),"|",fe[spec]))
}
fit_one <- function(d,market,spec,rhs="x",outcome="log_price") {
  f <- model_formula(market,spec,rhs,outcome)
  feols(f,d,vcov=spatial_vcov(),notes=FALSE)
}
fit_grid <- function(d,market,variant,rhs="x",terms="x",specs=1:7,outcome="log_price") {
  bind_rows(lapply(specs,function(i) {
    m <- fit_one(d,market,i,rhs,outcome)
    b <- coef(m)[terms]
    s <- se(m)[terms]
    stopifnot(all(is.finite(b)),all(is.finite(s)),all(s>0))
    sd_x <- NA_real_
    if (length(terms)==1L && identical(rhs,terms) && terms %in% names(d)) {
      dd <- d[obs(m),,drop=FALSE]
      f <- model_formula(market,i,"1",terms)
      r <- resid(feols(f,dd,fixef.rm="none",vcov="iid",notes=FALSE))
      sd_x <- sqrt(mean(r^2))
    }
    data.frame(market=market,spec=i,variant=variant,term=terms,b=unname(b),se=unname(s),
               n=nobs(m),sd_x=sd_x)
  }))
}
save_rows <- function(rows,name) {
  path <- file.path(root,"results",paste0(name,".json"))
  jsonlite::write_json(rows,path,digits=NA,na="null",pretty=FALSE)
  message(nrow(rows)," rows in ",path)
}
