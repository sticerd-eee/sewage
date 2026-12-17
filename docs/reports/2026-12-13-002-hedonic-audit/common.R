suppressPackageStartupMessages({library(arrow); library(data.table); library(fixest); library(here)})
setDTthreads(2); arrow::set_cpu_count(2); setFixest_nthreads(1)
options(arrow.use_altrep=FALSE, digits=12)
root <- here("docs","reports","2026-12-13-002-hedonic-audit")
old <- here("docs","reports","2026-12-13-001-hedonic-diagnostics","results")
input <- function(...) here("data","processed",...)
cache <- function(key) file.path(root,"cache",paste0(key,".rds"))
output <- function(x,key) fwrite(x,file.path(root,"results",paste0(key,".csv")))
ref <- function(key) as.data.table(jsonlite::fromJSON(file.path(old,paste0(key,".json"))))
markets <- c("Sales","Rentals")
read_market <- function(m) readRDS(cache(m))[is.finite(x)&is.finite(hours)]
controls <- function(m) if(m=="Sales")"property_type + old_new + duration" else "property_type + bedrooms + bathrooms"
fixed <- c("lsoa","lsoa","lsoa+cq","lsoa+year","lsoa+yq","lsoa+dy","lsoa+dy+cq")
formula_for <- function(m,s,out="log_price",rhs="x",add=NULL,pc=TRUE,fe=fixed[s]) {
  vars <- c(rhs, if(pc) controls(m),if(s%in%2:3)"trend",add)
  as.formula(paste(out,"~",paste(vars,collapse=" + "),"|",fe))
}
fit <- function(d,m,s,...,v=conley(1),drop=TRUE) feols(formula_for(m,s,...),data=d,
  notes=FALSE,fixef.rm=if(drop)"perfect_fit" else "none",vcov=v,fixef.tol=1e-8)
partial <- function(d,m,s,out,...) resid(fit(d,m,s,out=out,rhs="1",...,v="iid",drop=FALSE))
slope <- function(a,b) sum(a*b)/sum(a*a)
stat <- function(f) data.table(n=nobs(f),b=unname(coef(f)["x"]),se=unname(se(f)["x"]))
many <- function(x) rbindlist(x,fill=TRUE)
