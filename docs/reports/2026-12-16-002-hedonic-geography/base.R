# All identifying data stay in the temporary directory.
source(here::here("docs","reports","2026-12-14-001-spatial-hedonics","design.R"))
stopifnot(packageVersion("fixest")=="0.14.1")
out <- here("docs","reports","2026-12-16-002-hedonic-geography")
scratch <- Sys.getenv("SCALE_TMP")
stopifnot(dir.exists(scratch))
keyfile <- function(m,r) file.path(scratch,paste0(m,r,".rds"))
write_result <- function(a,name) jsonlite::write_json(a,file.path(out,paste0(name,".json")),digits=12,pretty=TRUE)
radii <- c(250L,500L,1000L)
places <- c("district","msoa","lsoa")
clocks <- c("YQ","DY")
spec <- function(place,clock) {
  if(clock=="YQ") return(paste(place,"+ yq"))
  if(place=="district") "dy + cq" else paste(place,"+ dy + cq")
}
fit_scale <- function(d,m,fe,lhs="log_price",rhs="x",v="iid",drop=FALSE) {
  f <- as.formula(paste(lhs,"~",rhs,"+",controls(m),"|",fe))
  feols(f,data=d,vcov=v,fixef.rm=if(drop)"perfect_fit" else "none",
        fixef.tol=1e-8,notes=FALSE,nthreads=1)
}
keep_common <- function(d,m) {
  # Iteratively trim singletons for the union of the six FE structures.
  repeat {
    i <- obs(fit_scale(d,m,"lsoa + msoa + district + dy + cq + yq",drop=TRUE))
    if(length(i)==nrow(d))return(d)
    d <- d[i]
  }
}
report <- function() {
  grids <- c(`250`="fe_grid.json",`500`="fe_grid_500m.json",`1000`="fe_grid_1000m.json")
  p <- rbindlist(lapply(names(grids),function(r) {
    g <- as.data.table(jsonlite::fromJSON(here("docs","reports","2026-11-16-001-hedonic-fe-specifications","results",grids[[r]])))
    g[,radius:=as.integer(r)]
  }))
  p <- p[controls==TRUE & time %in% c("Year-quarter","LAD x year + calendar quarter") & location!="None"]
  p[, clock:=ifelse(time=="Year-quarter","YQ","DY")]
  p[, place:=ifelse(location=="LAD","district",tolower(location))]
  stopifnot(nrow(p)==36)
  p[,.(market=panel,radius,clock,place,n,coef,se_conley,p_conley,se_msoa,
       properties,properties_80,properties_eff,ss_resid)]
}
