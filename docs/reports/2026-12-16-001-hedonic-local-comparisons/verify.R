# Check published results against the refits and the geographic controls against
# the precomputed control explorer. Run after check.R with all three radii.
suppressPackageStartupMessages({library(data.table); library(here)})
out <- here("docs","reports","2026-12-16-001-hedonic-local-comparisons")
read_results <- function(name) rbindlist(lapply(c(250,500,1000),function(r) {
  fread(file.path(out,paste0(name,"_",r,".csv")))
}))
d <- read_results("diagnostics")
f <- read_results("refits")
o <- fread(file.path(out,"overlap_250.csv"))
stopifnot(nrow(d)==12,nrow(o)==48,nrow(f[test=="baseline"])==12)
grids <- c(`250`="fe_grid.json",`500`="fe_grid_500m.json",`1000`="fe_grid_1000m.json")
pub <- rbindlist(lapply(names(grids),function(r) {
  g <- as.data.table(jsonlite::fromJSON(here("docs","reports","2026-11-16-001-hedonic-fe-specifications","results",grids[[r]])))
  g[,radius:=as.integer(r)]
}))[controls==TRUE & time=="LAD x year + calendar quarter"]
pub[, ':='(market=panel,place=tolower(location))]
keys <- c("market","radius","place")
a <- merge(d,f[test=="baseline"],by=c(keys,"n"))
b <- merge(a,pub,by=c(keys,"n","properties","properties_80"))
stopifnot(nrow(b)==12, max(abs(b$beta-b$coef))<1e-7,
          max(abs(b$se_conley.x-b$se_conley.y))<1e-7,
          max(abs(b$ss/b$ss_resid-1))<1e-6,
          max(abs(b$properties_eff.x/b$properties_eff.y-1))<1e-6)
message("All 12 baseline samples, coefficients, SEs and property diagnostics match.")
# External adjustment sensitivity on the explorer's English complete-case samples.
path <- here("docs","reports","2026-12-14-002-hedonic-control-explorer","results")
meta <- jsonlite::read_json(file.path(path,"metadata.json"),simplifyVector=TRUE)
grid <- matrix(readBin(file.path(path,"grid.bin"),"double",8*meta$n,endian="little"),nrow=8)
cells <- as.data.table(meta$cells)[ti==12 & li %in% c(2,3,4)]
stopifnot(meta$times[12]=="LAD x year + calendar quarter",meta$weights[1]=="x")
geography <- rbindlist(lapply(c(1L,249L,255L),function(mask) {
  ans <- copy(cells)
  # ri, mi and the cell index in the documentation are zero-based.
  ri <- match(ans$radius,meta$radii)-1
  mi <- match(ans$market,meta$markets)-1
  ix <- (((ri*3)*256+mask)*2+mi)*52+ans$cell
  ans[,.(market,radius,place=c("district","district","msoa","lsoa")[li],
         n,mask,beta=grid[1,ix],se_conley=grid[2,ix])]
}))
jsonlite::write_json(list(diagnostics=d,refits=f,overlap=o,geography=geography),
  file.path(out,"results.json"),digits=12,pretty=TRUE)
print(dcast(geography[radius==250],market+place~mask,value.var="beta"))
