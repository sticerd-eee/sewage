source(here::here("docs","reports","2026-12-14-002-hedonic-control-explorer","estimate.R"))
grid <- rbindlist(lapply(radii,function(rad){
  part <- rbindlist(lapply(markets,function(m)rbindlist(lapply(cellfile(m,1:52,rad),readRDS))))
  part[,radius:=rad][]
}))
grid[, `:=`(market_id=match(market,markets),weight_id=match(weight,measures),radius_id=match(radius,radii))]
setorder(grid,radius_id,weight_id,mask,market_id,cell)
N <- 2L*52L*256L*3L*length(radii)
stopifnot(nrow(grid)==N,!anyNA(grid),all(is.finite(as.matrix(grid[,!"market"][,!"weight"]))),
 all(grid$cell+52*((grid$market_id-1)+2*(grid$mask+256*(grid$weight_id-1+3*(grid$radius_id-1))))==seq_len(N)),
 all(grid[,uniqueN(n),by=.(radius,market,cell)]$V1==1L),
 all(grid[,uniqueN(properties),by=.(radius,market,cell)]$V1==1L),
 all(grid$share_mixed>=0&grid$share_mixed<=1.00000001),
 all(grid$properties<=grid$n&grid$properties_80<=grid$properties&grid$properties_80>=1),
 all(grid$properties_eff>=1&grid$properties_eff<=grid$properties),all(grid$df>0),
 all(grid$se_conley>0&grid$se_lsoa>0&grid$se_msoa>0&grid$se_robust>0))
base_counts <- grid[weight=="x"&mask==1&cell==1,.(market,radius,n)]
stopifnot(nrow(base_counts)==6, all(coverage[base_counts,on=.(market,radius),joined==n]))
grid[,variation:=ss_resid/ss_resid[cell==1],by=.(radius,market,weight,mask)]
stopifnot(all(grid$variation>0&grid$variation<=1+1e-8))
# Nested residual sums of squares must weakly decrease when any block is added.
for(j in 2^(0:7)){
    stopifnot(all(grid[bitwAnd(mask,j)>0,ss_resid]<=grid[bitwAnd(mask,j)==0,ss_resid]*(1+1e-8)))
}
# Independent spatial report benchmarks across seven time choices and two markets.
old_geo <- fread(here("docs","reports","2026-12-14-001-spatial-hedonics","results","grid.csv"))
old_geo <- old_geo[radius%in%radii&sample=="eligible"&weight%in%measures&stage%in%c("base","layout","water","risk","full")]
old_geo[,mask:=c(base=1,layout=7,water=63,risk=127,full=255)[stage]]
old_geo[,cell:=which(cells$li==4)[c(1,2,3,4,5,9,12)][spec]]
cross <- merge(grid,old_geo,by=c("radius","market","mask","weight","cell"))
stopifnot(nrow(cross)==630,all(cross$n.x==cross$n.y),max(abs(cross$coef-cross$b))<1e-7,
          max(abs(cross$se_conley-cross$se))<1e-7)
print(grid[mask==1&weight=="x"&cell==49,.(radius,market,n,coef,se_conley)])
if("screen"%in%commandArgs(TRUE))quit()
checks <- rbindlist(lapply(radii,function(rad){
  part <- rbindlist(lapply(markets,function(m)rbindlist(lapply(if(rad==250L)c(FALSE,TRUE) else FALSE,function(o)
    readRDS(checkpoint(rad,paste0("validation-",m,"-",o,".rds")))))))
  stopifnot(nrow(part)==if(rad==250L)344L else 12L)
  part[,radius:=rad][]
}))
stat <- checks[,c(list(models=.N),lapply(.SD,max)),by=.(radius,original),.SDcols=6:14]
print(stat)
stopifnot(nrow(checks)==368,max(unlist(checks[,6:13]))<1e-6,max(checks$top)==0)
# Binary worker output is only a local checkpoint. Export eight doubles, a count
# and one byte with two bits per standard-error method for each table cell.
sig <- function(p)as.integer((p<.1)+(p<.05)+(p<.01))
stars <- grid[,sig(2*pt(-abs(coef/se_conley),df))+4L*sig(2*pt(-abs(coef/se_msoa),g_msoa-1))+
                 16L*sig(2*pt(-abs(coef/se_lsoa),g_lsoa-1))+64L*sig(2*pt(-abs(coef/se_robust),df))]
values <- grid[,.(coef,se_conley,se_msoa,se_lsoa,se_robust,variation,properties_eff,share_mixed)]
bin <- file(path("results","grid.bin"),"wb")
writeBin(as.vector(t(as.matrix(values))),bin,size=8,endian="little")
writeBin(as.integer(grid$properties_80),bin,size=4,endian="little")
writeBin(as.raw(stars),bin)
close(bin)
stopifnot(file.size(path("results","grid.bin"))==N*69)
meta <- list(n=N,radii=radii,markets=markets,weights=measures,locations=names(loc_fe),times=names(time_fe),
  cells=grid[weight=="x"&mask==1,.(radius,market,cell,li=cells$li[cell],ti=cells$ti[cell],n,properties)],
  validation=stat,spatial_checks=nrow(cross))
jsonlite::write_json(meta,path("results","metadata.json"),auto_unbox=TRUE,digits=NA,pretty=TRUE)
