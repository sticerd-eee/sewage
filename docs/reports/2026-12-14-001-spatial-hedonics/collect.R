source(here::here("docs","reports","2026-12-14-001-spatial-hedonics","design.R"))
loadset <- function(prefix,n){
 paths <- list.files(file.path(root,"cache"),pattern=paste0("^",prefix,"(Rentals|Sales).*[.]csv$"),full.names=TRUE)
 stopifnot(length(paths)==n)
 many(lapply(paths,fread))
}
grid <- loadset("est",12)
basekey <- c("market","radius","spec","sample","weight","term")
stopifnot(!anyDuplicated(grid,by=c(basekey,"stage")),all(is.finite(grid$b)),all(grid$se>0),
   all(grid$retained<=1.00001,na.rm=TRUE),all(grid$retained>0,na.rm=TRUE))
stopifnot(all(grid[,uniqueN(n),by=.(market,radius,spec,sample)]$V1==1),
 all(grid[sample=="shared",uniqueN(n),by=.(market,spec)]$V1==1))
grid[,p:=2*pt(-abs(b/se),df)]
grid[spec==7&stage=="full"&sample=="eligible"&weight!="rings",holm:=p.adjust(p,"holm")]
grid[spec==7&stage=="full"&sample=="eligible"&weight=="rings"&radius==1000&term!="near_far",holm:=p.adjust(p,"holm")]
grid[weight!="rings",`:=`(pct=expm1(b*iqr)*100,lo=expm1((b-qnorm(.975)*se)*iqr)*100,hi=expm1((b+qnorm(.975)*se)*iqr)*100,
    lo90=expm1((b-qnorm(.95)*se)*iqr)*100,hi90=expm1((b+qnorm(.95)*se)*iqr)*100)]
grid[weight!="rings",eq_bound:=pmax(abs(lo90),abs(hi90))]
stopifnot(nrow(grid[stage=="full"&weight!="rings"])==420)
tables <- list(grid=grid,parts=loadset("parts",12),importance=loadset("importance",4),stress=loadset("stress",4),
   shore=loadset("shore",2),heterogeneity=loadset("heterogeneity",4),coverage=loadset("coverage",6),
   flood=loadset("flood",4),mechanism=loadset("mechanism",4),split=loadset("split",4))
tables$heterogeneity[,holm:=p.adjust(p,"holm")]
stopifnot(nrow(tables$heterogeneity)==64,nrow(tables$shore)==56)
validate <- function(a,b,keys){
 v <- merge(a,b,by=keys)
 stopifnot(nrow(v)==nrow(a),!anyDuplicated(v,by=keys),all(v$n.x==v$n.y))
 print(v[,.(rows=.N,max_coef=max(abs(b.x-b.y)),max_se=max(abs(se.x-se.y)))])
 stopifnot(all(abs(v$b.x-v$b.y)<1e-7),all(abs(v$se.x-v$se.y)<1e-7))
}
checks <- fread(file.path(root,"cache","checks.csv"))
validate(checks,grid[stage=="full"],basekey)
validate(tables$stress[check=="reference"],grid[sample=="eligible"&spec==7&stage=="full"],c("market","radius","weight"))
prior <- ref("spatial")[spec==7&grepl("^(flat|exp)_.*_max$",variant)]
prior[, `:=`(radius=as.integer(sub(".*_([0-9]+)_max","\\1",variant)),weight=ifelse(grepl("flat",variant),"x","expw"))]
validate(tables$flood[check=="all"],prior,c("market","radius","weight"))
validate(tables$split[target=="overall"],tables$stress[check=="pc_common"],c("market","radius","weight"))
validate(tables$split[target=="shore"&radius==250],tables$shore[group=="tide1000"&check=="pc_common",.(market,weight,n,b=b1,se=se1)],c("market","weight"))
if(!"preliminary"%in%commandArgs(TRUE)){
 tables$bands <- loadset("band",4)
 validate(tables$bands[check=="full"&!grepl("mid",term)],grid[weight=="rings"&radius==1000&spec==7&stage=="full"],c("market","sample","term"))
}
stopifnot(all(sapply(tables,function(a)!any(names(a)%in%c("id","pc","easting","northing","postcode","site_id","Postcode")))))
for(k in names(tables))output(tables[[k]],k)
output(checks,"direct_checks")
writeLines(capture.output(sessionInfo()),file.path(root,"session.txt"))
