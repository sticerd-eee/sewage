source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
get_table <- function(n)fread(file.path(root,"results",paste0(n,".csv")))
r <- get_table("regression")
scenarios <- many(lapply(c(1,.75,.5,.25),function(l)many(lapply(c(0,-.25,.25),function(g){
  r[,.(market,spec,n,b,se,iqr,design="Baseline",loading=l,confound=g)]
}))))
sub <- many(list(get_table("scope")[variant%in%c("core","England","no_other","leverage","category_a","joint_attributes","xtrim_10"),.(market,spec,n,b,se,iqr,design=variant)],
   get_table("window")[window!="prior",.(market,spec,n,b,se,iqr,design=window)],
   get_table("spatial_stable")[screen%in%c("Unchanged set","Both screens","No dispersed groups"),
                                .(market,spec,n,b,se,iqr,design=screen)],
   get_table("inference")[estimator!="Conley 1km",.(market,spec,n,b,se,iqr,design=estimator)],
   get_table("tails")[pct==1 &group=="pool",.(market,spec,n,b,se,design=paste(op,"1%"))][r[,.(market,spec,iqr)],on=c("market","spec"),allow.cartesian=TRUE]))
# Tail outcomes use the unchanged full-sample contrast to isolate the price treatment.
x <- many(list(scenarios,sub[, `:=`(loading=1,confound=0)]))
x[, `:=`(eta=(iqr*b-confound/100)/loading,st=iqr*se/loading)]
for(g in c(25,50,100)){
 margin <- g/10000
 x[,(paste0("tost",g)):=pmax(pnorm((log1p(-margin)-eta)/st),pnorm((eta-log1p(margin))/st))]
 stopifnot(all((x[[paste0("tost",g)]]<.05)==(abs(expm1(x$eta-qnorm(.95)*x$st))<margin &
   abs(expm1(x$eta+qnorm(.95)*x$st))<margin)))
}
x[, `:=`(pct=100*expm1(eta),lo90=100*expm1(eta-qnorm(.95)*st),hi90=100*expm1(eta+qnorm(.95)*st),
 lo95=100*expm1(eta-qnorm(.975)*st),hi95=100*expm1(eta+qnorm(.975)*st),
 mde=100*(1-exp(-(qnorm(.975)+qnorm(.8))*st)))]
orig <- ref("economic")[contrast=="iqr"]
main <- x[design=="Baseline"&loading==1&confound==0]
stopifnot(nrow(orig)==nrow(main),all(main$market==orig$market),max(abs(main$pct-orig$estimate))<1e-6,
         max(abs(main$tost50-orig$tost50))<1e-6,max(abs(main$lo90-orig$lo90))<1e-6,
         max(abs(main$tost25-orig$tost25))<1e-6,max(abs(main$tost100-orig$tost100))<1e-6)
output(x,"equivalence")
print(main[spec==7])

