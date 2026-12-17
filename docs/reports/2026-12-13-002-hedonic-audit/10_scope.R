source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
# Separate potential market definitions from mechanical tail diagnostics.
out <- list()
for(m in markets){
 d <- read_market(m)
 if(m=="Sales"){
    d[,kind:=interaction(property_type,duration,old_new,drop=TRUE)]
    variants <- list(category_a=d[ppd_category=="A"],no_other=d[property_type!="O"],
                      England=d[country=="England"],core=d[country=="England"&ppd_category=="A"],
                      category_b=d[ppd_category=="B"],joint_attributes=d)
 } else {
    d[,kind:=interaction(property_type,pmin(6,bedrooms),pmin(4,bathrooms),drop=TRUE)]
    variants <- list(England=d[country=="England"],core=d[country=="England"&!is.na(rented)&
                date>=listing_created&as.numeric(date-listing_created)<=90],
                joint_attributes=d,omit_max=d[price<max(price)],fallback=d[is.na(rented)])
 }
 for(k in c(1,5,10,50)){
    cut <- quantile(d$x,1-k/1000)
    variants[[paste0("xcap_",k)]] <- copy(d)[,x:=pmin(x,cut)]
    variants[[paste0("xtrim_",k)]] <- d[x<=cut]
 }
 for(s in 1:7) {
    sc <- readRDS(cache(paste0("score",m,s)))
    hi <- head(order(-sc$rx^2),ceiling(nrow(sc)*.01))
    variants$leverage <- d[!id%in%sc$id[hi]]
    for(k in names(variants)){
       v <- variants[[k]]
       f <- if(k=="joint_attributes") fit(v,m,s,pc=FALSE,fe=paste(fixed[s],"+kind")) else fit(v,m,s)
       t <- stat(f)
       desc <- ref("tails")[market==m & spec==s & variant==tolower(k)]
       if(nrow(desc))stopifnot(abs(t$b-desc$b)<1e-7,abs(t$se-desc$se)<1e-7,t$n==desc$n)
       iqr <- IQR(v$x[obs(f)])
       out[[paste(m,s,k)]] <- cbind(data.table(market=m,spec=s,variant=k,iqr,prior_check=nrow(desc)>0),t)
    }
 }
}
output(many(out),"scope")

