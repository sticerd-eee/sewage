source(here::here("docs","reports","2026-12-14-001-spatial-hedonics","design.R"))
audit <- function(m,rad,pool,s,w){
 d <- load_data(m,rad,pool)
 prepare_controls(d)
 ex <- if(w=="rings") grep("^r[0-9]",names(d),value=TRUE) else w
 f <- fit(d,m,s,rhs=paste(ex,collapse="+"),add=unlist(blocks(w,d)),v="iid")
 n <- nobs(f)
 z <- d[obs(f)]
 ix <- match(ex,names(coef(f)))
 # Check the usual Conley implementation directly, before any PSD repair.
 v <- vcov(f,vcov=conley(1),vcov_fix=FALSE)
 data.table(market=m,radius=rad,sample=pool,spec=s,weight=w,term=ex,n=n,
      b=unname(coef(f)[ix]),se=unname(sqrt(diag(v)[ix])))
}
out <- list()
for(m in markets){
 for(w in c("x","expw","idw","floor10","avg","rings")){
  out[[paste(m,w)]] <- audit(m,250,"eligible",7,w)
 }
 out[[paste(m,500)]] <- audit(m,500,"shared",5,"expw")
 out[[paste(m,1000)]] <- audit(m,1000,"shared",7,"rings")
}
fwrite(many(out),file.path(root,"cache","checks.csv"))
