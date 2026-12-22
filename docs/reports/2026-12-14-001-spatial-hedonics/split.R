source(here::here("docs","reports","2026-12-14-001-spatial-hedonics","design.R"))
# Nested projections. Hold the non-coastal exposure as a nuisance regressor for
# the coastal slope. Use the same price vector and observations throughout.
run <- function(m,rad){
 d <- load_data(m,rad)
 prepare_controls(d)
 d[,unit:=paste(pc,lsoa)]
 dd <- d[obs(fit(d,m,7,rhs="x",fe="unit+dy+cq",v="iid"))]
 cv <- spatial(dd)
 n <- nrow(dd)
 results <- list()
 for(wgt in c("x","expw"))for(target in c("overall","shore","inland")){
   k <- unname(weights[wgt])
   adj <- unlist(blocks(wgt,dd),use.names=FALSE)
   dd[,z:=if(target=="overall")1 else if(target=="shore")tide1000 else 1-tide1000]
   dd[, `:=`(vx=get(wgt)*z,rest=get(wgt)*(1-z),dw=get(k)*z,dn=nsite*z,dl=ldist*z)]
   control <- if(target=="overall")NULL else "rest"
   a <- c(adj,control,if(target!="overall")c("dw","dn","dl"))
   outer <- fit(dd,m,7,rhs="vx",add=a,v="iid",drop=FALSE)
   inner <- fit(dd,m,7,rhs="vx",add=control,fe="unit+dy+cq",v="iid",drop=FALSE)
   R <- partial(dd,m,7,"vx",add=a)
   P <- partial(dd,m,7,"vx",add=control,fe="unit+dy+cq")
   B <- R-P
   stopifnot(abs(sum(B*P)/sum(R^2))<1e-6)
   r <- sum(P^2)/sum(R^2)
   b <- unname(coef(outer)["vx"])
   p <- unname(coef(inner)["vx"])
   between <- slope(B,dd$log_price)
   stopifnot(abs(b-(p*r+between*(1-r)))<1e-6)
   sc <- function(res,f)res/sum(res^2)*resid(f)*sqrt(n/(n-f$nparams))
   V <- cv(cbind(sc(R,outer),sc(P,inner)))
   results[[paste(target,wgt)]] <- data.table(market=m,radius=rad,weight=wgt,target=target,
     n=n,iqr=IQR(dd[[wgt]]),share=r,b=b,within=p,between=between,se=sqrt(V[1,1]),se_within=sqrt(V[2,2]),
     change=p-b,se_change=sqrt(sum(diag(V))-2*V[1,2]))
   cat(m,rad,wgt,target,r,"\n")
 }
 fwrite(many(results),file.path(root,"cache",paste0("split",m,rad,".csv")))
}
for(m in c("Rentals","Sales")) for(rad in c(250,500))run(m,rad)
