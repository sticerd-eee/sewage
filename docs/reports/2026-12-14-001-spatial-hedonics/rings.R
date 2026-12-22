source(here::here("docs","reports","2026-12-14-001-spatial-hedonics","design.R"))
run <- function(m,pool){
 d <- load_data(m,1000,pool)
 prepare_controls(d)
 d[,unit:=paste(pc,lsoa)]
 d[,win:=pmax(quantile(log_price,.05),pmin(log_price,quantile(log_price,.95))),by=year]
 vars <- paste0("r",c(50,100,250,500,1000))
 ctrl <- unlist(blocks("rings",d),use.names=FALSE)
 eq <- diff(diag(5))
 panel <- function(name,z,add=ctrl,fe=fixed[7],out="log_price",drop=TRUE){
    f <- fit(z,m,7,rhs=paste(vars,collapse="+"),add=add,fe=fe,out=out,v="iid",drop=drop)
    ix <- match(vars,names(coef(f)))
    b <- as.numeric(coef(f)[ix])
    n <- nobs(f)
    score <- f$scores%*%(f$cov.iid/f$sigma2)[,ix]*sqrt(n/(n-f$nparams))
    cv <- spatial(z[obs(f)])
    V <- cv(score)
    stopifnot(min(eigen(V,symmetric=TRUE)$values)>0)
    wald <- function(L){
      q <- L%*%b
      pchisq(sum(q*solve(L%*%V%*%t(L),q)),nrow(L),lower.tail=FALSE)
    }
    cat(m,pool,name,n,"\n")
    L <- rbind(diag(5),c(0,0,-1,1,0),c(0,0,0,1,-1))
    data.table(market=m,sample=pool,check=name,n=n,term=c(vars,"mid_inner","mid_outer"),b=drop(L%*%b),
      se=sqrt(diag(L%*%V%*%t(L))),p_equal=wald(eq),p_zero=wald(diag(5)),
      mid5=if(name=="full")sqrt(cv(score[,4],5)[1,1]) else NA_real_)
 }
 full <- panel("full",d)
 win <- panel("winsor",d,out="win")
 within <- panel("pc",d,add=NULL,fe="unit+dy+cq")
 z <- d[obs(fit(d,m,7,rhs="r500",fe="unit+dy+cq",v="iid"))]
 stopifnot(nrow(z)==within$n[1])
 same <- panel("pc_common",z,drop=FALSE)
 fwrite(many(list(full,win,within,same)),file.path(root,"cache",paste0("band",m,pool,".csv")))
}
for(m in c("Rentals","Sales")) for(p in c("shared","eligible"))run(m,p)
