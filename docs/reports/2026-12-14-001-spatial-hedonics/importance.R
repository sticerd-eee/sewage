source(here::here("docs","reports","2026-12-14-001-spatial-hedonics","design.R"))
# Recover each restricted regression exactly from full-model normal equations.
# Controls enter both the price and the residual-exposure projections.
measure <- function(m,rad,w,d){
 g <- blocks(w,d)
 g$layout <- c(g$layout,g$count)
 g$count <- NULL
 f <- feols(formula_for(m,7,rhs=w,add=unlist(g)),data=d,vcov="iid",demeaned=TRUE,fixef.tol=1e-8,notes=FALSE)
 dd <- d[obs(f)]
 cv <- spatial(dd)
 h <- f$hessian
 mat <- f$X_demeaned
 b <- coef(f)
 stopifnot(ncol(mat)==length(b),ncol(h)==length(b))
 dimnames(h) <- list(names(b),names(b))
 inv <- solve(h)
 n <- nrow(dd)
 span <- IQR(dd[[w]])
 sc <- drop(mat%*%inv[,w])*resid(f)*sqrt(n/(n-f$nparams))
 res <- many(lapply(c(names(g),"all","hydro","hazards","amenities","infrastructure"),function(j){
    z <- switch(j,all=names(g),hydro=c("coast","river","size"),hazards=c("history","flood","terrain"),
              amenities=c("green","works","transport","industry"),infrastructure=c("weight","layout"),j)
    omit <- unlist(g[z],use.names=FALSE)
    keep <- setdiff(names(b),omit)
    it <- solve(h[keep,keep])
    sr <- numeric(length(b));names(sr) <- names(b)
    sr[keep] <- it[,w]
    db <- b
    db[keep] <- -drop(it%*%h[keep,omit,drop=FALSE]%*%b[omit])
    e <- resid(f)+drop(mat%*%db)
    shift_se <- sqrt(cv(sc-drop(mat%*%sr)*e*sqrt(n/(n-f$nparams+length(omit))))[1,1])
    data.table(block=j,n=n,iqr=span,price_r2=1-f$ssr/sum(e^2),exposure_r2=1-it[w,w]/inv[w,w],
        shift=unname(db[w]),se=shift_se,market=m,radius=rad,weight=w)
 }))
 cat(m,rad,w,"\n")
 res
}
for(m in c("Rentals","Sales")) for(rad in c(250,500)){
 d <- load_data(m,rad)
 prepare_controls(d)
 fwrite(many(lapply(c("x","expw","idw"),function(w)measure(m,rad,w,d))),file.path(root,"cache",paste0("importance",m,rad,".csv")))
 rm(d);gc()
}
