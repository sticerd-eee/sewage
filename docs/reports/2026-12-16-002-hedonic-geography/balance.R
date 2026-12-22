source(here::here("docs","reports","2026-12-16-002-hedonic-geography","base.R"))
blocks5 <- list(river=groups$river,size=groups$size,coast=groups$coast,
  flooding=unlist(groups[c("flood","history","terrain")],use.names=FALSE),
  amenities=unlist(groups[c("green","works","transport","industry")],use.names=FALSE))
allvars <- unlist(blocks5,use.names=FALSE)
# Partial out controls from a scaled Gram matrix, omitting collinear columns.
partial_mat <- function(A,vars){
  w <- setdiff(rownames(A),vars)
  q <- sqrt(diag(A)[vars])
  vars <- vars[q>1e-6]
  q <- q[q>1e-6]
  b <- lm.fit(A[vars,vars]/outer(q,q),A[vars,w]/q,tol=1e-10)$coefficients
  b[is.na(b)] <- 0
  A[w,w]-A[w,vars]%*%(b/q)
}
one <- function(m,r){
  message(Sys.time()," ",m," ",r)
  d <- load_data(m,r)
  prepare_controls(d)
  d[,district:=sub(" [0-9]{3}[A-Z]$","",lsoa)]
  keep <- c("log_price","x","district","lsoa","msoa","dy","cq","yq",allvars,all.vars(as.formula(paste("~",controls(m)))))
  d <- keep_common(d[,..keep],m)
  p <- model.matrix(as.formula(paste("~",controls(m))),d)[,-1]
  pc <- colnames(p)
  vars <- c("log_price","x",allvars)
  X <- cbind(as.matrix(d[,..vars]),p)
  stopifnot(!anyNA(X))
  res <- list()
  for(g in places)for(t in clocks){
    message(Sys.time()," ",m," ",r," ",g," ",t)
    fe <- spec(g,t)
    fes <- all.vars(as.formula(paste("~",fe)))
    A <- crossprod(demean(X,d[,..fes],tol=1e-8,nthreads=1))
    dimnames(A) <- list(colnames(X),colnames(X))
    C <- partial_mat(A,pc)
    xss <- C["x","x"]
    b0 <- C["x","log_price"]/xss
    b <- sapply(1:31,function(k){
      choice <- as.logical(intToBits(k)[1:5])
      Z <- partial_mat(C,unlist(blocks5[choice],use.names=FALSE))
      c(slope=Z["x","log_price"]/Z["x","x"],r2=1-Z["x","x"]/xss)
    })
    stopifnot(abs(b0-coef(fit_scale(d,m,fe))[1])<1e-7,
      abs(b[1,31]-coef(fit_scale(d,m,fe,rhs=paste(c("x",allvars),collapse="+")))[1])<1e-7)
    res[[paste(g,t)]] <- data.table(market=m,radius=r,place=g,clock=t,n=nrow(d),base=b0,
      adjusted=b[1,31],partial_r2=b[2,31],median_move=median(abs(b[1,]-b0)),max_move=max(abs(b[1,]-b0)),
      min_coef=min(b[1,]),max_coef=max(b[1,]),river100=C["x","v100"]/xss,park150=C["x","park150"]/xss,
      high_flood=C["x","fh"]/xss,river_only=b[1,1],size_only=b[1,2],coast_only=b[1,4],
      flood_only=b[1,8],amenities_only=b[1,16])
  }
  rbindlist(res)
}
for(r in radii)write_result(rbindlist(lapply(rev(markets),one,r=r)),paste0("balance",r))
