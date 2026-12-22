source(here::here("docs","reports","2026-12-14-001-spatial-hedonics","design.R"))
arguments <- commandArgs(TRUE)
run <- function(m,rad,pool,s){
 t0 <- proc.time()[3]
 init <- fit(data0,m,s,v="iid")
 d <- data0[obs(init)]
 k0 <- init$nparams-1L
 n <- nrow(d)
 stopifnot(n==nobs(init))
 cv <- spatial(d)
 pc <- model.matrix(as.formula(paste("~",controls(m),if(s%in%2:3)"+trend" else "")),d)[,-1,drop=FALSE]
 base <- colnames(pc)
 rings <- grep("^r[0-9]",names(d),value=TRUE)
 covars <- unique(c("log_price",names(weights),weights,unlist(groups),rings,sub("r","n",rings)))
 z <- demean(cbind(pc,as.matrix(d[,..covars])),init$fixef_id,tol=1e-9,as.matrix=TRUE,nthreads=1)
 colnames(z) <- c(base,covars)
 g <- crossprod(z)
 stopifnot(all(is.finite(g)))
 model <- function(w){
  terms <- if(w=="rings") rings else w
  gr <- blocks(w,d)
  stages <- list(base=NULL,weight="weight",layout=c("weight","count","layout"),
          water=c("weight","count","layout","river","size","coast"),
          risk=setdiff(names(gr),c("green","works","transport","industry")),full=names(gr))
  if(s==7 && w!="rings") for(j in names(groups)){
    stages[[paste0("add_",j)]] <- c("weight","count",j)
    stages[[paste0("omit_",j)]] <- setdiff(names(gr),j)
  }
  if(pool=="shared")stages <- stages[c("base","weight","full")]
  q <- sapply(terms,function(j)IQR(d[[j]]))
  sc0 <- sc1 <- NULL
  rows <- list()
  for(step in names(stages)){
   extra <- unlist(gr[intersect(names(gr),stages[[step]])],use.names=FALSE)
   a <- unique(c(terms,base,extra))
   a <- a[diag(g)[a]>1e-10]
   # Only drop exact dependencies among nuisance regressors.
   h <- g[a,a]
   qr0 <- qr(cov2cor(h),tol=1e-10)
   if(qr0$rank<length(a)) a <- a[qr0$pivot[seq_len(qr0$rank)]]
   stopifnot(all(terms%in%a))
   inv <- chol2inv(chol(g[a,a]))
   dimnames(inv) <- list(a,a)
   b <- drop(inv%*%g[a,"log_price"])
   k <- k0+length(a)-length(base)
   # Form residuals and influence functions in one multiplication.
   r <- matrix(0,ncol(z),length(terms)+1,dimnames=list(colnames(z),c("err",terms)))
   r["log_price",1] <- 1
   r[a,1] <- -b
   r[a,terms] <- inv[,terms,drop=FALSE]
   tmp <- z%*%r
   score <- tmp[,terms,drop=FALSE]*(tmp[,1]*sqrt(n/(n-k)))
   V <- cv(score)
   if(step=="base"){
    sc0 <- score
    b0 <- b[terms]
    v0 <- diag(inv)[terms]
    if(w=="x")stopifnot(abs(b0-coef(init)["x"])<1e-7)
   }
   if(step=="weight") sc1 <- score
   if(step=="full" && w!="rings"){
    # Omitted-variable identity, allocating base-to-full shift without an ordering.
    a0 <- c(terms,base)
    theta <- solve(g[a0,a0],g[a0,extra,drop=FALSE])[1,]
    delta <- -theta*b[extra]
    delta[is.na(delta)] <- 0
    shifts <- sapply(gr,function(keys)sum(delta[keys]))
    stopifnot(abs(sum(shifts)+b0-b[terms])<1e-8)
    detail[[w]] <- data.table(weight=w,block=names(gr),shift=shifts)
   }
   names0 <- terms
   if(w=="rings"){
    L <- rbind(diag(length(terms)),c(1,rep(0,length(terms)-2),-1))
    names0 <- c(terms,"near_far")
    est <- drop(L%*%b[terms])
    err <- sqrt(diag(L%*%V%*%t(L)))
   }else{
    est <- b[terms];err <- sqrt(V[1,1])
   }
   rows[[step]] <- data.table(weight=w,stage=step,term=names0,n=n,df=n-k,b=as.numeric(est),se=as.numeric(err),
     iqr=unname(q[names0]),retained=unname(v0[names0]/diag(inv)[names0]),
     se_delta=if(step%in%c("weight","full")&&w!="rings")sqrt(cv(score-sc0)[1,1]) else NA_real_,
     se_after=if(step=="full"&&w!="rings")sqrt(cv(score-sc1)[1,1]) else NA_real_,
     se5=if(step=="full" && s==7 && w!="rings")sqrt(cv(score,5)[1,1]) else NA_real_,
     top1=if(step=="full"&&s==7&&w!="rings"){p <- tmp[,2]^2;sum(sort(p,decreasing=TRUE)[seq_len(ceiling(.01*n))])/sum(p)} else NA_real_)
  }
  list(est=many(rows),parts=if(w!="rings")detail[[w]])
 }
 detail <- list()
 results <- lapply(c(names(weights),"rings"),model)
 tidy <- function(key)many(lapply(results,"[[",key))[, `:=`(market=m,radius=rad,spec=s,sample=pool)][]
 cat(m,rad,pool,s,n,round(proc.time()[3]-t0,1),"seconds\n")
 list(est=tidy("est"),parts=tidy("parts"))
}
for(m in strsplit(arguments[1],",")[[1]]) for(rad in as.numeric(strsplit(arguments[2],",")[[1]]))for(pool in strsplit(arguments[3],",")[[1]]){
 data0 <- load_data(m,rad,pool)
 prepare_controls(data0)
 allres <- lapply(c(7,5,1:4,6),function(s)run(m,rad,pool,s))
 for(key in names(allres[[1]])) fwrite(many(lapply(allres,"[[",key)),file.path(root,"cache",paste0(key,m,rad,pool,".csv")))
 rm(data0);gc()
}
