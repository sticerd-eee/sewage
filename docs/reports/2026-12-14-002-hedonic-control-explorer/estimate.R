source(here::here("docs","reports","2026-12-14-002-hedonic-control-explorer","design.R"))
number <- function(x)match(x,unique(x))-1L
estimate <- function(d,m,i,g){
 start <- proc.time()[3]
 seed <- feols(formula_grid(i,"x"),d,vcov="iid",notes=FALSE,fixef.tol=1e-9)
 index <- obs(seed)
 dd <- d[index,]
 n <- nrow(dd)
 cluster <- function(spec) {
    v <- vcov(seed,vcov=spec,attr=TRUE,vcov_fix=FALSE)
    c(k=attr(v,"df.K"),G=attr(v,"G"))
 }
 clm <- cluster(~msoa);cll <- cluster(~lsoa)
 mixed <- rep(TRUE,n)
 for(id in seed$fixef_id[grepl("lad|msoa|lsoa",names(seed$fixef_id))]){
   a <- tabulate(id)
   b <- tabulate(id[dd$x>0],nbins=length(a))
   mixed <- mixed & (b>0&b<a)[id]
 }
 ids <- cbind(g$index[index],number(dd$msoa),number(dd$lsoa),number(dd$property),as.integer(mixed))
 sz <- as.integer(c(g$size,clm["G"],cll["G"],max(ids[,4])+1))
 stopifnot(is.integer(ids),!anyNA(ids),min(ids)>=0,all(apply(ids[,1:4],2,max)<sz))
 pc <- model.matrix(as.formula(paste("~",controls(m))),dd)[,-1,drop=FALSE]
 keep <- unique(c("log_price",measures,if(trend(i))"trend","matched","sumexp",unlist(block_list(NULL,"x"))))
 raw <- cbind(pc,as.matrix(dd[,keep]))
 z <- if(length(seed$fixef_id))demean(raw,seed$fixef_id,tol=1e-9,as.matrix=TRUE,nthreads=1) else scale(raw,scale=FALSE)
 colnames(z) <- colnames(raw)
 rm(raw)
 G <- crossprod(z)
 stopifnot(all(is.finite(G)))
 result <- lapply(measures,function(w){
   blocks <- block_list(colnames(pc),w)
   B <- matrix(0,ncol(z),512,dimnames=list(colnames(z),NULL))
   b <- k <- ss <- numeric(256)
   for(mask in 0:255){
      j <- mask+1L
      features <- c(w,if(trend(i))"trend",unlist(blocks[switches[[j]]],use.names=FALSE))
      h <- G[features,features,drop=FALSE]
      inv <- chol2inv(chol(h))
      coef <- drop(inv%*%G[features,"log_price"])
      b[j] <- coef[1];k[j] <- length(features)-1-trend(i)
      ss[j] <- 1/inv[1,1]
      ix <- (mask%/%16)*32+mask%%16+1
      B[features,ix] <- inv[,1]*ss[j]
      B[features,ix+16] <- -coef
      B["log_price",ix+16] <- 1
   }
   out <- .Call("evaluate_grid",z,B,ids,g$edges,sz)
   stopifnot(all(is.finite(out)),max(abs(out[,1]/ss-1))<1e-7,all(out[,2:5]>0))
   if(w=="x")stopifnot(abs(b[1]-coef(seed)["x"])<1e-7)
   adj <- n/(n-seed$nparams-k)
   cluster_se <- function(value,cl)sqrt(value*(n-1)/(n-cl["k"]-k)*cl["G"]/(cl["G"]-1))/ss
   data.table(market=m,cell=i,weight=w,mask=0:255,n=n,properties=sz[4],coef=b,
      se_conley=sqrt(out[,2]*adj)/ss,se_msoa=cluster_se(out[,3],clm),
      se_lsoa=cluster_se(out[,4],cll),se_robust=sqrt(out[,5]*adj)/ss,
      df=n-seed$nparams-k,g_msoa=clm[["G"]],g_lsoa=cll[["G"]],ss_resid=ss,share_mixed=out[,6],properties_eff=out[,7],properties_80=out[,8])
 })
 cat(m,i,n,round(proc.time()[3]-start,2),"seconds\n")
 rbindlist(result)
}
cellfile <- function(m,i,rad)checkpoint(rad,sprintf("%s-%02d.rds",m,i))
save_cell <- function(x,m,i,rad){
 file <- cellfile(m,i,rad)
 saveRDS(x,paste0(file,".tmp"),compress=FALSE)
 stopifnot(file.rename(paste0(file,".tmp"),file))
}
run_grid <- function(worker,workers,rad){
 dir.create(checkpoint(rad),showWarnings=FALSE,recursive=TRUE)
 cat("Radius",rad,"worker",worker,"of",workers,"\n")
 for(m in markets){
   tasks <- which((seq_len(52)-1L)%%workers==worker)
   tasks <- tasks[!file.exists(cellfile(m,tasks,rad))]
   if(length(tasks)==0) next
   d <- load_market(m,rad=rad)
   g <- graph(d)
   for(i in tasks){
      save_cell(estimate(d,m,i,g),m,i,rad)
      gc()
   }
   rm(d,g);gc()
 }
}
