source(here::here("docs","reports","2026-12-13-002-hedonic-audit","common.R"))
# Monte Carlo, one process per specification. Fixed historical design.
# Residuals are linear in outcome, Conley meat quadratic. Cache all
# deterministic terms, then refit stochastic innovations in every draw.
args <- commandArgs(TRUE)
s <- as.integer(args[1]); stopifnot(s%in%1:7)
B <- 400L
simulate <- function(m){
 set.seed(7200L+match(m,markets))
 raw <- read_market(m)
 ann <- readRDS(cache("reliability_annual"))[ok==TRUE & is.finite(rate),.(rate=mean(rate)),by=site_id]
 p <- readRDS(cache(paste0("pairs",m)))[id%in%raw$id]
 latent <- p[,.(stable=sum(ann$rate[match(site_id,ann$site_id)])),by=id]
 raw[,stable:=latent$stable[match(id,latent$id)]]
 stopifnot(!anyNA(raw$stable))
 idx <- fread(file.path(root,"results",paste0("index",m,".csv")))
 raw[,national:=idx$log_index[match(yq,idx$yq)]]
 f7 <- fit(raw,m,7,v="iid",drop=FALSE)
 # Synthetic district shocks have the empirical RMS of within-district
 # deviations from common annual growth, shrunk by 1/2 for sampling noise.
 fy <- resid(fit(raw,m,4,v="iid",drop=FALSE))
 fd <- resid(fit(raw,m,6,v="iid",drop=FALSE))
 raw[,local:=.5*(fy-fd)]
 # Strip the part outside the district-year span.
 raw[,local:=mean(local),by=dy]
 sigma <- sqrt(mean(resid(f7)^2))
 f <- fit(raw,m,s); d <- raw[obs(f)]
 sc <- readRDS(cache(paste0("score",m,s)))
 stopifnot(identical(d$id,sc$id))
 n <- nrow(d); q <- IQR(d$x)
 bng <- d[,.(easting,northing)]
 bng[,g:=.GRP,by=.(easting,northing)]
 loc <- unique(bng,by="g")
 loc[,cell:=floor(easting/1000)*1000+floor(northing/1000)]
 # Symmetric pairs of distinct coordinates only, all dates pooled.
 nb <- rbindlist(lapply(c(-1001,-1000,-999,-1,0,1,999,1000,1001),function(h){
   candidates <- loc[loc[,.(g2=g,xx=easting,yy=northing,cell=cell+h)],on="cell",nomatch=NULL,allow.cartesian=TRUE]
   candidates[g<g2 & (easting-xx)^2+(northing-yy)^2<=1e6,.(g,g2)]
 }))
 stopifnot(!anyDuplicated(nb))
 grp <- bng$g
 scale <- sc$rx/sum(sc$rx^2)*sqrt((n-1)/(n-attr(f$cov.scaled,"df.K")))
 score <- function(r) as.vector(rowsum(scale*r,grp,reorder=FALSE))
 quad <- function(a) sum(a*a)+2*sum(a[nb$g]*a[nb$g2])
 bng_se <- sqrt(quad(score(resid(f))))
 # K times deterministic score, via aggregation by coordinate.
 kernel <- function(a) {
   b <- rowsum(c(a[nb$g2],a[nb$g],a),c(nb$g,nb$g2,seq_along(a)))
   as.vector(b)
 }
 # Half-calibration plus an unobserved, fixed postcode innovation.
 gnoise <- rnorm(nrow(loc))[grp]
 d[,noisy:=.5*x+.5*sd(x)*gnoise]
 d[,partial_info:=stable*ifelse(min_distance<=125,.85,.25)]
 d[,mixture:=.7*stable+.3*x]
 fields <- c("national","local","noisy","stable","mixture","partial_info")
 ff <- lapply(fields,function(nm) fit(d,m,s,out=nm,v="iid",drop=FALSE))
 loads <- vapply(ff,function(z) coef(z)[["x"]],0.)
 W <- vapply(ff,function(z)score(resid(z)),numeric(nrow(loc)))
 KW <- apply(W,2,kernel)
 stopifnot(abs(quad(W[,1])-sum(W[,1]*KW[,1]))<1e-10)
 designs <- data.table(scenario=c("Exact iid","Exact spatial","Common market","Local market","Common and local",
    "Noisy history","Persistent","Mixed","Uneven information","Combined"),
    noise=c(1L,rep(2L,9)),common=c(0,0,1,0,1,0,0,0,0,1),local_shock=c(0,0,0,1,1,0,0,0,0,1),
    signal=c(rep("x",5),"noisy","stable","mixture","partial_info","partial_info"))
 combos <- designs[,.(effect=c(0,-.25,-.5,-1,-2)),by=names(designs)]
 combos[,target:=log1p(effect/100)/q]
 A <- matrix(0,nrow(combos),length(fields),dimnames=list(NULL,fields))
 A[,1] <- combos$common; A[,2] <- combos$local_shock
 for(nm in fields[-(1:2)]) A[,nm] <- combos$target*(combos$signal==nm)
 expected <- drop(A%*%loads)+combos$target*(combos$signal=="x")
 const <- rowSums((A%*%crossprod(W,KW))*A)
 stopifnot(max(abs(expected[1:10]-combos$target[1:10]))<1e-12)
 # Same innovations across magnitudes and scenarios. Spatial fraction
 # 15% in 500m blocks and 5% in district × year, 80% individual.
 cells <- match(paste(d$easting%/%500,d$northing%/%500),unique(paste(d$easting%/%500,d$northing%/%500)))
 area <- match(d$dy,unique(d$dy))
 set.seed(48000L+100*s+match(m,markets))
 estimates <- errors <- matrix(0,B,nrow(combos))
 for(j in seq_len(B)){
   iid <- rnorm(n)
   spatial <- sqrt(.80)*iid+sqrt(.15)*rnorm(max(cells))[cells]+sqrt(.05)*rnorm(max(area))[area]
   for(k in 1:2){
     d[,draw:=sigma*if(k==1)iid else spatial]
     h <- fit(d,m,s,out="draw",v="iid",drop=FALSE)
     ii <- which(combos$noise==k)
     a <- score(resid(h))
     v <- quad(a)+const[ii]+2*drop(A[ii,,drop=FALSE]%*%crossprod(KW,a))
     estimates[j,ii] <- expected[ii]+coef(h)[["x"]]
     errors[j,ii] <- sqrt(ifelse(v>0,v,NA_real_))
     if(j==1 && k==2){
       # Validate full synthetic regression and covariance, including cross terms.
       l <- max(ii)
       d[,combined:=draw+national+local+combos$target[l]*partial_info]
       hh <- fit(d,m,s,out="combined",v="iid",drop=FALSE)
       stopifnot(abs(coef(hh)[["x"]]-estimates[j,l])<1e-7,
                 abs(sqrt(quad(score(resid(hh))))-errors[j,l])<1e-7)
     }
   }
   if(j%%50==0)message(m," M",s," ",j)
 }
 out <- many(lapply(seq_len(nrow(combos)),function(i){
   b <- estimates[,i]; err <- errors[,i]; t <- combos$target[i]
   scale_iqr <- 100*q
   # Simulation MDE strips the mean drift. Translate via DGP loading.
   load <- if(combos$signal[i]=="x")1 else loads[match(combos$signal[i],fields)]
   data.table(market=m,spec=s,n=n,B=B,scenario=combos$scenario[i],effect=combos$effect[i],
     target_log=t*scale_iqr,expected_log=expected[i]*scale_iqr,mean_log=mean(b)*scale_iqr,
     bias_log=mean(b-t)*scale_iqr,sd_log=sd(b)*scale_iqr,mean_se=mean(err,na.rm=TRUE)*scale_iqr,
     coverage=mean(abs(b-t)<=qnorm(.975)*err,na.rm=TRUE),
     projection_coverage=mean(abs(b-expected[i])<=qnorm(.975)*err,na.rm=TRUE),
     reject=mean(abs(b)>qnorm(.975)*err,na.rm=TRUE),
     invalid=sum(is.na(err)),loading=load,mde_log=(qnorm(.975)+qnorm(.8))*sd(b)*scale_iqr/abs(load),
     mcse_mean=sd(b)*scale_iqr/sqrt(B),sigma,local_rms=sqrt(mean(d$local^2)),bng_se,
     reference_se=unname(se(f)["x"]),iqr=q)
 }))
 out
}
output(many(lapply(markets,simulate)),paste0("recovery",s))

