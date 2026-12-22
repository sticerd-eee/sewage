source(here::here("docs","reports","2026-12-14-002-hedonic-control-explorer","estimate.R"))
earlier <- as.data.table(jsonlite::fromJSON(here("docs","reports","2026-11-16-001-hedonic-fe-specifications","results","fe_grid.json")))
# Direct feols fits and independently sorted property-weight diagnostics.
check_model <- function(d,m,i,w,mask,original,rad){
   d$spill_count_weekly_avg <- d[[w]]
   terms <- unlist(block_list(pc_names(m),w)[switches[[mask+1]]],use.names=FALSE)
   f <- feols(formula_grid(i,v,terms),data=d,vcov="iid",notes=FALSE,fixef.tol=1e-9)
   err <- function(method) {
     V <- suppressWarnings(vcov(f,vcov=method,vcov_fix=original,attr=TRUE))
     sqrt(V[v,v])
   }
   z <- c(if(trend(i))"trend",terms)
   diag <- variation_stats(f,d,if(length(z))paste(z,collapse=" + ") else "1",fe(i))
   sel <- mask
   ref <- if(original){
     earlier[panel==m&controls==(mask==1)&location==names(loc_fe)[cells$li[i]]&time==names(time_fe)[cells$ti[i]]]
   }else readRDS(cellfile(m,i,rad))[weight==w&mask==sel]
   stopifnot(nrow(ref)==1,nobs(f)==ref$n,diag$properties==ref$properties)
   errors <- data.table(market=m,cell=i,weight=w,mask=mask,original=original,
      beta=abs(coef(f)[v]-ref$coef),conley=abs(err(conley(1))-ref$se_conley),
      msoa=abs(err(~msoa)-ref$se_msoa),lsoa=abs(err(~lsoa)-ref$se_lsoa),
      robust=abs(err("hetero")-ref$se_robust),ss=abs(diag$ss_resid/ref$ss_resid-1),
      mixed=abs(diag$share_mixed-ref$share_mixed),eff=abs(diag$properties_eff/ref$properties_eff-1),
      top=abs(diag$properties_80-ref$properties_80))
   if(max(unlist(errors[,6:13]))>1e-6||errors$top>0)print(errors)
   errors
}
main_check <- function(m,original,rad){
   stopifnot(!original || rad==250L)
   d <- load_market(m,if(original)"all" else "eligible",rad)
   jobs <- if(original)expand.grid(i=1:52,w="x",mask=0:1,stringsAsFactors=FALSE) else if(rad>250L){
     # Distinct fixed effects, exposure indices and control masks at each wider radius.
     data.frame(i=c(1,3,19,30,49,52),w=c("x","expw","idw","x","expw","idw"),
                mask=c(0L,7L,25L,1L,255L,67L))
   }else {
     # Cover every fixed-effect structure plus all single switches, all-on and all-off.
     rbind(data.frame(i=1:52,w=rep_len(measures,52),mask=(1:52*79)%%256),
       expand.grid(i=49,w=measures,mask=c(0,1,255),stringsAsFactors=FALSE),
       data.frame(i=rep(42,7),w=rep_len(measures,7),mask=2^(1:7)))
   }
   result <- rbindlist(lapply(seq_len(nrow(jobs)),function(j){
     if(j%%10==1 || rad>250L)cat(rad,m,original,j,"of",nrow(jobs),"\n")
     check_model(d,m,jobs$i[j],jobs$w[j],jobs$mask[j],original,rad)
   }))
   saveRDS(result,checkpoint(rad,paste0("validation-",m,"-",original,".rds")))
   print(result[,lapply(.SD,max),.SDcols=6:14])
}
args <- commandArgs(TRUE)
main_check(args[1],as.logical(args[2]),if(length(args)>2)as.integer(args[3]) else 250L)
