"use strict";
const el=id=>document.getElementById(id), val=id=>el(id).value;
const {tables:T,notes}=JSON.parse(el("payload").textContent);
const names=["","No time controls","Linear trend","Trend + season","Year","Year-quarter","District × year","District × year + season"];
const fmt=(x,k=5)=>x==null?"—":Number(x).toFixed(k).replace(/^-0\.0+$/,m=>m.slice(1)).replace("-","−");
const pct=(x,k=1)=>x==null?"—":fmt(100*x,k)+"%";
const num=x=>Number(x).toLocaleString("en-GB");
const esc=x=>String(x??"").replaceAll("&","&amp;").replaceAll("<","&lt;").replaceAll(">","&gt;").replaceAll('"',"&quot;");
const opt=(e,arr,def)=>{e.innerHTML=arr.map(x=>`<option>${esc(x)}</option>`).join("");e.value=String(def??arr[0])};
const group=(key,arr,def)=>document.querySelectorAll("."+key).forEach(e=>opt(e,arr,def));
const quarter=i=>(2021+Math.floor((i-1)/4))+" Q"+((i-1)%4+1);
const series=(k,menu)=>T[k].filter(r=>r.market===val(menu));
const bySpec=(k,menu,spec)=>series(k,menu).filter(r=>r.spec===+val(spec));
const tag=r=>"M"+r.spec;
function table(id,headers,rows,highlight=false){
 if(!rows.length)throw Error("No records in "+id);
 el(id).innerHTML=`<div class="scroll" tabindex="0"><table aria-label="${esc(id)}"><thead><tr>${headers.map(x=>`<th scope="col">${esc(x)}</th>`).join("")}</tr></thead><tbody>${rows.map(a=>`<tr>${a.map((x,j)=>`<td class="${highlight&&j>=4&&+x<.05?"pass":""}">${esc(x)}</td>`).join("")}</tr>`).join("")}</tbody></table></div>`;
}
function draw(id,height,body,desc){
 el(id).innerHTML=`<div class="graphic" tabindex="0"><svg viewBox="0 0 920 ${height}" role="img" aria-label="${esc(desc)}">${body}</svg></div>`;
}
function forest(id,rows,title,ref=0,digits=2){
 const extent=rows.flatMap(r=>r.slice(1)),min=Math.min(0,...extent,ref),max=Math.max(.00001,...extent,ref);
 const w=max-min,lo=min-w*.08,hi=max+.08*w;
 const X=x=>255+(x-lo)*555/(hi-lo), bottom=rows.length*34+14;
 let body="";
 for(let i=0;i<5;i++){
  const t=min+w*i/4,x=X(t);
  body+=`<path stroke="#d7e3df" d="M${x} 8 V${bottom}"/><text x="${x}" y="${bottom+22}" text-anchor="middle">${fmt(t,digits)}</text>`;
 }
 body+=`<path stroke="#182f39" stroke-dasharray="4 4" d="M${X(0)} 8 V${bottom}"/>`;
 if(ref)body+=`<path stroke="#ad481d" stroke-width="2" d="M${X(ref)} 8 V${bottom}"/>`;
 rows.forEach(([label,b,l,h],i)=>{
  let y=25+34*i,c=label.startsWith("M1 ")?"#ab481e":"#00685f";
  body+=`<g><title>${esc(label)} · ${fmt(b,5)} [${fmt(l,5)}, ${fmt(h,5)}]</title><text x="5" y="${y+5}">${esc(label)}</text><path d="M${X(l)} ${y} H${X(h)} M${X(l)} ${y-5} v10 M${X(h)} ${y-5} v10" stroke="${c}" stroke-width="2"/><circle cx="${X(b)}" cy="${y}" r="5" fill="${c}"/><text x="916" y="${y+5}" text-anchor="end">${fmt(b,digits+1)}</text></g>`;
 });
 draw(id,bottom+36,body,title);
}
function time(){
 let rows=series("regression","timeMarket"),units=val("scale")==="iqr";
 forest("forest",rows.map(r=>{
   let f=x=>units?100*Math.expm1(x*r.iqr):x;
   return [tag(r)+"   "+names[r.spec],f(r.b),f(r.b-1.959964*r.se),f(r.b+1.959964*r.se)];
 }),"Housing gradients and pointwise 95% confidence intervals",0,units?2:3);
 table("baseline",["Time controls","N","b","Conley SE","IQR","IQR effect","90% interval"],rows.map(r=>{
  let p=100*Math.expm1(r.b*r.iqr),ci=t=>fmt(100*Math.expm1((r.b+t*r.se)*r.iqr),3);
  return [tag(r)+"  "+names[r.spec],num(r.n),fmt(r.b),fmt(r.se),fmt(r.iqr,3),fmt(p,3)+"%",ci(-1.644854)+" to "+ci(1.644854)];
 }));
}
function account(){
 let mode=el("account").selectedIndex,r=series("regression","decompMarket");
 let cols=[["Sample","Covariance","Denominator","Total Δb","Var. removed"],["Sample","Trend","Year","Season","Local years","Quarter shocks","Total Δb"],["No controls · short","No controls · long","Δ without","Δ with","Increment"]][mode];
 table("decomp",["Model",...cols],r.map(z=>[tag(z),...[
 [z.sample_change,z.cov_change,z.denom_change,z.gap,pct(z.pct_removed/100,2)],
 [z.sample_change,z.trend,z.year,z.season,z.district_year,z.quarter_shock,z.gap],
 [z.bare_short,z.bare_long,z.bare_long-z.bare_short,z.b-z.no_time,z.composition_increment]
 ][mode].map(x=>typeof x==="string"?x:fmt(x,6))]));
 el("accountNote").textContent=["Use the original denominator first. The sample term captures fixed-effect singleton changes.","The year and season blocks enter before local years. Shared variation follows this order.","The LSOA effects remain. Each row uses its own long-model sample for both changes."][mode];
}
function benchmark(){
 let m=val("indexMarket"), idx=T["index"+m],rows=series("calendar","indexMarket").filter(r=>r.spec===1);
 let text="",x=i=>85+773*i/(rows.length-1);
 [["History · weekly spills",rows.map(r=>r.mean_x),"#aa451d"],["Distant prices · log change",idx.map(r=>r.log_index),"#00685f"]].forEach(([name,a,c],k)=>{
  let top=37+160*k,min=Math.min(...a),max=Math.max(...a),y=v=>top+106*(1-(v-min)/(max-min));
  text+=`<text x="10" y="${top-17}" font-weight="600" fill="${c}">${name}</text>`;
  [min,(min+max)/2,max].forEach(v=>text+=`<path stroke="#d4dfdc" d="M85 ${y(v)} H858"/><text x="68" y="${y(v)+5}" text-anchor="end">${fmt(v,3)}</text>`);
  text+=`<polyline fill="none" stroke="${c}" stroke-width="2.6" points="${a.map((v,i)=>x(i)+","+y(v)).join(" ")}"/>`;
  a.forEach((v,i)=>text+=`<circle cx="${x(i)}" cy="${y(v)}" r="4.8" fill="${c}"><title>${quarter(i+1)} · ${fmt(v,4)}</title></circle>`);
 });
 rows.forEach((r,i)=>text+=`<text y="330" x="${x(i)}" text-anchor="middle">${r.cq===1?r.year:"Q"+r.cq}</text>`);
 draw("lines",344,text,"Quarterly recorded history and separate housing price index");
 table("bench",["Model","Original b","Index slope","Adjusted b","Conditional SE"],series("benchmark","indexMarket").map(r=>[tag(r),...[r.original,r.price_loading,r.b,r.se].map(x=>fmt(x))]));
}
function clock(){
 const r=series("clock","clockMarket");
 el("clockChart").innerHTML=r.map(z=>`<div class="bar"><span>${esc(z.case)}</span><div class="track"><div class="fill" style="width:${100*z.q1_weight/.3}%"></div></div><b>${pct(z.q1_weight)}</b></div>`).join("");
 table("clockData",["Process","Mean H · Q1","Mean H · later","Q1 leverage","Draw range · central 95%","Distant b · M1"],r.map(z=>[z.case,fmt(z.q1_x,3),fmt(z.later_x,3),pct(z.q1_weight),z.draws>1?pct(z.lo)+" to "+pct(z.hi):"—",fmt(z.remote_b)]));
}
function fixedTables(){
 table("setSplit",["Common sample","Model","Within-set SS","Timing contribution","Other contribution","Total b"],T.reliability_sets.filter(r=>r.sample==="common").map(r=>[r.market,tag(r),pct(r.timing_share),fmt(r.timing_contrib),fmt(r.set_contrib),fmt(r.beta)]));
 table("windows",["Market","Model","All · cumulative","Later · cumulative","Later · trailing","Later N"],["Sales","Rentals"].flatMap(m=>[1,5,7].map(s=>{
 const u=T.window.filter(r=>r.market===m&&r.spec===s);return [m,"M"+s,...u.map(r=>fmt(r.b)+" ("+fmt(r.se)+")"),num(u[1].n)];})));
 table("flow",["Market","Study universe","Prior","Near","Controls","Known","Zero","M7"],T.flow.map(r=>[r.market,...[r.total,r.prior,r.near,r.controls,r.known,r.zero,T.regression.find(x=>x.market===r.market&&x.spec===7).n].map(num)]));
 table("strata",["Market","Stratum","Selections","Matched","Unique raw","Coordinates","Site set","Exposure"],T.strata.map(r=>[r.market,r.stratum,r.n,r.raw,r.unique_raw,r.coordinates,r.exact_set,r.exposure]));
 table("distributions",["Market","Sample","Min","0.1%","1%","Median","99%","99.9%","Max"],T.flow.flatMap(m=>["Raw dated","Near + controls","Known"].map(k=>[m.market,k,...[0,.001,.01,.5,.99,.999,1].map(p=>num(T.distribution.find(r=>r.market===m.market&&r.population===k&&r.p===p).value))])));
 table("annual",["Group-years","N","Exact counts","Within one","Hours within one","Events total","EA total"],T.events_agreement.filter(r=>r.year===0).map(r=>[r.population,...[r.groups,r.exact,r.within_one,r.hours_within_one,r.events,r.returns].map(num)]));
 table("eventTests",["Market","Test","Model","N","b","SE"],T.events_sensitivity.filter(r=>[1,7].includes(r.spec)&&["baseline","minute","agreement","full_membership","no_annual_reversals","previous_event","previous_ea"].includes(r.variant)).map(r=>[r.market,r.variant.replaceAll("_"," "),tag(r),num(r.n),fmt(r.b),fmt(r.se)]));
 table("forecast",["Target","Eligible","Scored","Mean forecast RMSE","Latest RMSE","Pooled RMSE","Pooled r"],[2022,2023,2024].map(y=>{
  let u=k=>T.reliability_forecast.find(r=>r.target===y&&r.method===k);
  return [y,num(u("pool").eligible),num(u("pool").scored),...["naive","last","pool"].map(k=>fmt(u(k).rmse,3)),fmt(u("pool").correlation,3)];
 }));
 table("pairs",["Market","Pair comparison","Pairs","Effective","Median |ΔH|","b","SE"],T.spatial_pairs.map(r=>[r.market,r.design,num(r.pairs),fmt(r.effective_pairs,1),fmt(r.median_abs_dx,4),fmt(r.b),fmt(r.se)]));
 table("inference",["M7 SE","Sales","Rentals"],T.inference.filter(r=>r.market==="Sales"&&r.spec===7).map(r=>[r.estimator,fmt(r.se),fmt(T.inference.find(x=>x.market==="Rentals"&&x.spec===7&&x.estimator===r.estimator).se)]));
}
function prediction(){
 let r=series("reliability_properties","futureMarket").filter(z=>z.target===+val("targetYear")&&z.cohort==="all"&&z.measure==="x"&&!z.count_control);
 table("calibration",["Model","N","Partial correlation","π","SE of π","Price b"],r.map(z=>[tag(z),num(z.n),fmt(z.residual_corr,3),fmt(z.calibration,3),fmt(z.se,3),fmt(z.price_b)]));
}
function places(){
 table("places",["Design","N","b","SE","95% low","95% high","Residual SS"],bySpec("spatial_models","placeMarket","placeSpec").map(r=>[r.design,num(r.n),fmt(r.b),fmt(r.se),fmt(r.lo),fmt(r.hi),pct(r.share_ss)]));
 table("geoCheck",["Sample","Flagged","Known flagged","N","b","SE"],bySpec("spatial_stable","placeMarket","placeSpec").map(r=>[r.screen,num(r.affected),num(r.known_affected),num(r.n),fmt(r.b),fmt(r.se)]));
}
function tail(){
 const flt=r=>r.group===val("tailGroup");
 table("tailTable",["Action","Each tail","N","b","SE","Lower Δ","Upper Δ","Net Δ"],bySpec("tails","tailMarket","tailSpec").filter(flt).map(r=>[r.op,r.pct+"%",num(r.n),fmt(r.b),fmt(r.se),fmt(r.lower,6),fmt(r.upper,6),fmt(r.delta,6)]));
 let parts=bySpec("tail_groups","tailMarket","tailSpec").filter(r=>flt(r)&&r.dimension===val("dimension")&&r.pct===+val("cut"));
 let labels=[...new Set(parts.map(z=>z.label))].sort((a,b)=>a-b);
 table("tailParts",["Group","Lower cap","Upper cap","Net cap","Low deletion","High deletion","Retained","Net trim"],labels.map(k=>{
   let a=parts.filter(r=>r.label===k),sum=(key,side)=>a.filter(r=>!side||r.side===side).reduce((t,r)=>t+r[key],0);
   return [val("dimension")==="yq"?quarter(+k):k,...[sum("cap","Lower"),sum("cap","Upper"),sum("cap"),sum("trim","Lower"),sum("trim","Upper"),sum("trim","Centre")+sum("trim","New singleton"),sum("trim")].map(x=>fmt(x,6))];
 }));
}
function influence(){
 let data=bySpec("influence","infMarket","infSpec").filter(r=>r.unit===val("cluster")).sort((a,b)=>Math.abs(b.dfbeta)-Math.abs(a.dfbeta));
 table("deletions",["Excluded","Rows","Leverage","Score","b after","SE after","DFBETA","DFBETAS","Conley units"],data.map(r=>[r.unit==="yq"?quarter(+r.label):r.label,num(r.deleted),pct(r.lev,2),fmt(r.score),fmt(r.b),fmt(r.se),fmt(r.dfbeta),fmt(r.dfbetas,3),fmt(r.spatial_units,3)]));
}
function sim(){
 const across=val("view")==="scenario";
 el("scenarioBox").hidden=across;el("modelBox").hidden=!across;
 let data=Array.from({length:7},(_,i)=>T["recovery"+(i+1)]).flat().filter(r=>r.market===val("mcMarket")&&r.effect===-Number(val("impact"))&&(across?r.spec===+val("mcSpec"):r.scenario===val("scenario")));
 const label=r=>across?r.scenario:tag(r)+"   "+names[r.spec];
 forest("mcPlot",data.map(r=>[label(r),r.mean_log,r.mean_log-1.96*r.sd_log,r.mean_log+1.96*r.sd_log]),"Mean recovered effects and sampling dispersion, orange line at the imposed effect",data[0].target_log);
 table("mcTable",[across?"Scenario":"Model","Mean","Bias","SD","Mean SE","Coverage","Projection","Reject","80% MDE"],data.map(z=>[across?z.scenario:tag(z),...[z.mean_log,z.bias_log,z.sd_log,z.mean_se].map(x=>fmt(x,3)),pct(z.coverage),pct(z.projection_coverage),pct(z.reject),fmt(z.mde_log,2)]));
}
function equiv(){
 const u=series("equivalence","eqMarket").filter(r=>r.design==="Baseline"&&r.loading===+val("lambda")&&r.confound===Number(val("bias").replace("−","-")));
 table("eqTable",["Model","IQR effect %","90% low","90% high","±0.25%","±0.5%","±1%"],u.map(r=>[tag(r),...[r.pct,r.lo90,r.hi90].map(x=>fmt(x,3)),...[r.tost25,r.tost50,r.tost100].map(x=>x<.0001?"<0.0001":fmt(x,4))]),true);
}
let page=0,filtered=[],cols=[];
function archive(reset=true){
 if(reset)page=0;
 let token=val("find").trim().toLowerCase(),all=T[val("dataset")];
 filtered=all.filter(r=>!token||Object.values(r).join(" ").toLowerCase().includes(token));
 cols=Object.keys(all[0]);
 const start=page*20;
 el("rowCount").textContent=filtered.length?`Rows ${num(start+1)}–${num(Math.min(start+20,filtered.length))} of ${num(filtered.length)} matching rows. Scroll horizontally for all fields.`:"No matching rows.";
 if(filtered.length)table("dataView",cols,filtered.slice(start,start+20).map(r=>cols.map(c=>r[c]??"—")));else el("dataView").replaceChildren();
 el("prev").disabled=!page;el("next").disabled=start+20>=filtered.length;
 el("save").disabled=!filtered.length;
}
function exportCSV(){
 const cell=v=>'"'+String(v??"").replaceAll('"','""')+'"';
 const body=[cols,...filtered.map(r=>cols.map(c=>r[c]))].map(r=>r.map(cell).join(",")).join("\r\n");
 const link=document.createElement("a");link.href=URL.createObjectURL(new Blob([body],{type:"text/csv;charset=utf-8"}));
 link.download=val("dataset")+".csv";link.click();setTimeout(()=>URL.revokeObjectURL(link.href),1000);
}
function connect(ids,fn){ids.split(" ").forEach(id=>el(id).addEventListener("change",()=>fn()));fn()}
group("market",["Sales","Rentals"]);group("s157",[1,5,7],7);group("allSpecs",[1,2,3,4,5,6,7],7);
opt(el("scenario"),[...new Set(T.recovery1.map(r=>r.scenario))],"Common market");
opt(el("dataset"),Object.keys(T).sort(),"regression");opt(el("document"),Object.keys(notes).sort(),"REPRODUCE.md");
fixedTables();
connect("timeMarket scale",time);connect("decompMarket account",account);connect("indexMarket",benchmark);
connect("clockMarket",clock);connect("futureMarket targetYear",prediction);connect("placeMarket placeSpec",places);
connect("tailMarket tailSpec tailGroup cut dimension",tail);connect("infMarket infSpec cluster",influence);
connect("mcMarket impact view mcSpec scenario",sim);connect("eqMarket lambda bias",equiv);connect("dataset",()=>{el("find").value="";archive()});
connect("document",()=>el("methods").textContent=notes[val("document")]);
el("find").oninput=()=>archive();el("save").onclick=exportCSV;
el("next").onclick=()=>{page++;archive(false)};el("prev").onclick=()=>{page--;archive(false)};
const sectionLinks=[...document.querySelectorAll("nav a")];
function locationMark(){
 let current=sectionLinks.filter(a=>el(a.hash.slice(1)).getBoundingClientRect().top<=100).pop()||sectionLinks[0];
 for(const a of sectionLinks)a.toggleAttribute("aria-current",a===current);
}
locationMark();window.addEventListener("scroll",locationMark,{passive:true});
document.body.dataset.ready="yes";

