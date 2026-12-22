'use strict';
const $=id=>document.getElementById(id);
const put=(id,v)=>$(id).innerHTML=v;
const markets=['Sales','Rentals'];
const times=['None','Linear trend','Linear trend + calendar quarter','Year FE','Year-quarter FE','District × year FE','District × year + calendar quarter FE'];
const short=['None','Trend','Trend + season','Year','Year-quarter','District × year','District × year + season'];
const tOptions=times.map((s,i)=>`<option value="${i+1}">${i+1} · ${s}</option>`).join('');
put('spec',tOptions); $('spec').value=7;
const spec=()=>Number($('spec').value);
const num=x=>x==null?'—':x.toLocaleString('en-GB');
const f=(x,k=2)=>x==null?'—':(Math.abs(x)<.5*10**(-k)?0:x).toFixed(k).replace('-','−');
const p=x=>x<.001?'&lt;0.001':f(x,3);
const signed=(x,k=2)=>(x>=.5*10**(-k)?'+':'')+f(x,k);
const pct=x=>signed(x)+'%';
const fx=x=>100*Math.expm1(x);
const interval=(l,h,k=2)=>`[${f(l,k)}, ${f(h,k)}]`;
const ci=(r,j=1.959964)=>[fx(r.b-j*r.se),fx(r.b+j*r.se)];
const market=m=>`<span class="${m.toLowerCase()}">${m}</span>`;
const sub=x=>`<small>${x}</small>`;
const one=(source,m,v,t,i=spec())=>D[source].find(r=>r.market===m&&r.spec===i&&(!v||r.variant===v)&&(!t||r.term===t));
const perMarket=fn=>markets.map(fn).join('');
function table(head,rows,active=-1) {
  return `<div class="scroll"><table><thead><tr>${head.map(h=>`<th scope="col">${h}</th>`).join('')}</tr></thead><tbody>`+
    rows.map((r,j)=>`<tr class="${j===active?'active':''}">${r.map(c=>`<td>${c}</td>`).join('')}</tr>`).join('')+'</tbody></table></div>';
}
const compare=(pairs,active=-1)=>table(['Specification',market('Sales')+' · % [95% CI]','β (SE)','Sales N',market('Rentals')+' · % [95% CI]','β (SE)','Rental N'],
 pairs.map(([label,fn])=>[label,...markets.flatMap(m=>{
   const r=fn(m);return r?[pct(fx(r.b))+sub(interval(...ci(r))),f(r.b,5)+sub('('+f(r.se,5)+')'),num(r.n)]:['—','—','—'];
 })]),active);
const duo=(src,labels,term)=>Object.entries(labels).map(([v,label])=>[label,m=>one(src,m,v,term)]);
const color=m=>m==='Sales'?'#006c68':'#aa4225';
const line=(x,y,end,z,cls='line')=>`<line class="${cls}" x1="${x}" y1="${y}" x2="${end}" y2="${z}"/>`;
const txt=(x,y,s,a='start',cls='')=>`<text x="${x}" y="${y}" text-anchor="${a}" class="${cls}">${s}</text>`;
const svg=(h,body,label)=>`<svg role="img" aria-label="${label}" viewBox="0 0 480 ${h}" class="plot">${body}</svg>`;
const mark=(tip,body)=>`<g class="mark" data-tip="${tip}" tabindex="0" aria-label="${tip}">${body}</g>`;
const figure=(m,caption,body,foot='')=>`<figure><div class="charttitle"><strong>${market(m)}</strong><span class="small">${caption}</span></div>${body}<figcaption>${foot}</figcaption></figure>`;
function forest(id,pairs,unit='Δ price, %',selected=false){
  const c=markets.flatMap(m=>pairs.flatMap(([,get])=>ci(get(m))));
  const bound=Math.max(...c.map(Math.abs),.02)*1.06, x=v=>300+v/bound*109;
  put(id,perMarket(m=>{
    const H=pairs.length*34+42;
    let s='';
    for(const a of [-1,-.5,0,.5,1]){
      const v=bound*a;
      s+=line(x(v),8,x(v),H-30,a?'line':'zero')+txt(x(v),H-10,f(v,Math.abs(bound)<2?2:1),'middle','axis');
    }
    pairs.forEach(([label,get],j)=>{
      const r=get(m), [l,h]=ci(r), b=fx(r.b), y=24+34*j, ink=color(m);
      if(selected && spec()===j+1)s+=`<rect width="480" height="31" y="${y-16}" fill="#00887a" opacity=".07"/>`;
      s+=mark(`${m} · ${label} · ${pct(b)} · 95% CI ${interval(l,h)} · N ${num(r.n)}`,
        txt(0,y+4,label)+`<path stroke="${ink}" stroke-width="2" d="M${x(l)},${y} H${x(h)} M${x(l)},${y-4}v8 M${x(h)},${y-4}v8"/><circle cx="${x(b)}" cy="${y}" r="5" fill="${ink}" stroke="#fff"/>`+txt(480,y+4,pct(b),'end','number'));
    });
    return figure(m,unit,svg(H,s,m+' percentage effects with 95% intervals'));
  }));
}
function series(m){
  const q=D.quarters.filter(r=>r.market===m);
  const x=i=>50+407*i/(q.length-1);
  let s='';
  [['x','Recorded spills per week',1],['adj','Adjusted log price × 100',100]].forEach(([key,label,k],panel)=>{
    const y0=panel*160+33;
    const values=q.map(r=>k*r[key]), lo=Math.min(...values), hi=Math.max(...values);
    const y=v=>y0+90*(hi-v)/(hi-lo);
    s+=txt(0,y0-17,label);
    for(const a of [hi,(hi+lo)/2,lo])s+=line(47,y(a),464,y(a))+txt(39,y(a)+4,f(a,panel?1:2),'end','axis');
    if(panel)s+=line(46,y(0),464,y(0),'zero');
    s+=`<polyline points="${values.map((v,i)=>[x(i),y(v)].join(',')).join(' ')}" fill="none" stroke="${color(m)}" stroke-width="2.5"/>`;
    values.forEach((v,i)=>{
      s+=mark(q[i].quarter+' · '+label+' '+f(v,3)+' · N '+num(q[i].n),`<circle cx="${x(i)}" cy="${y(v)}" r="4" fill="${color(m)}"/>`);
      if(i%4===0)s+=txt(x(i),y0+110,q[i].quarter,'middle','axis');
    });
  });
  return figure(m,'Quarterly averages',svg(310,s,m+' quarterly paths'),'Mean price residuals from model 1. Each point represents a transaction quarter.');
}
function timeSection(){
  const pairs=times.map((s,i)=>[(i+1)+' · '+s,m=>one('baseline',m,null,null,i+1)]);
  forest('baselinePlot',pairs.map((a,i)=>[(i+1)+'  '+short[i],a[1]]),'One more spill per week',true);
  put('baselineTable',compare(pairs,spec()-1));
  put('decomp',table(['Market','No-time β','Time share of SS','Time contribution','Remaining contribution','Model '+spec()+' β','Residual SD'],
    markets.map(m=>{const r=one('baseline',m);return [market(m),f(r.no_time,5),f(100*r.time_share,2)+'%',f(r.between,5),f(r.within,5),f(r.b,5),f(r.sd_x,3)];})));
  put('leaveText',perMarket(m=>{
    const a=D.influence.filter(r=>r.market===m&&r.spec===spec()),vals=a.map(r=>fx(r.b));
    return `<div><strong>${m} · Model ${spec()}.</strong> Excluding 2021 Q1 gives ${pct(vals[0])}, compared with ${pct(fx(one('baseline',m).b))} in the full sample. Omitting each quarter in turn gives a range of ${pct(Math.min(...vals))} to ${pct(Math.max(...vals))}.</div>`;
  }));
  put('quarterData',perMarket(m=>'<h4>'+market(m)+'</h4>'+table(['Quarter','Mean rate','Adjusted log ×100','Zero rate','History, days','Quarter N','Quarter β (SE)','Share of SS','Omit quarter β (SE)'],
    D.quarters.filter(r=>r.market===m).map(r=>{
      const a=D.influence.find(i=>i.market===m&&i.spec===spec()&&i.yq===r.yq);
      return [r.quarter,f(r.x,3),f(100*r.adj),f(100*r.zero,1)+'%',f(r.days,0),num(r.nx),f(r.b,4)+sub('('+f(r.se,4)+')'),f(100*a.share_ss,1)+'%',f(a.b,4)+sub('('+f(a.se,4)+')')];
    }))));
}
put('series',perMarket(series));
put('headline',perMarket(m=>{
 const a=one('baseline',m,null,null,1),b=one('baseline',m,null,null,5);
 return `<div class="card"><strong>${market(m)}</strong><div class="big">${pct(fx(a.b))} → ${pct(fx(b.b))}</div><div class="small">No time controls → Year-quarter fixed effects<br>Adjusted 95% interval ${interval(...ci(b))}% · ${num(b.n)} transactions</div></div>`;
}));
put('windowSummary','<strong>The window can reverse the sign.</strong> For the same rental transactions from 2022, the no-time estimate is +0.94% using the last 91 days and −2.17% using the previous calendar year. Both approach zero under model 7.');
put('windowStory','With the same rental transactions from 2022, the 91-day and previous-year estimates move from +0.94% and −2.17% in model 1 to −0.06% and +0.10% in model 7. Every complete-window interval includes zero under model 7 in both markets. Longer histories and later starts can substantially reduce precision.');
const windows={prior:'Since Jan 2021',m03:'91 days',m06:'182 days',m12:'365 days',m24:'730 days',prev:'Previous calendar year',study:'Study period',leave:'Omit transaction year'};
function windowSection(){
 const s=$('windowSet').value;
 const labels={common22:'From 2022, all five windows are complete on a common sample. A two-year history is not yet available in 2022.',
 common23:'From 2023, all six windows are complete. Rentals cover only 2023. Year effects add no variation and several of the seven controls become redundant.',
 full:'Require the entire lookback period. Each row uses its own eligible sample. The first row uses the full baseline.',
 caps:'Windows start no earlier than January 2021. Of the 730-day inputs, 95,239 of 168,376 sales and 30,038 of 46,424 rental listings have shorter histories before fixed-effect exclusions.',
 restricted:'Keep the original cumulative definition and exclude earlier transactions. The estimation sample changes on each row. Rentals end in 2023.',
 future:'These three rows share the same transactions. The last two can incorporate future information. They proxy long-run spill propensity, not information available on the transaction date.'};
 put('windowNote',labels[s]);
 const sets={common22:['prior','m03','m06','m12','prev'],common23:['prior','m03','m06','m12','m24','prev'],
   full:['prior','m03','m06','m12','m24','prev'],caps:['prior','m03','m06','m12','m24'],future:['prior','study','leave']};
 const variants=s==='restricted'?{prior:'All dates',prior_2022:'2022 onwards',prior_2023:'2023 onwards'}:
   Object.fromEntries(sets[s].map(key=>[(s.startsWith('common')||s==='future'?s+'_':'')+key+(s==='full'&&key.startsWith('m')?'_full':''),windows[key]]));
 const pairs=duo('windows',variants);
 forest('windowPlot',pairs);
 put('windowRows',compare(pairs));
 const keys=['m03','m06','m12','m24','m03_full','m06_full','m12_full','m24_full','prev','study','leave'];
 put('paired',perMarket(m=>'<h4>'+market(m)+'</h4>'+table(['Window','To date, matched','Window, matched','Matched N','Window, all','Available N','Residual SD¹'],
 keys.map(k=>{
  const r=one('windows',m,'pair_'+k), b=one('windows',m,'base_'+k), a=one('windows',m,k);
  const show=z=>pct(fx(z.b))+sub(interval(...ci(z)));
  return [windows[k.split('_')[0]]+(k.startsWith('m')?k.includes('_')?' · full':' · capped':''),show(b),show(r),num(r.n),show(a),num(a.n),f(r.sd_x,3)];
 }))+'<p class="note">Percentage differences [95% CI]. ¹ Residual SD of the matched alternative exposure.</p>'));
}
function spatialSection(){
 const sample=$('ringSample').value, key='rings_'+$('counts').value+sample;
 const labels={r50:'0–50 m',r100:'50–100 m',r250:'100–250 m',r500:'250–500 m',r1000:'500–1,000 m'};
 const pairs=Object.entries(labels).map(([t,label])=>[label,m=>one('spatial',m,key,t)]);
 forest('ringsPlot',pairs,'One more spill per week in ring');
 put('ringsTable',compare(pairs));
 put('ringTests',perMarket(m=>{
  const a=one('spatial',m,key,'near_minus_far');
  return `<div><strong>${m}.</strong> Joint equality p = ${p(a.p_equal)}. Nearest minus farthest slope ${f(a.b,4)} (SE ${f(a.se,4)}) in log units.</div>`;
 }));
 put('radii',perMarket(m=>'<h4>'+market(m)+'</h4>'+table(['Radius and sample','β','SE','95% CI, log points','Residual SD','% per residual SD','N'],
 [250,500,1000].flatMap(rad=>['max','common'].map(a=>{
   const r=one('spatial',m,$('weight').value+'_'+rad+'_'+a);
   return [num(rad)+' m · '+(a==='max'?'available':'common'),f(r.b,5),f(r.se,5),interval(r.b-1.96*r.se,r.b+1.96*r.se,5),f(r.sd_x,3),pct(fx(r.b*r.sd_x)),num(r.n)];
 })))));
 put('geoTable',compare(duo('spatial',{geo_base:'Baseline',river_linear:'River distance',river_bins:'River bands',cso_linear:'Overflow distance only',sites_linear:'Site count only',river_cso:'River bands + overflow distance',river_cso_n:'Above + linear site count',geo_bands:'Both sets of bands + grouped count',geo_flexible:'Interacted bands + grouped count',geo_one_base:'One site · baseline',geo_one_flexible:'One site · interacted bands'})));
}
function shapeSection(){
 const q=[1,2,3,4].map(i=>['Q'+i+' vs zero',m=>one('shape',m,'bins','q'+i)]);
 forest('binsPlot',q,'Positive frequency quartiles');
 put('shapeRows',compare([...q,['Q4 vs Q1',m=>one('shape',m,'bins','q4-q1')],
   ['Any vs zero',m=>one('shape',m,'any')],
   ['Jump at zero¹',m=>one('shape',m,'positive_jump','any_spill')],
   ['Slope with jump¹',m=>one('shape',m,'positive_jump','x')],
   ['Only positive · slope',m=>one('shape',m,'only_positive')],
   ['Extra hour per week',m=>one('shape',m,'hours')]])+
   '<p class="note">¹ Joint regression with both an indicator for any exposure and the continuous rate. The jump is the fitted intercept difference at zero.</p>');
 put('splines',perMarket(m=>'<h4>'+market(m)+'</h4>'+table(['Group','Upper endpoint','N before FE','Spline slope','SE'],
   D.knots.filter(r=>r.market===m).map(r=>{
    const a=one('shape',m,'spline','q'+r.group);
    return [r.group?'Q'+r.group:'Zero',f(r.upper,4),num(r.n),f(a?.b,5),f(a?.se,5)];
   }))+`<p>Bin test p = ${p(one('shape',m,'bins').p_joint)}. Spline test p = ${p(one('shape',m,'spline').p_joint)}.</p>`));
 const names={river:'≤100 m from river vs farther',coast:'Coastal site (≤2 km) vs inland',direction:'Downstream home vs upstream',news:'Local coverage vs none',flat:'Flat vs house',persistent:'All four quarters vs 1–3',dry:'Dry vs wet hours'};
 put('groupsTable',perMarket(m=>'<h4>'+market(m)+'</h4>'+table(['Contrast','First slope','Second slope','Difference (SE)','95% CI','p','Holm p','N'],
  Object.entries(names).map(([v,label])=>{
    const r=one('heterogeneity',m,v);
    return [label,f(r.b1,5)+sub('n '+num(r.n1)),f(r.b0,5)+sub('n '+num(r.n0)),
      f(r.b,5)+sub('('+f(r.se,5)+')'),interval(r.b-1.96*r.se,r.b+1.96*r.se,4),p(r.p),p(r.p_holm),num(r.n)];
  }))));
}
function tailSection(){
 const grp=$('cutGroup').value, mode=$('tailMode').value;
 const cuts=[1,5,10,50];
 const label=q=>q/10+'% each tail';
 const pairs=[['Original',m=>one('baseline',m)],...cuts.map(q=>[label(q),m=>one('tails',m,mode+'_'+grp+'_'+q)])];
 forest('tailPlot',pairs,mode==='cap'?'Capped outcomes':'Trimmed sample');
 put('tailTable',compare(pairs));
 put('cutTable',perMarket(m=>'<h4>'+market(m)+'</h4>'+table(['Period','Each tail','Lower (£)','Upper (£)','Below','Above','N before FE'],
   D.thresholds.filter(r=>r.market===m&&r.group.startsWith(grp)).map(r=>[r.period||'Pooled',100*r.cut+'%',num(r.lo),num(r.hi),num(r.low),num(r.high),num(r.n)]))));
 const labels={};
 cuts.forEach(q=>{labels['xcap_'+q]='Cap top '+q/10+'% of exposure';labels['xtrim_'+q]='Trim top '+q/10+'% of exposure';});
 put('exposureTails',compare([pairs[0],...duo('tails',{...labels,leverage:'Drop top 1% by leverage',category_a:'Standard sales (A)',no_other:'Exclude type Other',england:'England only'})]));
}
function grid(){
 const data=D.grid.filter(r=>r.market===$('gridMarket').value&&r.pc===($('pc').value==='yes'));
 const times=[...new Set(data.map(r=>r.time))];
 put('fullGrid',table(['Time controls','No location FE','District','MSOA','LSOA'],times.map(t=>[t.replaceAll('LAD x','District ×'),
  ...['None','LAD','MSOA','LSOA'].map(l=>{
   const r=data.find(a=>a.time===t&&a.location===l);
   return r?`${f(r.original,4)} → ${f(r.b,4)}${sub('SE '+f(r.original_se,4)+' → '+f(r.se,4)+' · '+num(r.n))}`:'—';
 })])));
}
function economics(){
 const labels={unit:'One more spill per week',iqr:'25th → 75th percentile',sd:'One standard deviation',remove_mean:'Mean → zero'};
 const money=x=>(x<0?'−':'')+'£'+Math.abs(x).toLocaleString('en-GB',{minimumFractionDigits:2,maximumFractionDigits:2});
 put('economicTable',perMarket(m=>'<h4>'+market(m)+' · Median '+money(one('baseline',m).ref_price)+'</h4>'+table(
  ['Change in exposure','Spills/week','Difference','95% CI (%)','At median','95% CI (£)'],
  D.economic.filter(r=>r.market===m&&r.spec===spec()).map(r=>{
   const scale=one('baseline',m).ref_price/100;
   return [labels[r.contrast],signed(r.dx,3),signed(r.estimate,3)+'%',interval(r.lo,r.hi,3),money(r.money),money(r.lo*scale)+' to '+money(r.hi*scale)];
  }))));
 put('equiv',perMarket(m=>'<h4>'+market(m)+'</h4>'+table(['Time controls','IQR effect','90% CI (%)','±0.25%','±0.50%','±1%'],
  D.economic.filter(r=>r.market===m&&r.contrast==='iqr').map(r=>[r.spec+' · '+times[r.spec-1],pct(r.estimate),interval(r.lo90,r.hi90,3),
    ...[25,50,100].map(k=>{const a=r['tost'+k];return a<.05?'<strong class="ok">Yes · '+p(a)+'</strong>':p(a);})]),spec()-1)));
 $('equiv').querySelectorAll('strong.ok').forEach(t=>t.parentElement.classList.add('pass'));
}
const titles={baseline:'Seven specifications',quarters:'Quarterly cross-sections',influence:'Quarterly influence',windows:'Exposure windows',spatial:'Spatial models',shape:'Nonlinearities',knots:'Positive quartiles',heterogeneity:'Slope differences',tails:'Outlier checks',thresholds:'Tail cutoffs',grid:'Full 1% cap grid',economic:'Effect sizes'};
put('dataset',Object.entries(titles).map(([key,title])=>`<option value="${key}">${title}</option>`).join(''));
put('filterSpec','<option value="0">All</option>'+tOptions);
function catalog(download=false){
 const key=$('dataset').value, fields=[...new Set(D[key].flatMap(r=>Object.keys(r)))];
 const hasSpec=fields.includes('spec');
 $('filterSpec').disabled=!hasSpec;
 const rows=D[key].filter(r=>($('market').value==='Both'||$('market').value===r.market)&&
    (!hasSpec||!Number($('filterSpec').value)||r.spec===Number($('filterSpec').value)));
 if(download){
   const quoted=v=>'"'+String(v??'').replaceAll('"','""')+'"';
   const contents=[fields.join(','),...rows.map(r=>fields.map(k=>quoted(r[k])).join(','))].join('\r\n');
   const a=document.createElement('a');
   a.href=URL.createObjectURL(new Blob([contents],{type:'text/csv;charset=utf-8'}));
   a.download='hedonics-'+key+'.csv';a.click();setTimeout(()=>URL.revokeObjectURL(a.href),1000);
 }else{
   put('count',num(rows.length)+' rows · Scroll horizontally for additional fields. Exports retain the stored precision.');
   put('catalog',table(fields,rows.map(r=>fields.map(k=>typeof r[k]==='number'?Number.isInteger(r[k])?num(r[k]):f(r[k],6):String(r[k]??'—')))));
   $('catalog').querySelector('.scroll').style.overflow='visible';
   $('catalog').scrollTop=0;$('catalog').scrollLeft=0;
 }
}
function refresh(){timeSection();windowSection();spatialSection();shapeSection();tailSection();economics();}
$('spec').addEventListener('change',refresh);
for(const [fn,ids] of [[windowSection,['windowSet']],[spatialSection,['ringSample','counts','weight']],[tailSection,['tailMode','cutGroup']],[grid,['gridMarket','pc']],[()=>catalog(),['dataset','market','filterSpec']]]){
 ids.forEach(id=>$(id).addEventListener('change',fn));
}
$('download').addEventListener('click',()=>catalog(true));
const tip=$('tip');
for(const event of ['pointermove','focusin'])document.addEventListener(event,e=>{
 const m=e.target.closest('[data-tip]');
 if(!m){tip.style.display='none';return;}
 const box=m.getBoundingClientRect();
 tip.textContent=m.dataset.tip;
 tip.style.display='block';
 tip.style.top=Math.max(2,Math.min(innerHeight-tip.offsetHeight-8,(e.clientY||box.bottom)+12))+'px';
 tip.style.left=Math.max(2,Math.min(innerWidth-tip.offsetWidth-8,(e.clientX||box.left)+10))+'px';
});
for(const event of ['scroll','focusout','pointerleave'])document.addEventListener(event,()=>tip.style.display='none');
refresh();grid();catalog();
