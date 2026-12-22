const $=id=>document.getElementById(id),put=(id,s)=>$(id).innerHTML=s
const f=(x,n=2)=>Number(x).toFixed(n).replace(/^-/,'−'),pct=(b,n=2)=>f(100*Math.expm1(b),n)+'%',count=n=>n.toLocaleString('en-GB')
const pp=(b,n=2)=>f(b*100,n),prob=p=>p<.001?'&lt;0.001':f(p,3)
function bounds(b,s,k=1,q=1.96,n=2){return '['+pct((b-q*s)*k,n)+', '+pct((b+q*s)*k,n)+']'}
const result=(b,s,k=1,n=2)=>pct(b*k,n)+' &nbsp;'+bounds(b,s,k,1.96,n)
const diff=(b,s,k=1)=>pp(b*k)+' &nbsp;['+pp((b-1.96*s)*k)+', '+pp((b+1.96*s)*k)+']'
const markets={Sales:'Sales',Rentals:'Rental listings'},measures={x:'Unweighted sum',expw:'Exponential sum'},weights={...measures,idw:'Inverse distance',floor10:'Inverse, 10 m floor',avg:'Exponential mean'}
const rad={250:'250 m',500:'500 m'},pool={eligible:'Radius-specific',shared:'Same transactions at all radii'}
const specs={1:'No time controls',2:'Linear trend',3:'Trend + calendar quarter',4:'Year',5:'Year-quarter',6:'District × year',7:'District × year + calendar quarter'}
const stages={base:'Property + fixed effects',weight:'+ matched site presence',layout:'+ counts and proximity',water:'+ water geography',risk:'+ flood and terrain',full:'+ other amenities'}
const labels={weight:'Matched site presence',layout:'Site layout and counts',river:'River distance',size:'Waterway size',coast:'Tidal boundary',flood:'Postcode flood risk',history:'Recorded flooding',terrain:'Elevation and slope',green:'Parks and woodland',works:'Treatment works',transport:'Roads and rail',industry:'Industrial land',all:'All spatial controls',hydro:'Water geography',hazards:'Hazards and terrain',amenities:'Other amenities',infrastructure:'All infrastructure'}
const checks={reference:'Full model',winsor:'Prices capped at 5 / 95',exposure99:'Exclude top 1% of exposure',one:'One site only',local_year:'LSOA × year',site:'Nearest-site effects',flood_counts:'Add flood counts',pre:'Reduced map controls',pc_common:'Full model on postcode sample',pc:'Postcode effects',minus_positive:'Drop largest positive district',minus_negative:'Drop largest negative district',minus_ten:'Drop ten most influential districts',minus_one:'Drop most influential district',minus_five:'Drop five most influential districts',interacted:'Vary property and time slopes',exclude_top:'Exclude top 1% of exposure'}
const groups={v100:'Inland river ≤100 m',major250:'Major drainage ≤250 m',fh:'High-risk postcode',past_r:'Earlier river flood',tide1000:'Tidal boundary ≤1 km',park150:'Park ≤150 m',multi:'Multiple sites',c100:'Nearest site ≤100 m',site2:'Any site ≤2 km from coast',bath:'Any bathing designation',shore500:'Tidal boundary ≤500 m',shore2000:'Tidal boundary ≤2 km'}
const keys={Sales:'Sales',Rentals:'Rentals'}
function tab(head,body,em=-1){
 return '<div class="scroll" tabindex="0"><table><thead><tr>'+head.map(t=>'<th scope="col">'+t+'</th>').join('')+'</tr></thead><tbody>'+body.map((row,i)=>'<tr class="'+(i===em?'focus':'')+'">'+row.map(t=>'<td>'+t+'</td>').join('')+'</tr>').join('')+'</tbody></table></div>'
}
function filters(id,defs,fn){
 const box=$(id+'Filters')
 box.innerHTML=defs.map(([label,opts,start])=>'<label>'+label+'<select>'+Object.entries(opts).map(([v,t])=>'<option value="'+v+'" '+(v==start?'selected':'')+'>'+t+'</option>').join('')+'</select></label>').join('')
 const update=()=>fn(...Array.from(box.querySelectorAll('select'),s=>s.value))
 box.addEventListener('change',update);update()
}
const mk=['Market',markets],radius=['Radius',rad],weight=['Measure',measures]
const pick=(set,m,r,w)=>data[set].filter(v=>v.market==m&&v.radius==r&&v.weight==w)
const overview=[]
for(const r of [250,500]) for(const m of Object.keys(keys))for(const w of ['x','expw']){
 const rows=pick('grid',m,r,w).filter(v=>v.spec==7&&v.sample=='eligible')
 const [a,b,c]=['base','weight','full'].map(k=>rows.find(v=>v.stage==k))
 overview.push([m+' · '+r+' m',w=='x'?'Flat':'Exponential',count(c.n),pct(a.b*a.iqr,3),pct(b.b*b.iqr,3),result(c.b,c.se,c.iqr,3)])
}
put('overview',tab(['Market · radius','Weights','N','Base','+ site presence','Full model · 95% CI'],overview))
function chart(rows,k){
 const max=Math.max(...rows.map(v=>100*Math.expm1((Math.abs(v.b)+1.96*v.se)*k)))*1.07
 const pos=z=>50+50*100*Math.expm1(k*z)/max
 let html='<div class="chart"><div class="line"><strong>Cumulative controls</strong><div class="scale"><span>−'+f(max)+'%</span><span>0</span><span>+'+f(max)+'%</span></div><div class="fig">Price difference · 95% CI</div></div>'
 for(const v of rows){
   const a=pos(v.b-1.96*v.se),b=pos(v.b+1.96*v.se)
   html+='<div class="line '+(v.stage=='full'?'end':'')+'"><span>'+stages[v.stage]+'</span><div class="track" aria-hidden="true"><span class="bar" style="left:'+a+'%;width:'+(b-a)+'%"></span><span class="dot" style="left:'+pos(v.b)+'%"></span></div><div class="fig">'+result(v.b,v.se,k,3)+'</div></div>'
 }
 put('chart',html+'</div>')
}
filters('main',[mk,['Radius',{...rad,1000:'1,000 m'}],['Measure',weights,'expw'],['Time structure',specs,7],['Sample',pool],['Contrast',{iqr:'Sample IQR',fixed:'One spill/week at 100 m',unit:'One exposure unit'}]],(m,r,w,s,p,c)=>{
 const a=pick('grid',m,r,w).filter(v=>v.sample==p)
 const rows=a.filter(v=>v.spec==s&&stages[v.stage]),v=rows.at(-1)
 const scale=z=>c=='iqr'?z.iqr:c=='fixed'&&w=='expw'?.5:1,k=scale(v)
 const text=c=='fixed'&&w=='avg'?'A fixed location has no unique effect on a normalised mean. Showing a one-unit increase in the mean.':c=='iqr'?'The IQR uses the observed exposure distribution after fixed-effect exclusions.':'This is a fixed change in the exposure index and may be large relative to observed variation.'
 put('summary','<strong>'+count(v.n)+' observations &nbsp; · &nbsp; IQR '+f(v.iqr,4)+' &nbsp; · &nbsp; plotted change '+f(k,4)+'</strong><p class="note">'+text+'</p>')
 chart(rows,k)
 const q=1.644853627,lim=Math.max(...[-1,1].map(t=>Math.abs(100*Math.expm1((v.b+t*q*v.se)*k))))
 const eq=[.25,.5,1].filter(t=>t>lim).map(t=>'±'+t+'%')
 put('intervals','<div class="call">The full-model 90% interval is <strong>'+bounds(v.b,v.se,k,q,3)+'</strong>. It fits inside '+(eq.length?eq.join(' and '):'none of the ±0.25%, ±0.5% and ±1% bounds')+'. The full controls retain '+f(100*v.retained,1)+'% of residual exposure variation.'+(v.se5?' With 5 km Conley errors the 95% interval is '+bounds(v.b,v.se5,k,1.96,3)+'. The top 1% of observations by squared residual exposure account for '+f(100*v.top1,1)+'% of its variation.':'')+'</div>')
 put('time',tab(['Time structure','N','β','SE','Base','Full model · 95% CI'],Object.entries(specs).map(([j,label])=>{
    let x=a.find(t=>t.stage=='full'&&t.spec==j),b=a.find(t=>t.stage=='base'&&t.spec==j)
    return [j+' · '+label,count(x.n),f(x.b,6),f(x.se,6),pct(b.b*scale(x),3),result(x.b,x.se,scale(x),3)]
 }),s-1))
 const all=pick('grid',m,r,w).filter(t=>t.spec==7&&t.sample=='eligible')
 const value=z=>pct(z.b*scale(z),3)
 put('individual',tab(['Group','Added to infrastructure','Omitted from full'],all.filter(t=>t.stage.startsWith('add_')).map(t=>[labels[t.stage.slice(4)],value(t),value(all.find(j=>j.stage=='omit_'+t.stage.slice(4)))])))
})
filters('factor',[mk,radius,['Measure',{...measures,idw:weights.idw},'expw']],(m,r,w)=>{
 let a=pick('importance',m,r,w)
 let ordered=['all','infrastructure','hydro','hazards','amenities',...Object.keys(labels).slice(0,12)]
 put('factors',tab(['Group added last','Price partial R² (%)','Exposure partial R² (%)','Shift · 95% CI (log pp)'],ordered.map(j=>{
    const v=a.find(x=>x.block==j)
    return [labels[j],pp(v.price_r2,3),pp(v.exposure_r2,3),diff(v.shift,v.se,v.iqr)]
 }),0))
 const t=w=='idw'?'expw':w
 const fl={all:'Original sample · base',all_noea:'Original · no EA controls',core_noea:'Matched · no EA controls',full:'Matched · full',runoff:'Matched + runoff',routed:'Routed subset · full',hand:'Routed + drainage height',joint:'Routed + height and runoff'}
 let vals=pick('flood',m,r,t)
 vals.push({...pick('grid',m,r,t).find(z=>z.sample=='eligible'&&z.spec==7&&z.stage=='full'),check:'full'})
 const span=vals.at(-1).iqr
 put('flood','<b>'+m+' · '+r+' m · '+weights[t]+' · matched IQR held fixed</b>'+tab(['Coverage and controls','N','Estimate · 95% CI'],Object.entries(fl).map(([j,title])=>{let v=vals.find(z=>z.check==j);return [title,count(v.n),result(v.b,v.se,span,3)]}),3))
})
filters('coast',[mk,weight],(m,w)=>{
 let a=pick('split',m,250,w)
 put('compare',tab(['250 m · '+count(a[0].n)+' observations','Full · 95% CI','Within · 95% CI','Remaining slope¹','Within share'],a.map(v=>[({overall:'All',shore:'Within 1 km',inland:'Farther inland'})[v.target],result(v.b,v.se,v.iqr),result(v.within,v.se_within,v.iqr),pct(v.between*v.iqr),pp(v.share,1)+'%']),1)+'<small>¹ Each slope is expressed as a price difference for the same full-sample IQR. Subgroup models include both slopes together.</small>')
 let h=data.shore.filter(v=>v.market==m&&v.weight==w)
 let span=h[0].iqr
 put('shore',tab(['250 m · definition or check','N','Group share','Group · 95% CI','Difference · 95% CI (log pp)'],h.map(v=>[v.group=='tide1000'?checks[v.check]:groups[v.group],count(v.n),pp(v.share,1)+'%',result(v.b1,v.se1,span),diff(v.delta,v.se,span)]),0)+'<small>Fixed reference IQR of '+f(span,3)+'. The difference compares the indicated group with all other observations.</small>')
 const u=data.heterogeneity.filter(v=>v.market==m&&v.weight==w)
 put('subgroups',tab(['Group','Radius','Group estimate','Other','Difference · 95% CI (log pp)','p','Holm p'],u.map(v=>[groups[v.group],v.radius+' m',pct(v.b1*v.iqr),pct(v.b0*v.iqr),diff(v.delta,v.se,v.iqr),prob(v.p),prob(v.holm)])))
})

filters('band',[mk,['Sample',pool],['Model',{full:'Full model',winsor:'Prices capped at 5 / 95',pc_common:'Full on postcode sample',pc:'Postcode effects'}]],(m,p,c)=>{
 const nm={r50:'0–50 m',r100:'50–100 m',r250:'100–250 m',r500:'250–500 m',r1000:'500–1,000 m',mid_inner:'250–500 vs 100–250',mid_outer:'250–500 vs 500–1,000'}
 const a=data.bands.filter(v=>v.market==m&&v.sample==p&&v.check==c),x=a[0]
 put('bands','<strong>'+count(x.n)+' observations · equal slopes p = '+prob(x.p_equal)+' · all slopes zero p = '+prob(x.p_zero)+'</strong>'+tab(['Band or comparison','β','SE','Price change or contrast · 95% CI'],a.map(v=>[nm[v.term],f(v.b,5),f(v.se,5),v.term.startsWith('mid')?diff(v.b,v.se)+' log pp':result(v.b,v.se)]),3))
 const z=data.mechanism.filter(v=>v.market==m&&['connected','single','both_sides'].includes(v.test))
 put('flow',tab(['Comparison','Radius','Weight','N','Downstream','Upstream','Difference · 95% CI (log pp)'],z.map(v=>{
   const k=v.weight=='x'?1:.5
   return [({connected:'Connected',single:'One site',both_sides:'Both sides + site FE'})[v.test],v.radius+' m',v.weight=='x'?'Flat':'Exp.',count(v.n),pct(v.b1*k),pct(v.b2*k),diff(v.delta,v.se,k)]
 })))
})
filters('stress',[mk,['Radius',rad,500],weight],(m,r,w)=>{
 let a=pick('stress',m,r,w)
 put('stress',tab(['Check','N','β','SE','Price difference · 95% CI'],a.map(v=>[checks[v.check],count(v.n),f(v.b,5),f(v.se,5),result(v.b,v.se,v.iqr,3)]),0)+'<small>Reduced map controls retain infrastructure, river and tidal distances, drainage size, historic floods and 2018 works. The local-year model keeps calendar quarters.</small>')
 let v=pick('mechanism',m,r,w).find(z=>z.test=='hours')
 put('hours','<div class="call"><b>Spill duration.</b> Replacing weekly counts with hours using the same weights and controls gives '+result(v.b1,v.se1,v.iqr,3)+' for an increase of '+f(v.iqr,2)+' weighted hours per week.</div>')
})
const names={grid:'All specifications',parts:'Coefficient decomposition',importance:'Control contributions',bands:'Joint bands',stress:'Robustness',flood:'Flood sensitivity',coverage:'Coverage',shore:'Coastal checks',heterogeneity:'Interactions',mechanism:'River direction and hours',split:'Within-postcode split',direct_checks:'Verification'}
for(const [k,name] of Object.entries(names)){
 const button=document.createElement('button')
 button.textContent=name
 button.onclick=()=>{
  const keys=Object.keys(data[k][0])
  const csv=[keys.join(','),...data[k].map(a=>keys.map(j=>a[j]??'').join(','))].join('\n')
  const url=URL.createObjectURL(new Blob([csv],{type:'text/csv'}))
  const link=document.createElement('a')
  link.href=url;link.download=k+'.csv';link.click()
  setTimeout(()=>URL.revokeObjectURL(url),2000)
 }
 $('exports').appendChild(button)
}
