'use strict';
const $=id=>document.getElementById(id);
function decode(data){
 const raw=atob(data),bytes=new Uint8Array(raw.length);
 for(let i=0;i<raw.length;i++)bytes[i]=raw.charCodeAt(i);
 return bytes;
}
const bytes=decode(packed);
const grid=new DataView(bytes.buffer);
if(bytes.length!==69*metadata.n)throw Error('Incomplete results');
const groups=[
 ['Property characteristics','X','Property type in both markets, plus new-build status and tenure for sales or bedrooms and bathrooms for rentals.'],
 ['Overflow infrastructure','I','Number of Site Groups within the selected radius. Weighted models also include the sum of the same distance weights, regardless of spill rates.'],
 ['Overflow proximity','D','Log distance to the nearest overflow, indicators within 50, 100 and 200 m, and indicators for at least two or three sites.'],
 ['River proximity','R','Log distance to the nearest inland river and indicators within 50, 100, 250, 500 and 1,000 m.'],
 ['River size','B','Log distances to drainage networks with upstream areas of at least 10, 100 and 1,000 km², to mapped river lines and to river banks. Includes an indicator within 250 m of the 100 km² network.'],
 ['Coastal proximity','C','Log distance to the generalised tidal boundary, including estuaries, and indicators within 250 m and 1 km.'],
 ['Flood risk and terrain','F','Highest recorded postcode risk band, groundwater possibility, four flood-history indicators before 2021, elevation, slope and relative height. Includes indicators for height up to 10 m and gradient of at least 5%.'],
 ['Local amenities','A','Log distances to parks, woods, major roads, rail, industrial land and treatment works from two sources. Proximity thresholds are 150 m for parks and woods, 100 m for roads and rail, 200 m for industry and 500 m for either works source.']
];
const measures=[
 ['Unweighted','Sum of weekly spill rates within the selected radius. Each site has weight 1.'],
 ['Exponential','Sum of weekly spill rates weighted by 2<sup>−d/100</sup>. The weight halves every 100 m.'],
 ['Inverse distance','Sum of weekly spill rates weighted by 100/d, where d is distance in metres. The weight is 1 at 100 m.']
];
const loc=['No location FE','District FE','MSOA FE','LSOA FE'];
const times=metadata.times.map(t=>t.replaceAll('LAD','District').replaceAll(' x ',' × '));
const slides=[[0,1,1],[1,1,1],[1,3,1],[1,4,1],[1,4,9],[1,4,12]];
const format=(x,n=4)=>(x<0?'−':'')+Math.abs(x).toFixed(n);
const delta=x=>(x>0?'+':'')+format(x);
const fmt=new Intl.NumberFormat('en-GB',{maximumFractionDigits:0});
const count=x=>fmt.format(x);
const selected=m=>groups.filter((g,i)=>m&(1<<i));
const names=m=>m===255?'All eight groups':selected(m).map(g=>g[0]).join(', ')||'No controls';
let mask=1,radius=0,weight=0,se=0,reference=null;
const distance=()=>count(metadata.radii[radius])+' m';
const cellInfo=k=>metadata.cells[104*radius+k];
const buttons=Array.from(document.querySelectorAll('.toggle button'));
$('checks').innerHTML=groups.map(([name,symbol,detail],i)=>
  '<label title="'+detail+'"><input type="checkbox" value="'+(1<<i)+'">'+name+' <span aria-hidden="true">'+symbol+'</span></label>').join('');
const boxes=Array.from($('checks').querySelectorAll('input'));
$('terms').innerHTML=groups.map(([name,symbol,detail])=>'<dt>'+name+' ('+symbol+')</dt><dd>'+detail+'</dd>').join('');
const cells=[];
const matches=new Map();
for(const [panel,id] of ['sales','rentals'].entries()){
 const table=$(id);
 const header=table.createTHead().insertRow();
 header.innerHTML=['Time controls',...loc].map(t=>'<th scope="col">'+t+'</th>').join('');
 const body=table.createTBody();
 times.forEach((time,t)=>{
   const tr=body.insertRow();
   if([1,3,8,14].includes(t))tr.className='sep';
   tr.innerHTML='<th scope="row">'+time.replace(' + ',' +<br>')+'</th>';
   loc.forEach((location,l)=>{
     const td=tr.insertCell();
     const c=metadata.cells.find(x=>x.radius===metadata.radii[0]&&x.market===metadata.markets[panel]&&x.ti===t+1&&x.li===l+1);
     if(!c){td.textContent='—';td.className='na';return}
     const k=panel*52+c.cell-1;
     td.className='k';td.tabIndex=0;
     td.innerHTML='<span class="n"></span><span class="c"></span><span class="s"></span><span class="v"></span><span class="delta"></span>';
     const item={td,k,loc:l+1,time:t+1,nodes:[...td.children]};
     td.dataset.index=k;
     cells.push(item);matches.set(k,item);
     td.addEventListener('mouseenter',()=>show(item));
     td.addEventListener('mouseleave',hide);
     td.addEventListener('focus',()=>show(item));
     td.addEventListener('blur',hide);
     td.addEventListener('click',()=>show(item));
   });
 });
}
if(cells.length!==104||matches.size!==104)throw Error('Invalid fixed-effect layout');
function row(k,m=mask){
 const i=((radius*3+weight)*256+m)*104+k;
 const value=j=>grid.getFloat64(64*i+8*j,true);
 return {b:value(0),s:value(1+se),variation:value(5),eff:value(6),mixed:value(7),
   top:grid.getUint32(64*metadata.n+4*i,true),stars:(bytes[68*metadata.n+i]>>(se*2))&3};
}
let active;
function hide(){
 if(!active)return;
 active.td.classList.remove('hl');
 active.td.removeAttribute('aria-describedby');
 matches.get((active.k+52)%104).td.classList.remove('hl');
 $('tip').hidden=true;active=null;
}
function show(item){
 hide();
 active=item;
 const {td,k}=item,c=cellInfo(k),r=row(k);
 td.classList.add('hl');matches.get((k+52)%104).td.classList.add('hl');
 const tip=$('tip');
 const values=[['Observations',count(c.n)],['Distinct properties',count(c.properties)],
  ['Effective properties',count(r.eff)],['Properties accounting for 80%',count(r.top)],
  ['Variation from mixed groups',(100*r.mixed).toFixed(1)+'%']];
 if(reference!==null)values.push(['Reference coefficient',format(row(k,reference).b,6)],['Change',delta(r.b-row(k,reference).b)]);
 tip.innerHTML='<strong>'+c.market+' · '+loc[item.loc-1]+' · '+times[item.time-1]+'</strong>'+values.map(([a,b])=>'<div><span>'+a+'</span><span>'+b+'</span></div>').join('');
 tip.hidden=false;
 td.setAttribute('aria-describedby','tip');
 const box=td.getBoundingClientRect();
 const left=Math.max(8,Math.min(innerWidth-tip.offsetWidth-8,box.x+box.width/2-tip.offsetWidth/2));
 let top=box.bottom+7;
 if(top+tip.offsetHeight>innerHeight-8)top=box.top-tip.offsetHeight-7;
 tip.style.left=left+'px';tip.style.top=Math.max(5,top)+'px';
}
function equation(){
 const terms=['<span class="op">log</span> p<sub>it</sub> = α',
   'β <span class="over">S</span><sup>'+metadata.radii[radius]+(weight?', w':'')+'</sup><sub>it</sub>'];
 for(const [name,symbol] of selected(mask)){
   terms.push('<span class="var" title="'+name+'"><b>'+symbol+'</b><sub>i</sub>′γ<sub>'+symbol+'</sub></span>');
 }
 terms.push('λ<sub>ℓ(i)</sub>','f(t)','g<sub>d(i)</sub>(t)','ε<sub>it</sub>');
 $('equation').innerHTML=terms.join(' + ');
 $('measure').innerHTML=distance()+' · '+measures[weight][1];
}
function render(){
 hide();
 buttons.forEach(b=>{
   const on=b.hasAttribute('data-radius')?Number(b.dataset.radius)===metadata.radii[radius]:
     b.hasAttribute('data-se')?Number(b.dataset.se)===se:Number(b.dataset.weight)===weight;
   b.classList.toggle('on',on);b.setAttribute('aria-pressed',String(on));
 });
 boxes.forEach(b=>b.checked=Boolean(mask&Number(b.value)));
 $('selected').textContent=selected(mask).length+' of 8';
 $('distance').textContent=distance();
 $('sample').innerHTML='<b>'+count(cellInfo(0).n)+'</b> sales · <b>'+count(cellInfo(52).n)+'</b> listings before fixed-effect exclusions';
 const slideView=radius===0&&weight===0&&mask<=1;
 $('key').hidden=!slideView;
 const pinned=reference!==null;
 for(const id of ['restore','remove','deltaKey'])$(id).hidden=!pinned;
 $('save').textContent=pinned?'Replace reference':'Save reference';
 $('reference').textContent=pinned?'Reference · '+names(reference)+' · '+distance()+' · '+measures[weight][0]:'Save a control selection to see how each coefficient changes.';
 equation();
 for(const {td,k,time,loc:l,nodes} of cells){
   const c=cellInfo(k);
   const r=row(k),[number,coef,err,share,change]=nodes;
   const spec=slideView?slides.findIndex(([m,x,t])=>m===mask&&x===l&&t===time):-1;
   td.classList.toggle('head',spec>=0);
   number.textContent=spec<0?'':'('+(spec+1+(k>=52?6:0))+')';
   coef.textContent=format(r.b)+'*'.repeat(r.stars);
   err.textContent='('+format(r.s)+')';
   share.textContent='['+(100*r.variation).toFixed(2)+'%]';
   change.hidden=!pinned;
   change.textContent=pinned?'Δ '+delta(r.b-row(k,reference).b):'';
   td.setAttribute('aria-label',[c.market,times[time-1],loc[l-1],coef.textContent,err.textContent,share.textContent,change.textContent].join(' '));
 }
}
$('checks').addEventListener('change',()=>{
 mask=boxes.reduce((m,b)=>b.checked?m|Number(b.value):m,0);
 render();
});
for(const b of buttons)b.onclick=()=>{
 if(b.hasAttribute('data-radius'))radius=metadata.radii.indexOf(Number(b.dataset.radius));
 else if(b.hasAttribute('data-se'))se=Number(b.dataset.se);else weight=Number(b.dataset.weight);
 render();
};
$('all').onclick=()=>{mask=255;render()};
$('clear').onclick=()=>{mask=0;render()};
$('reset').onclick=()=>{mask=1;radius=0;se=0;weight=0;reference=null;render()};
$('save').onclick=()=>{reference=mask;render()};
$('remove').onclick=()=>{reference=null;render()};
$('restore').onclick=()=>{mask=reference;render()};
document.addEventListener('keydown',e=>{if(e.key==='Escape')hide()});
document.addEventListener('pointerdown',e=>{if(!e.target.closest('td.k'))hide()});
window.addEventListener('scroll',hide,true);
window.addEventListener('resize',hide);
new ResizeObserver(()=>document.documentElement.style.setProperty('--offset',$('settings').offsetHeight+'px')).observe($('settings'));
render();
