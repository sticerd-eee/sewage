const fs=require('node:fs');
const {chromium}=require(process.env.PLAYWRIGHT_MODULE||process.env.HOME+'/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/node_modules/playwright');
const {pathToFileURL}=require('node:url');
const assert=require('node:assert/strict');
const root=__dirname;
fs.mkdirSync(root+'/cache',{recursive:true});
(async()=>{
 const options={};
 if(process.platform==='darwin')options.executablePath=process.env.CHROMIUM||process.env.HOME+'/Library/Caches/ms-playwright/chromium_headless_shell-1259/chrome-headless-shell-mac-arm64/chrome-headless-shell';
 const browser=await chromium.launch(options);
 try{
 const p=await browser.newPage({viewport:{width:1360,height:950},offline:true});
 const issues=[];
 p.on('pageerror',e=>issues.push(e.message));
 p.on('request',req=>{if(!req.url().startsWith('file:'))issues.push(req.url())});
 await p.goto(pathToFileURL(root+'.html').href);
 assert.deepEqual(issues,[]);
 await p.screenshot({path:root+'/cache/desktop.png'});
 assert.equal(await p.locator('td.k').count(),104);
 assert.equal(await p.locator('td.na').count(),16);
 assert.equal(await p.locator('td.head').count(),10);
 assert.equal(await p.locator('.checks input:checked').count(),1);
 assert.equal(await p.locator('[data-index="48"] .c').innerText(),'−0.0004');
 await p.locator('td.k').first().hover();
 assert.match(await p.locator('#tip').innerText(),/162,729/);
 assert.equal(await p.locator('td.hl').count(),2);
 await p.keyboard.press('Escape');
 assert.equal(await p.locator('#tip').isVisible(),false);
 await p.click('#save');await p.click('#all');
 assert.equal(await p.locator('[data-index="48"] .delta').innerText(),'Δ +0.0022');
 await p.screenshot({path:root+'/cache/selected.png'});
 await p.click('#restore');
 assert.equal(await p.locator('.checks input:checked').count(),1);
 await p.click('#clear');await p.click('#save');
 assert.equal(await p.locator('.checks input:checked').count(),0);
 assert.equal(await p.locator('td.head').count(),2);
 await p.click('#remove');
 assert.equal(await p.locator('#restore').isVisible(),false);
 await p.click('#reset');
 // Traverse masks in Gray code, with an independent binary decoder on the Node side.
 const raw=fs.readFileSync(root+'/results/grid.bin');
 const N=239616;
 const num=x=>(x<0?'−':'')+Math.abs(x).toFixed(4);
 const radii=[250,500,1000];
 const samples=[['162,729','46,385'],['510,992','135,140'],['1,084,586','269,635']];
 const metadata=JSON.parse(fs.readFileSync(root+'/results/metadata.json'));
 await p.click('#save');
 for(const [r,meters] of radii.entries()){
   await p.click('[data-radius="'+meters+'"]');
   const label=meters.toLocaleString('en-GB')+' m';
   assert.equal(await p.locator('#distance').textContent(),label);
   assert.equal(await p.locator('#equation sup').first().textContent(),String(meters));
   assert.deepEqual(await p.locator('#sample b').allTextContents(),samples[r]);
   assert.equal(await p.locator('td.head').count(),r===0?10:0);
   assert.equal(await p.locator('#key').isVisible(),r===0);
   assert((await p.locator('#reference').textContent()).includes(label));
   await p.click('#all');
   if(r===2)await p.screenshot({path:root+'/cache/1000.png'});
   for(const k of [0,48,52,103]){
     const cell=p.locator('[data-index="'+k+'"]');
     const index=r*79872+k;
     const diff=raw.readDoubleLE(64*(index+255*104))-raw.readDoubleLE(64*(index+104));
     assert.equal(await cell.locator('.delta').textContent(),'Δ '+(diff>0?'+':'')+num(diff));
     await p.mouse.move(2,2);
     await cell.focus();
     const values=await p.locator('#tip div span:last-child').allTextContents();
     const info=metadata.cells[r*104+k];
     assert.deepEqual(values.slice(0,2),[info.n,info.properties].map(x=>x.toLocaleString('en-GB')));
   }
   await p.click('#restore');
 }
 await p.click('#reset');
 assert.equal(await p.locator('[data-radius].on').textContent(),'250 m');
 assert.equal(await p.locator('#restore').isVisible(),false);
 let tested=0;
 for(const [r,meters] of radii.entries())for(let w=0;w<3;w++)for(let seIndex=0;seIndex<4;seIndex++){
   await p.click('[data-radius="'+meters+'"]');
   await p.click('[data-weight="'+w+'"]');
   await p.click('[data-se="'+seIndex+'"]');
   await p.click('#clear');await p.click('#save');
   for(let first=0;first<256;first+=32){
    const snapshots=await p.evaluate(([first,se])=>{
     const entries=Array.from(document.querySelectorAll('td.k')).sort((a,b)=>a.dataset.index-b.dataset.index);
     const controls=Array.from(document.querySelectorAll('.checks input'));
     const results=[];
     for(let j=first;j<first+32;j++){
       if(j)controls[Math.log2(j&-j)].click();
       const m=controls.reduce((acc,b,i)=>acc+(b.checked?2**i:0),0);
       if(m!==(j^(j>>1)))throw Error('Control mask '+j);
       if(document.querySelectorAll('#equation .var').length!==controls.filter(b=>b.checked).length)throw Error('Equation');
       const values=entries.map(td=>Array.from(td.children).slice(1).map(s=>s.textContent));
       results.push({m,se,values});
     }
     return results;
    },[first,seIndex]);
    for(const {m,se,values} of snapshots)for(const [k,v] of values.entries()){
      const base=r*79872+w*256*104+k;
      const ix=base+m*104;
      const val=j=>raw.readDoubleLE(64*ix+8*j);
      const b=val(0),diff=b-raw.readDoubleLE(64*base);
      const stars=(raw[68*N+ix]>>(2*se))&3;
      assert.deepEqual(v,[num(b)+'*'.repeat(stars),'('+num(val(1+se))+')','['+(100*val(5)).toFixed(2)+'%]','Δ '+(diff>0?'+':'')+num(diff)]);
      tested++;
    }
   }
 }
 assert.equal(tested,N*4);
 await p.click('#reset');
 await p.locator('td.k').first().focus();
 assert(await p.locator('#tip').isVisible());
 await p.keyboard.press('Escape');
 for(const width of [1240,1060,1001,850,390]){
  await p.setViewportSize({width,height:844});
  await p.click('[data-radius="1000"]');
  await p.click('#all');await p.click('#save');await p.click('[data-weight="2"]');
  const layout=await p.evaluate(()=>({overflow:document.documentElement.scrollWidth>innerWidth,
   clips:Array.from(document.querySelectorAll('td.k span:not(.n)')).filter(el=>el.scrollWidth>el.clientWidth+1).length}));
  console.log(width,layout);
  assert(!layout.overflow && !layout.clips);
  if(width===390)await p.screenshot({path:root+'/cache/mobile.png'});
  await p.click('#reset');
 }
 assert.deepEqual(issues,[]);
 console.log('Offline checks passed for',tested,'coefficient, SE, stars, variation and change combinations.');
 }finally{await browser.close()}
})().catch(err=>{console.error(err);process.exit(1)});
