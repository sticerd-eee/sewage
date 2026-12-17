const {chromium}=require(process.env.HOME+'/.cache/codex-runtimes/codex-primary-runtime/dependencies/node/node_modules/playwright')
const {pathToFileURL}=require('url')
const assert=require('node:assert')
require('node:fs').mkdirSync(__dirname+'/cache',{recursive:true})
;(async()=>{
 const b=await chromium.launch({executablePath:process.env.HOME+'/Library/Caches/ms-playwright/chromium_headless_shell-1259/chrome-headless-shell-mac-arm64/chrome-headless-shell'})
 try{
  const p=await b.newPage({viewport:{width:1300,height:910}})
  const errors=[]
  p.on('pageerror',e=>errors.push(String(e)))
  p.on('request',req=>{if(!req.url().startsWith('file:'))errors.push('External request')})
  await p.goto(pathToFileURL(__dirname+'.html').href)
  assert.deepEqual(errors,[])
  await p.screenshot({path:__dirname+'/cache/report.png'})
  console.log(await p.locator('#intervals').innerText())
  const n=await p.evaluate(()=>{
   let runs=0
   function select(box,choices){
     const picks=[...document.querySelectorAll('#'+box+'Filters select')]
     for(let i=0;i<choices.length;i++)picks[i].value=choices[i]
     picks[0].dispatchEvent(new Event('change',{bubbles:true}))
     const t=picks[0].closest('section').textContent
     if(/NaN|undefined|Infinity|null/.test(t))throw Error('Missing '+box+choices)
     runs++
   }
   for(const m of ['Rentals','Sales']) {
    for(const r of ['250','500','1000'])for(const w of ['x','expw','idw','floor10','avg'])for(const s of ['1','2','3','4','5','6','7'])for(const a of ['eligible','shared'])for(const u of ['iqr','fixed','unit']){
     select('main',[m,r,w,s,a,u])
     if(document.querySelectorAll('#chart .track').length!=(a=='shared'?3:6))throw Error('stage count')
    }
    for(const w of ['x','expw']){
      select('coast',[m,w])
      for(const r of ['250','500']){
        select('stress',[m,r,w])
        select('factor',[m,r,w])
        select('factor',[m,r,'idw'])
      }
    }
    for(const sample of ['shared','eligible'])for(const check of ['full','winsor','pc','pc_common'])select('band',[m,sample,check])
   }
   return runs
  })
  console.log('Selector combinations',n,'Errors',errors.slice(0,3))
  assert.deepEqual(errors,[])
  const [file]=await Promise.all([p.waitForEvent('download'),p.locator('#exports button').first().click()])
  assert.equal(file.suggestedFilename(),'grid.csv')
  assert.equal(await file.failure(),null)
  await p.setViewportSize({width:375,height:815})
  await p.reload()
  await p.evaluate(()=>document.querySelectorAll('details').forEach(e=>e.open=true))
  assert(await p.evaluate(()=>document.documentElement.scrollWidth<=375))
  assert.deepEqual(errors,[])
  console.log('Mobile and download passed')
 }finally{await b.close()}
})().catch(err=>{console.error(err);process.exit(1)})
