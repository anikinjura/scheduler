const {chromium}=require('playwright'),assert=require('node:assert/strict')
const ext=require('node:path').join(__dirname,'shift')
const fs=require('node:fs'),os=require('node:os')
const profile=fs.mkdtempSync(require('node:path').join(os.tmpdir(),'pvz-snapshot-test-'))
;(async()=>{
 let ctx=await chromium.launchPersistentContext(profile,{channel:'chromium',headless:true,args:['--disable-extensions-except='+ext,'--load-extension='+ext]})
 try {
 const w=ctx.serviceWorkers()[0]||await ctx.waitForEvent('serviceworker',{timeout:5000})
 const read=()=>w.evaluate(async()=>Object.values(await chrome.storage.local.get(null)).filter(e=>e.kind==='snapshot'))
 const posting={id:551782744865000,orderId:123456,price:240,currencyCode:'RUB',customer:{phone:'private-phone'},name:'private-name',
   items:[{id:10,price:240,currencyCode:'RUB',exemplars:[{id:12,price:120,currencyCode:'RUB'},{id:11,price:120,currencyCode:'RUB'}]}]}
 let price=240, requests=0
 const handler=r=>{
   if(r.request().isNavigationRequest())return r.fulfill({contentType:'text/html',body:'<body>OK</body>'})
   requests++
   const path=new URL(r.request().url()).pathname
   if(path.endsWith('/full-info'))return r.fulfill({json:{article:{id:551782744865000,articleType:'ArticlePosting',priceInCurrency:240,currencyCode:'RUB',statusGroup:'Success',phone:'private-phone'}}})
   return r.fulfill({status:path.endsWith('/fail')?500:200,json:{postings:[{...posting,price}],token:'private-token'}})
 }
 await ctx.route('**/*',handler)
 const pages=[await ctx.newPage(),await ctx.newPage()]
 for(const p of pages){
   await p.goto('https://turbo-pvz.ozon.ru/orders')
   await p.locator('[role=status]').waitFor()
 }
 await Promise.all(pages.map(p=>p.evaluate(()=>fetch('/api2/giveout/read').then(r=>r.json()))))
 await pages[0].waitForTimeout(500)
 assert.equal((await read()).length,1,'cross-tab duplicate')
 for(const p of pages) await p.evaluate(()=>new Promise(resolve=>{
   const x=new XMLHttpRequest();x.open('GET','/api2/giveout/read');x.onload=resolve;x.send()
 }))
 await pages[0].waitForTimeout(300)
 assert.equal((await read()).length,1,'XHR duplicate')
 price=241
 await pages[0].evaluate(()=>fetch('/api2/giveout/read').then(r=>r.json()))
 await pages[0].waitForTimeout(300)
 assert.equal((await read()).length,2,'changed price retained')
 price=999
 await pages[0].evaluate(()=>fetch('/api2/giveout/fail').then(r=>r.json()))
 await pages[0].waitForTimeout(300)
 assert.equal((await read()).length,2,'failed HTTP must not create snapshot')
 await pages[1].goto('https://turbo-pvz.ozon.ru/reports/giveout')
 await pages[1].locator('[role=status]').waitFor()
 await pages[1].evaluate(()=>fetch('/api2/giveout/read').then(r=>r.json()))
 await pages[1].waitForTimeout(300)
 assert.equal((await read()).length,2,'orders structures outside orders page excluded')
 await pages[1].evaluate(()=>fetch('/api2/article-tracking/Entity/full-info').then(r=>r.json()))
 await pages[1].waitForTimeout(300)
 const events=await read()
 assert.equal(events.length,3)
 assert.ok(events.every(e=>e.accounting==='unconfirmed'))
 assert.ok(events.every(e=>e.snapshot.postingId==='551782744865000'))
 assert.doesNotMatch(JSON.stringify(events),/private-phone|private-name|private-token|paymentAmount/)
 assert.equal(events[0].snapshot.items[0].exemplars.length,2)
 await w.evaluate(()=>chrome.storage.local.set({paused:true}))
 await pages[0].waitForTimeout(200)
 await pages[0].evaluate(()=>fetch('/api2/giveout/read').then(r=>r.json()))
 await pages[0].waitForTimeout(200)
 assert.equal((await read()).length,3,'pause')
 assert.equal(requests,9,'no autonomous API requests')
 await w.evaluate(()=>chrome.storage.local.set({paused:false}))
 await ctx.close()
 ctx=await chromium.launchPersistentContext(profile,{channel:'chromium',headless:true,args:['--disable-extensions-except='+ext,'--load-extension='+ext]})
 await ctx.route('**/*',handler)
 const w2=ctx.serviceWorkers()[0]||await ctx.waitForEvent('serviceworker',{timeout:5000})
 const p2=await ctx.newPage()
 await p2.goto('https://turbo-pvz.ozon.ru/orders')
 await p2.locator('[role=status]').waitFor()
 price=240
 await p2.evaluate(()=>fetch('/api2/giveout/read').then(r=>r.json()))
 await p2.waitForTimeout(300)
 assert.equal(await w2.evaluate(async()=>Object.values(await chrome.storage.local.get(null)).filter(e=>e.kind==='snapshot').length),3,'dedup survives browser restart')
 console.log('Snapshot browser checks OK: cross-tab and XHR dedup, changed prices, HTTP errors, page scope, privacy, pause')
 } finally {await ctx.close();fs.rmSync(profile,{recursive:true,force:true})}
})().catch(e=>{console.error(e);process.exitCode=1})
