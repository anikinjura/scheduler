const {chromium}=require('playwright'),assert=require('node:assert/strict')
const ext=require('node:path').join(__dirname,'shift')
;(async()=>{
 const ctx=await chromium.launchPersistentContext('',{channel:'chromium',headless:true,args:['--disable-extensions-except='+ext,'--load-extension='+ext]})
 try{
 const w=ctx.serviceWorkers()[0]||await ctx.waitForEvent('serviceworker',{timeout:5000})
 const initial=await w.evaluate(async()=>{
   const state=await chrome.storage.local.get(["edge-native-test-enabled","edge-native-price-test-enabled"])
   return {build:chrome.runtime.getManifest().version, native:state["edge-native-test-enabled"]===true,
     prices:state["edge-native-price-test-enabled"]===true,
     permission:await chrome.permissions.contains({permissions:["nativeMessaging"]})}
 })
 assert.equal(initial.native,false)
 assert.equal(initial.prices,false)
 assert.equal(initial.permission,false)
 const read=()=>w.evaluate(async()=>Object.values(await chrome.storage.local.get(null)).filter(x=>x.tab))
 await ctx.route('**/*',r=>r.request().isNavigationRequest()?r.fulfill({contentType:'text/html',body:'<body>OK</body>'}):
   r.fulfill({json:{items:[{postingId:1234567,priceInCurrency:209.61,privateKey:'privateValue'}],customer:{amount:999},paymentAmount:811}}))
 const pages=[await ctx.newPage(),await ctx.newPage()]
 for(const [i,p] of pages.entries()){
   await p.goto('https://turbo-pvz.ozon.ru/'+(i?'returns-from-customer':'orders'))
   await p.locator('[role=status]').waitFor({timeout:3000})
   assert.equal(await p.evaluate(async()=>{
     await fetch('/api2/auth/login')
     await fetch('/api2/other/1234567?privateKey=privateValue',{method:'POST'}).then(r=>r.json())
     return new Promise(resolve=>{
       const x=new XMLHttpRequest()
       x.open('GET','/api2/returns/detail')
       x.onload=()=>resolve(JSON.parse(x.responseText).items[0].priceInCurrency)
       x.send()
     })
   }),209.61)
 }
 await pages[0].waitForTimeout(600)
 const events=await read()
 const schemas=events.filter(e=>e.kind==='schema')
 assert.ok(schemas.every(e=>e._captureBuild===initial.build),'diagnostic journal provenance')
 assert.equal(schemas.length,4)
 assert.equal(new Set(schemas.map(e=>e.tab)).size,2)
 for(const e of schemas) assert.deepEqual(e.fields,['items','paymentAmount','postingId','priceInCurrency'])
 for (const e of schemas) {
   assert.ok(e.paths.includes('$.items[].priceInCurrency number'))
   assert.ok(e.paths.includes('$.items[].postingId number'))
   assert.ok(e.paths.includes('$.paymentAmount number'))
   assert.ok(!e.paths.some(p=>p.includes('customer') || p.includes('privateKey')))
 }
 assert.equal(events.filter(e=>e.kind==='http').length,4)
 assert.doesNotMatch(JSON.stringify(events),/privateKey|privateValue|209\.61|1234567|login/)
 await w.evaluate(()=>chrome.storage.local.set({paused:true}))
 await pages[0].waitForTimeout(200)
 await pages[0].evaluate(()=>fetch('/api2/order/info').then(r=>r.json()))
 await pages[0].waitForTimeout(200)
 assert.equal((await read()).filter(e=>e.kind==='schema').length,4)
 console.log('Browser smoke OK')
 }finally{await ctx.close()}
})()
