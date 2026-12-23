/* Optional real browser regression. Inputs are clean 0.10.1 and 0.11.0
 * shift directories. The current directory supplies 0.11.1. A disposable
 * profile and synthetic offline routes only; never use an operator profile. */
const assert = require('node:assert/strict')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { chromium } = require('playwright')
const [old, intermediate] = process.argv.slice(2)
if (!old || !intermediate) throw Error('Usage: node test-upgrade-browser.cjs <0.10.1 shift> <0.11.0 shift>')
const versions = [old, intermediate, path.join(__dirname,'shift')].map(dir => path.resolve(dir))
const builds = versions.map(dir => JSON.parse(fs.readFileSync(path.join(dir,'manifest.json'))).version)
assert.deepEqual(builds, ['0.10.1','0.11.0','0.11.1'])
const root = fs.mkdtempSync(path.join(os.tmpdir(),'edge-issue4-'))
const profile=path.join(root,'profile'), ext=path.join(root,'shift'), downloads=path.join(root,'downloads')
fs.mkdirSync(path.join(profile,'Default'),{recursive:true});fs.mkdirSync(downloads)
fs.writeFileSync(path.join(profile,'Default','Preferences'),JSON.stringify({download:{default_directory:downloads,prompt_for_download:false,directory_upgrade:true}}))
let ctx, extensionId
async function start(dir) {
  // Preserve the extension path and the profile across full shutdowns.
  fs.cpSync(dir,ext,{recursive:true,force:true})
  ctx=await chromium.launchPersistentContext(profile,{channel:process.env.EDGE_TEST_CHANNEL||'chromium',headless:true,
    ...(process.env.EDGE_TEST_EXECUTABLE?{executablePath:process.env.EDGE_TEST_EXECUTABLE}:{}),
    downloadsPath:downloads,acceptDownloads:true,args:['--disable-extensions-except='+ext,'--load-extension='+ext]})
  const worker=ctx.serviceWorkers()[0]||await ctx.waitForEvent('serviceworker',{timeout:10000})
  const id=new URL(worker.url()).hostname
  if(extensionId) assert.equal(id,extensionId);else extensionId=id
  return worker
}
async function record(worker,price) {
  let requests=0
  await ctx.route('**/*',route=>{
    const url=new URL(route.request().url())
    if(url.protocol==='chrome-extension:')return route.continue()
    if(url.origin!=='https://turbo-pvz.ozon.ru') return route.abort()
    if(route.request().isNavigationRequest())return route.fulfill({contentType:'text/html',body:'<body>OK</body>'})
    requests++
    return route.fulfill({json:{postings:[{id:12345,price,currencyCode:'RUB'}]}})
  })
  const p=await ctx.newPage();await p.goto('https://turbo-pvz.ozon.ru/orders')
  await p.locator('[role=status]').waitFor()
  await p.evaluate(()=>fetch('/api2/giveout/read').then(r=>r.json()))
  for(let i=0;i<30;i++){
    if(await worker.evaluate(async target=>Object.values(await chrome.storage.local.get(null)).some(r=>r.kind==='snapshot'&&r.snapshot.price===target),price))break
    await p.waitForTimeout(100)
  }
  assert.equal(requests,1,'no extra marketplace requests')
  await p.close()
}
async function journal(w){return w.evaluate(async()=>Object.fromEntries(Object.entries(await chrome.storage.local.get(null)).filter(([k])=>k.startsWith('event-'))))}
;(async()=>{
  let retained={}
  for(let i=0;i<versions.length;i++){
    let w=await start(versions[i]);assert.equal(await w.evaluate(()=>chrome.runtime.getManifest().version),builds[i])
    const before=await journal(w)
    for(const [key,row] of Object.entries(retained))assert.deepEqual(before[key],row,'old journal retained')
    await record(w,10+i)
    const rows=await journal(w), snapshots=Object.values(rows).filter(r=>r.kind==='snapshot')
    assert.equal(snapshots.length,i+1)
    assert.equal(snapshots.find(r=>r.snapshot.price===10+i)._captureBuild,i===0?undefined:builds[i])
    const recent=Object.entries(rows).filter(([k])=>!Object.hasOwn(before,k)).map(([,row])=>row)
    if(i>0)assert.ok(recent.every(r=>r._captureBuild===builds[i]),'new rows stamped')
    retained=rows
    if(i===2){
      const page=await ctx.newPage();await page.goto('chrome-extension://'+extensionId+'/popup.html')
      await page.locator('#build').filter({hasText:builds[i]}).waitFor()
      assert.doesNotMatch(await page.locator('#build').textContent(),/перезагрузите/)
      const pending=page.waitForEvent('download');await page.locator('#save').click();const download=await pending
      const file=path.join(root,'manual.json');await download.saveAs(file)
      const output=JSON.parse(fs.readFileSync(file));assert.equal(output.exporterBuild,builds[i]);assert.ok(output.events.every(r=>!('_captureBuild' in r)))
      assert.equal(output.events.filter(r=>r.kind==='snapshot').length,3)
      // Invoke the same daily export path with a clock beyond the observed day.
      // chrome.downloads owns the actual file; the isolated profile owns the path.
      await w.evaluate(()=>exportDays(Date.now()+86400000))
      let item
      for(let j=0;j<50;j++){
        item=await w.evaluate(async()=> (await chrome.downloads.search({query:['pvz-shift-']})).filter(o=>o.state==='complete'&&o.filename.endsWith('.json')).sort((a,b)=>b.id-a.id)[0])
        if(item&&fs.existsSync(item.filename))break
        await page.waitForTimeout(100)
      }
      assert.ok(item&&fs.existsSync(item.filename),'daily file downloaded')
      assert.ok(path.resolve(item.filename).startsWith(path.resolve(downloads)+path.sep),'isolated download path')
      const daily=JSON.parse(fs.readFileSync(item.filename));assert.equal(daily.exporterBuild,builds[i]);assert.equal(daily.events.length,daily.eventBuilds.length);assert.ok(daily.events.every(r=>!('_captureBuild' in r)))
      await page.close()
    }
    if(i<versions.length-1){
      fs.cpSync(versions[i+1],ext,{recursive:true,force:true})
      // Probe actual running generation after in-place copy, without claiming
      // that the browser necessarily reloads assets in a particular order.
      const runtime=await w.evaluate(()=>({manifest:chrome.runtime.getManifest().version,
        stamped:typeof shiftExportDocument==='function',protocol:typeof dailyExportProtocol==='undefined'?null:dailyExportProtocol})).catch(()=>null)
      console.log('After in-place copy, before explicit restart',runtime)
    }
    await ctx.close();ctx=null
  }
  const w=await start(versions[2]);const restored=await journal(w);for(const [key,row] of Object.entries(retained))assert.deepEqual(restored[key],row)
  console.log('Real browser upgrade/restart plus manual and daily export PASS')
})().catch(err=>{console.error(err);process.exitCode=1}).finally(async()=>{if(ctx)await ctx.close();fs.rmSync(root,{recursive:true,force:true})})
