/* Optional real browser regression. Inputs are clean 0.10.1 and 0.11.0
 * shift directories, optionally 0.11.1. The current directory supplies 0.11.2.
 * Disposable profile, synthetic offline routes; never use an operator profile. */
const assert = require('node:assert/strict')
const fs = require('node:fs')
const os = require('node:os')
const path = require('node:path')
const { chromium } = require('playwright')
const [old, intermediate, firstFix] = process.argv.slice(2)
if (!old || !intermediate) throw Error('Usage: node test-upgrade-browser.cjs <0.10.1 shift> <0.11.0 shift> [0.11.1 shift]')
const versions = [old,intermediate,...(firstFix?[firstFix]:[]),path.join(__dirname,'shift')].map(dir=>path.resolve(dir))
const builds=versions.map(dir=>JSON.parse(fs.readFileSync(path.join(dir,'manifest.json'))).version)
assert.deepEqual(builds,['0.10.1','0.11.0',...(firstFix?['0.11.1']:[]),'0.11.2'])
const root=fs.mkdtempSync(path.join(os.tmpdir(),'edge-issue4-'))
const profile=path.join(root,'profile'),ext=path.join(root,'shift'),downloads=path.join(root,'downloads')
fs.mkdirSync(path.join(profile,'Default'),{recursive:true});fs.mkdirSync(downloads)
fs.writeFileSync(path.join(profile,'Default','Preferences'),JSON.stringify({
  download:{default_directory:downloads,prompt_for_download:false,directory_upgrade:true},
  extensions:{ui:{developer_mode:true}}
}))
let ctx,extensionId
const pause=ms=>new Promise(resolve=>setTimeout(resolve,ms))
async function probe(w) {
  return w.evaluate(()=>({manifest:chrome.runtime.getManifest().version,
    loaded:typeof loadedExtensionBuild==='undefined'?null:loadedExtensionBuild,
    serializer:typeof shiftExportDocument==='function',
    daily:typeof dailyExportProtocol==='undefined'?null:dailyExportProtocol,
    snapshot:typeof snapshotJournalProtocol==='undefined'?null:snapshotJournalProtocol,
    report:typeof runtimeBuildReport==='function'?runtimeBuildReport():null}))
}
function aligned(info,build) {
  if(!info || info.manifest!==build)return false
  if(build==='0.10.1')return !info.serializer
  if(build==='0.11.0')return info.serializer&&info.loaded===null
  return info.loaded===build&&info.serializer&&info.daily===(build==='0.11.2'?3:2)&&info.snapshot===2&&
    info.report?.loaded===build&&info.report.manifest===build&&info.report.dailyProtocol===info.daily&&info.report.snapshotProtocol===2
}
async function findWorker(build,requireAligned=false,excluded=new Set()) {
  for(let i=0;i<100;i++){
    const workers=ctx.serviceWorkers().filter(w=>(!extensionId||new URL(w.url()).hostname===extensionId)&&!excluded.has(w))
    for(const w of workers){
      const report=await probe(w).catch(()=>null)
      if(report&&(!requireAligned||aligned(report,build)))return w
    }
    await pause(100)
  }
  throw Error('Expected extension worker not available/aligned: '+build)
}
async function start(dir,build) {
  fs.cpSync(dir,ext,{recursive:true,force:true})
  ctx=await chromium.launchPersistentContext(profile,{channel:process.env.EDGE_TEST_CHANNEL||'chromium',headless:true,
    ...(process.env.EDGE_TEST_EXECUTABLE?{executablePath:process.env.EDGE_TEST_EXECUTABLE}:{}),
    downloadsPath:downloads,acceptDownloads:true,args:['--disable-extensions-except='+ext,'--load-extension='+ext]})
  const worker=await findWorker(build)
  const id=new URL(worker.url()).hostname
  if(extensionId)assert.equal(id,extensionId);else extensionId=id
  return worker
}
async function popupCheck(build,info,strict=false) {
  const popup=await ctx.newPage()
  try {
    await popup.goto('chrome-extension://'+extensionId+'/popup.html')
    const label=popup.locator('#build')
    // 0.10.1/0.11.0 did not yet implement the worker handshake warning.
    if(build==='0.10.1'||build==='0.11.0')return
    await label.filter({hasText:'Сборка расширения:'}).waitFor()
    const popupGeneration=await popup.evaluate(()=>({
      loaded:typeof loadedExtensionBuild==='undefined'?null:loadedExtensionBuild,
      handshake:typeof compatibleRuntimeBuild==='function'
    }))
    const mismatch=!aligned(info,build)||popupGeneration.loaded!==build
    if(strict)assert.ok(!mismatch&&popupGeneration.handshake,'popup aligned after Reload')
    if(!popupGeneration.handshake){
      assert.ok(mismatch,'legacy popup detected by generation probe')
      console.log('Legacy popup without handshake; mismatch detected by worker/popup generation probe')
      return
    }
    const warning=await label.textContent()
    if(mismatch)assert.match(warning,/перезагрузите/,'pre-Reload mixed runtime must be detected')
    else assert.doesNotMatch(warning,/перезагрузите/)
    console.log('Popup build indicator:',warning)
  } finally {await popup.close()}
}
async function reload(build) {
  const ui=await ctx.newPage()
  try {
    await ui.goto('chrome://extensions/')
    // Only the card whose ID was confirmed from this disposable profile.
    const card=ui.locator('extensions-item#'+extensionId)
    await card.waitFor()
    const button=card.locator('#dev-reload-button')
    if(!await button.isVisible())await ui.locator('extensions-manager #devMode').click()
    await button.waitFor({state:'visible'})
    const previous=new Set(ctx.serviceWorkers())
    await button.click()
    return await findWorker(build,true,previous)
  } finally {await ui.close()}
}
async function record(worker,price) {
  let requests=0
  const handler=route=>{
    const url=new URL(route.request().url())
    if(url.protocol==='chrome-extension:')return route.continue()
    if(url.origin!=='https://turbo-pvz.ozon.ru')return route.abort()
    if(route.request().isNavigationRequest())return route.fulfill({contentType:'text/html',body:'<body>OK</body>'})
    requests++
    return route.fulfill({json:{postings:[{id:12345,price,currencyCode:'RUB'}]}})
  }
  await ctx.route('**/*',handler)
  const p=await ctx.newPage()
  try {
    await p.goto('https://turbo-pvz.ozon.ru/orders')
    await p.locator('[role=status]').waitFor()
    await p.evaluate(()=>fetch('/api2/giveout/read').then(r=>r.json()))
    for(let i=0;i<40;i++){
      if(await worker.evaluate(async target=>Object.values(await chrome.storage.local.get(null)).some(r=>r.kind==='snapshot'&&r.snapshot.price===target),price))break
      await p.waitForTimeout(100)
    }
    assert.equal(requests,1,'no extra marketplace requests')
  } finally {await p.close();await ctx.unroute('**/*',handler)}
}
async function journal(w){return w.evaluate(async()=>Object.fromEntries(Object.entries(await chrome.storage.local.get(null)).filter(([k])=>k.startsWith('event-'))))}
async function exports(w,build,expectedSnapshots,rows) {
  const page=await ctx.newPage()
  try {
    await page.goto('chrome-extension://'+extensionId+'/popup.html')
    const label=page.locator('#build').filter({hasText:build})
    await label.waitFor();assert.doesNotMatch(await label.textContent(),/перезагрузите/)
    const pending=page.waitForEvent('download');await page.locator('#save').click();const download=await pending
    const file=path.join(root,'manual.json');await download.saveAs(file)
    const output=JSON.parse(fs.readFileSync(file));assert.equal(output.exporterBuild,build);assert.ok(output.events.every(r=>!('_captureBuild' in r)))
    assert.equal(output.events.filter(r=>r.kind==='snapshot').length,expectedSnapshots)
    // Run the same daily export path with a clock beyond the last observed day.
    // Select the exact download ID from its durable marker, not its filename:
    // Playwright may store the completed download under a UUID.
    rows=await journal(w)
    const last=Object.values(rows).filter(r=>r.kind==='snapshot').sort((a,b)=>a.at.localeCompare(b.at)).at(-1)
    const day=new Date(Date.parse(last.at)+10800000).toISOString().slice(0,10),key='export-'+day
    const count=Object.values(rows).filter(r=>new Date(Date.parse(r.at)+10800000).toISOString().slice(0,10)===day).length
    await w.evaluate(async day=>{enqueue(()=>exportDays(Date.parse(day+'T18:16:00Z')+86400000));await queue},day)
    let item
    for(let j=0;j<100;j++){
      item=await w.evaluate(async({key,build,count})=>{
        const state=(await chrome.storage.local.get(key))[key]
        if(!Number.isInteger(state?.id)||state.exporterBuild!==build||state.count!==count)return null
        const [file]=await chrome.downloads.search({id:state.id})
        return file?.state==='complete'&&file.exists?file:null
      },{key,build,count})
      if(item&&fs.existsSync(item.filename))break
      await page.waitForTimeout(100)
    }
    assert.ok(item&&fs.existsSync(item.filename),'daily marker download completed')
    const absolute=fs.realpathSync(item.filename),relative=path.relative(fs.realpathSync(downloads),absolute)
    assert.ok(relative&&!path.isAbsolute(relative)&&relative.split(path.sep)[0]!=='..','isolated download path')
    const daily=JSON.parse(fs.readFileSync(absolute));assert.equal(daily.day,day);assert.equal(daily.exporterBuild,build)
    assert.equal(daily.events.length,daily.eventBuilds.length);assert.equal(daily.events.length,count)
    assert.ok(daily.events.every(r=>!('_captureBuild' in r)))
  } finally {await page.close()}
}
;(async()=>{
  let retained={}
  for(let i=0;i<versions.length;i++){
    let w=await start(versions[i],builds[i]);const beforeReload=await probe(w)
    console.log('After copy and full restart, before explicit Reload:',beforeReload)
    if(i>0){
      await popupCheck(builds[i],beforeReload)
      if(aligned(beforeReload,builds[i]))console.log('Mixed runtime not observed on this run')
      else console.log('Mixed runtime detected before Reload')
      w=await reload(builds[i])
    }
    assert.ok(aligned(await probe(w),builds[i]),'loaded generation aligned after explicit Reload')
    await popupCheck(builds[i],await probe(w),true)
    const before=await journal(w)
    for(const [key,row] of Object.entries(retained))assert.deepEqual(before[key],row,'old journal retained')
    await record(w,10+i)
    const rows=await journal(w),snapshots=Object.values(rows).filter(r=>r.kind==='snapshot')
    assert.equal(snapshots.length,i+1)
    assert.equal(snapshots.find(r=>r.snapshot.price===10+i)._captureBuild,i===0?undefined:builds[i])
    const recent=Object.entries(rows).filter(([k])=>!Object.hasOwn(before,k)).map(([,row])=>row)
    if(i>0)assert.ok(recent.every(r=>r._captureBuild===builds[i]),'new rows stamped')
    retained=rows
    if(i===versions.length-1)await exports(w,builds[i],versions.length,rows)
    else {
      // Reproduce the original unpacked-update sequence: first replace files
      // while the old worker is live, then fully close and relaunch the same
      // profile, inspect the runtime, and explicitly Reload on the next pass.
      fs.cpSync(versions[i+1],ext,{recursive:true,force:true})
      console.log('After in-place copy while old worker is live:',await probe(w).catch(()=>null))
    }
    await ctx.close();ctx=null
  }
  const w=await start(versions.at(-1),builds.at(-1));assert.ok(aligned(await probe(w),builds.at(-1)))
  const restored=await journal(w);for(const [key,row] of Object.entries(retained))assert.deepEqual(restored[key],row)
  console.log('Real browser upgrade/explicit Reload/restart plus manual and daily export PASS')
})().catch(err=>{console.error(err);process.exitCode=1}).finally(async()=>{if(ctx)await ctx.close();fs.rmSync(root,{recursive:true,force:true})})
