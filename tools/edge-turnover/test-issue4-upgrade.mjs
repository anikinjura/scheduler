/* Portable MV3 model: persisted browser journal, separate JS generations,
 * no marketplace, no host, no Windows claim. */
import assert from "node:assert/strict"
import {readFileSync} from "node:fs"
import vm from "node:vm"
import {webcrypto} from "node:crypto"
const source = name=>readFileSync(new URL("shift/"+name+".js",import.meta.url),"utf8")
const build=JSON.parse(readFileSync(new URL("shift/manifest.json",import.meta.url))).version
const t=Date.parse("2026-12-22T18:15:00Z"), at=new Date(t-60000).toISOString()
const day="2026-12-22", marker="export-"+day
const db={"event-legacy":{kind:"control",at,sequence:1},
  "event-v11":{kind:"control",at,sequence:2,_captureBuild:"0.11.0"},
  "event-old-snapshot":{kind:"snapshot",at,sequence:3,snapshot:{postingId:"123",price:15.01,currencyCode:"RUB"}},
  "event-old-batch":{kind:"snapshot-batch",at,sequence:4,detected:1,saved:1},
  [marker]:{id:10,hash:"previous",count:4,complete:true}}
const session={}
const files=[], actions=[]
const listeners={addListener(){}}
function storage(values){return {async get(){return structuredClone(values)},async set(updates){Object.assign(values,structuredClone(updates))},async remove(keys){for(const k of keys) delete values[k]}}}
const chrome={runtime:{getManifest:()=>({version:build}),onInstalled:listeners,onStartup:listeners},
  alarms:{onAlarm:listeners},storage:{local:storage(db),session:storage(session)},downloads:{
    async search(){return [{state:"complete",exists:true}]},
    async download({url,conflictAction}){actions.push(conflictAction);files.push(JSON.parse(decodeURIComponent(url.split(",")[1])));return files.length+10}}}
function start(){return vm.runInNewContext(source("signals")+"\n"+source("daily")+"\n;({exportDays,tagJournalEvent,currentExtensionBuild,agreedCaptureBuild,compatibleRuntimeBuild,shiftExportDocument})",{chrome,crypto:webcrypto,TextEncoder})}
let worker=start()
assert.equal(worker.currentExtensionBuild(),build,"loaded JS stamp must match release manifest")
const row={kind:"control",at,sequence:5}
db["event-new"]=worker.tagJournalEvent(row)
db["event-mixed"]=worker.tagJournalEvent({...row,sequence:6},worker.agreedCaptureBuild("0.11.0"))
assert.equal(db["event-new"]._captureBuild,build)
assert.ok(!("_captureBuild" in db["event-mixed"]))
assert.equal(worker.agreedCaptureBuild(undefined),null)
assert.equal(worker.agreedCaptureBuild(build),build)
assert.equal(worker.compatibleRuntimeBuild({loaded:build,manifest:build,dailyProtocol:3,snapshotProtocol:2}),true)
assert.equal(worker.compatibleRuntimeBuild(null),false)
assert.equal(worker.compatibleRuntimeBuild({loaded:build,manifest:build,dailyProtocol:2,snapshotProtocol:2}),false)
assert.equal(worker.compatibleRuntimeBuild({loaded:build,manifest:build,dailyProtocol:null,snapshotProtocol:2}),false)
// A manifest claiming a different build cannot change the loaded JS stamp.
chrome.runtime.getManifest=()=>({version:"0.12.0"})
assert.equal(worker.currentExtensionBuild(),build)
assert.equal(worker.tagJournalEvent(row)._captureBuild,build)
chrome.runtime.getManifest=()=>({version:build})
// Completed marker from old emitter must not suppress fixed same-day export.
await worker.exportDays(t)
assert.equal(files.length,1)
assert.deepEqual(actions,["uniquify"],"previous completed file preserved")
const report=files[0]
assert.equal(report.exporterBuild,build)
assert.deepEqual(report.eventBuilds,[null,"0.11.0",null,null,build,null])
assert.equal(report.events.length,6)
assert.ok(report.events.every(e=>!("_captureBuild" in e)))
assert.equal(report.events[2].snapshot.price,15.01)
assert.equal(db[marker].exporterBuild,build)
assert.equal(db["event-v11"]._captureBuild,"0.11.0")
worker=start() // suspended/restarted worker, storage preserved
await worker.exportDays(t+300000)
assert.equal(files.length,1,"new export completed; no repeated same-day download")
assert.deepEqual(JSON.parse(JSON.stringify(worker.shiftExportDocument(report.events.map((r,i)=> report.eventBuilds[i] ? {...r,_captureBuild:report.eventBuilds[i]} : r)).eventBuilds)),report.eventBuilds)
db[marker]={id:42,hash:"incomplete-source",count:100,complete:true}
await worker.exportDays(t+600000)
assert.equal(files.length,1)
assert.match(db.exportStatus,/журнал неполный/)
console.log("Issue #4: persisted mixed journal, current and unknown stamps, same-day repair, restart PASS")

// Exercise the real worker message handlers with a synthetic browser API.
// This also catches accidental changes to the optional transport path.
const localRows={}, sessionRows={}, messages=[]
function keyedStorage(values){return {
  async get(keys){return structuredClone(keys==null?values:Object.fromEntries((Array.isArray(keys)?keys:[keys]).filter(k=>Object.hasOwn(values,k)).map(k=>[k,values[k]])))},
  async set(rows){Object.assign(values,structuredClone(rows))},async remove(keys){for(const k of Array.isArray(keys)?keys:[keys])delete values[k]}
}}
const runtime={id:"synthetic-extension",getManifest:()=>({version:build}),getURL:f=>"chrome-extension://synthetic-extension/"+f,
  onMessage:{addListener(fn){messages.push(fn)}},onInstalled:listeners,onStartup:listeners,
  sendNativeMessage(){throw Error("native must be disabled")}}
const simulated={runtime,storage:{local:keyedStorage(localRows),session:keyedStorage(sessionRows),onChanged:listeners},
  permissions:{contains:async()=>false,onAdded:listeners,onRemoved:listeners},alarms:{onAlarm:listeners},
  webRequest:{onCompleted:listeners,onErrorOccurred:listeners}}
const c=vm.createContext({chrome:simulated,crypto:webcrypto,TextEncoder,setTimeout,clearTimeout,URL,structuredClone})
c.importScripts=(...names)=>names.forEach(n=>vm.runInContext(source(n.replace(/\.js$/,"")),c))
vm.runInContext(source("worker"),c)
const sender={id:runtime.id,tab:{id:42},frameId:0,url:"https://turbo-pvz.ozon.ru/orders"}
function send(raw,s=sender){return new Promise((resolve,reject)=>{
  const timer=setTimeout(()=>reject(Error("no reply")),2000)
  const done=value=>{clearTimeout(timer);resolve(value)}
  for(const listener of messages)listener(raw,s,done)
})}
const status=await send("edge-export-build",{id:runtime.id,url:runtime.getURL("popup.html")})
assert.equal(status.loaded,build);assert.equal(status.dailyProtocol,3);assert.equal(status.snapshotProtocol,2)
assert.equal((await send("edge-export-build")).loaded,build)
for(const [i,mark] of [undefined,build].entries()){
  const id=webcrypto.randomUUID()
  await send({kind:"diagnostic-event",id,event:{kind:"control",at,sequence:i+1},captureBuild:mark})
  assert.equal(localRows["event-"+id]._captureBuild,mark)
  const reply=await send({kind:"snapshots",source:"orders",page:webcrypto.randomUUID(),area:"выдача",batchId:webcrypto.randomUUID(),
    rows:[{postingId:String(200+i),price:15+i,currencyCode:"RUB"}],detected:1,rejected:0,reasons:{},captureBuild:mark})
  assert.equal(reply.ok,true)
  const observation=Object.values(localRows).find(r=>r.kind==="snapshot"&&r.snapshot.postingId===String(200+i))
  assert.equal(observation._captureBuild,mark)
}
const receipts=Object.values(localRows).filter(r=>r.kind==="snapshot-batch")
assert.equal(receipts.length,2);assert.equal(receipts[0]._captureBuild,undefined);assert.equal(receipts[1]._captureBuild,build)
assert.equal(localRows["edge-native-index"],undefined)
console.log("Issue #4: actual worker handlers, old/current sender, price and receipt provenance, disabled Native Messaging PASS")
// A failed local write leaves a session receipt with the same known/unknown
// provenance, not a fabricated current version on retry.
const localSet=simulated.storage.local.set
simulated.storage.local.set=async updates=>{
  if(Object.keys(updates).some(k=>k.startsWith('event-snapshot-')))throw Error('storage-write')
  return localSet(updates)
}
const failedId=webcrypto.randomUUID()
const failed=await send({kind:"snapshots",source:"orders",page:webcrypto.randomUUID(),area:"выдача",batchId:failedId,
  rows:[{postingId:"300",price:17,currencyCode:"RUB"}],detected:1,rejected:0,reasons:{},captureBuild:build})
assert.equal(failed.ok,false)
assert.equal(sessionRows["event-snapshot-batch-"+failedId]._captureBuild,build)
assert.equal(sessionRows["event-snapshot-batch-"+failedId].failed,1)
console.log("Issue #4: failure receipt provenance PASS")
// Enable only the mock host, exercising worker -> native spool and proving
// that the journal's build stamp is not included in ingress v1/v2 packets.
simulated.storage.local.set=localSet
simulated.permissions.contains=async()=>true
localRows['edge-native-test-enabled']=true
localRows['edge-native-price-test-enabled']=true
const wire=[]
runtime.sendNativeMessage=async (_host,message)=>{wire.push(structuredClone(message));return {
  protocolVersion:1,batchId:message.batch.batchId,status:'accepted',receiptId:'a'.repeat(32)
}}
const diagId=webcrypto.randomUUID()
const diag={kind:'control',at,sequence:8,page:webcrypto.randomUUID(),tab:webcrypto.randomUUID(),area:'выдача',signal:'Диагностика начата',visible:true}
assert.equal((await send({kind:'diagnostic-event',event:diag,id:diagId,captureBuild:build})).ok,true)
const nativeBatch=webcrypto.randomUUID()
assert.equal((await send({kind:'snapshots',source:'orders',page:webcrypto.randomUUID(),area:'выдача',batchId:nativeBatch,
  rows:[{postingId:'400',price:18.01,currencyCode:'RUB'}],detected:1,rejected:0,reasons:{},captureBuild:build})).ok,true)
for(let i=0;i<30&&wire.length<2;i++)await new Promise(r=>setTimeout(r,20))
assert.ok(wire.some(m=>m.batch.batchId===diagId && m.batch.ingressVersion===1))
assert.ok(wire.some(m=>m.batch.batchId===nativeBatch && m.batch.ingressVersion===2))
assert.doesNotMatch(JSON.stringify(wire),/_captureBuild|captureBuild/)
assert.equal(localRows['event-'+diagId]._captureBuild,build)
assert.equal(Object.values(localRows).find(r=>r.kind==='snapshot'&&r.snapshot.postingId==='400')._captureBuild,build)
console.log('Issue #4: mock Native Messaging v1/v2 payload unchanged PASS')

// Model the actual direct-to-storage content-script startup against a stale
// worker. It must keep the event, not add metadata an old exporter will leak.
async function directCapture(report) {
  const rows={}, calls=[]
  const local={...keyedStorage(rows)}
  const c={runtime:{id:'content-test',getManifest:()=>({version:build}),onMessage:listeners,
    async sendMessage(message){calls.push(message);if(message==='tab-key')return 'tab-test';
      if(message==='edge-export-build')return report;throw Error('unexpected message')}},
    storage:{local,onChanged:listeners}}
  const inert=()=>{}
  const element={style:{},setAttribute:inert,remove:inert,isConnected:false}
  class Observer {observe(){} disconnect(){}}
  const doc={hidden:false,body:null,createElement:()=>element,addEventListener:inert}
  vm.runInNewContext(source('signals')+'\n'+source('observe'),{
    chrome:c,crypto:webcrypto,document:doc,window:{addEventListener:inert,dispatchEvent:inert},
    location:{pathname:'/orders'},MutationObserver:Observer,PerformanceObserver:Observer,
    CustomEvent:class {},clearTimeout,setTimeout,URL})
  for(let i=0;i<20&&!Object.keys(rows).length;i++)await new Promise(r=>setTimeout(r,10))
  assert.deepEqual(calls,['tab-key','edge-export-build'])
  const saved=Object.values(rows)
  assert.equal(saved.length,1);assert.equal(saved[0].kind,'control')
  return saved[0]
}
assert.equal((await directCapture(null))._captureBuild,undefined)
assert.equal((await directCapture({loaded:build,manifest:build,dailyProtocol:2,snapshotProtocol:2}))._captureBuild,undefined)
assert.equal((await directCapture({loaded:build,manifest:build,dailyProtocol:null,snapshotProtocol:2}))._captureBuild,undefined)
assert.equal((await directCapture({loaded:build,manifest:build,dailyProtocol:3,snapshotProtocol:2}))._captureBuild,build)
console.log('Issue #4: direct browser journal does not leak new marker into stale exporter PASS')
