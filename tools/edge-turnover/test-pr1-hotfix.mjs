import assert from "node:assert/strict"
import vm from "node:vm"
import {readFileSync} from "node:fs"
import {webcrypto as crypto} from "node:crypto"

const read=name=>readFileSync(new URL("shift/"+name,import.meta.url),"utf8")
const make=vm.runInNewContext(read("spool.js")+"\ncreateEdgeSpool",
  {TextEncoder,crypto,Date,structuredClone})
const L="edge-native-index"
const snapshot={kind:"snapshot",at:"2026-12-20T08:01:00.000Z",day:"2026-12-20",
  area:"выдача",source:"orders",observationId:"a".repeat(64),accounting:"unconfirmed",completeness:"complete",
  snapshot:{postingId:"87001",price:15.01,currencyCode:"RUB"}}
const shot="event-snapshot-2026-12-20-"+"a".repeat(64)
const diag={kind:"http",at:"2026-12-20T08:00:00.000Z",area:"выдача",status:200,method:"GET",signal:"выдача/list"}
const ack={status:"acked",receiptId:"a".repeat(32)}
function harness(options={}) {
  const values={}
  const size=doc=>Object.entries(doc).reduce((n,[k,v])=>n+new TextEncoder().encode(k).length+
    new TextEncoder().encode(JSON.stringify(v)).length,0)
  let quota=Infinity,fail=null,t=0
  let gate={general:true,prices:true}
  const calls=[]
  let handle=async()=>ack
  const local={
    async get(keys){
      if (keys===null) return structuredClone(values)
      return Object.fromEntries((Array.isArray(keys)?keys:[keys]).map(k=>[k,structuredClone(values[k])]))
    },
    async getBytesInUse(keys){return size(keys===null?values:Object.fromEntries(keys.filter(k=>k in values).map(k=>[k,values[k]])))},
    async set(rows){
      if (fail==="error") {fail=null;throw Error("unexpected storage failure")}
      const updated={...values,...structuredClone(rows)}
      if (size(updated)>quota) throw Error("QUOTA_BYTES quota exceeded")
      Object.assign(values,updated)
      if (fail==="uncertain") {fail=null;throw Error("QUOTA_BYTES quota exceeded")}
    },
    async remove(keys){for(const k of Array.isArray(keys)?keys:[keys])delete values[k]}
  }
  return {values,calls,local,
    make:()=>make({local,send:packet=>{calls.push(structuredClone(packet));return handle(packet)},
      authorize:()=>typeof gate==="function"?gate():gate,clock:()=>t,waitMs:3,reserveBytes:0,...options}),
    mode:x=>{gate=x},host:x=>{handle=x},quota:x=>{quota=x},fail:x=>{fail=x},advance:x=>{t+=x},size}
}
async function stop() {
  const h=harness(), s=h.make()
  for(let i=1;i<=4;i++)await s.append({},"d"+i,[diag],1)
  h.host(async()=>{h.mode({general:false,prices:false});return ack})
  await s.drain()
  assert.equal(h.calls.length,1,"stop-after-first")
  assert.equal(h.values[L].pending.length,3)
}
async function recovery() {
  const h=harness({limit:1}),s=h.make()
  await s.append({},"old",[diag],1)
  await s.append({[shot]:snapshot},"price",[snapshot],2)
  assert.ok(h.values[shot],"source journal preserved")
  await h.make().drain()
  await h.make().drain()
  assert.equal(h.calls.filter(p=>p.ingressVersion===2).length,1,"recovered-price-at-restart")
}
async function deferred() {
  const h=harness({limit:1}), first=h.make()
  await first.append({},"old",[diag],1)
  await first.append({[shot]:snapshot},"over",[snapshot],2)
  assert.equal(h.values[L].deferred.length,1)
  assert.deepEqual(await first.pruneJournal([shot]),[])
  h.mode({general:true,prices:false})
  await h.make().drain() // old v1 may go, deferred snapshot must remain.
  assert.equal(h.values[L].deferred.length,1)
  assert.equal(h.calls.length,1)
  h.mode({general:true,prices:true})
  h.host(async()=>({status:"retry"}))
  await h.make().drain()
  assert.equal(h.values[L].deferred.length,0)
  assert.equal(h.values[L].pending.length,1)
  assert.deepEqual(await h.make().pruneJournal([shot]),[shot])
  assert.equal(h.values[shot],undefined)
  h.host(async()=>ack);h.advance(5)
  await h.make().drain()
  assert.equal(JSON.stringify(h.calls[1]),JSON.stringify(h.calls[2]))
  assert.deepEqual(h.calls[2].events.map(row=>row.kind),["snapshot"])
  assert.equal(h.values[L].pending.length,0)
}
async function scan() {
  const h=harness({scanMax:3}), s=h.make()
  for(let i=0;i<7;i++) {
    await s.append({},"price"+i,[snapshot],2)
    delete h.values[L].pending[i].version // pre-hotfix immutable packets
  }
  await s.append({},"diag",[diag],1)
  h.mode({general:true,prices:false})
  await h.make().drain()
  assert.equal(h.calls.length,0)
  assert.equal(h.values[L].pending.filter(r=>r.version===2).length,3)
  await h.make().drain()
  await h.make().drain()
  assert.deepEqual(h.calls.map(x=>x.batchId),["diag"])
  assert.equal(h.values[L].pending.every(r=>r.attempts===0),true)
}
async function quota() {
  const h=harness(),s=h.make()
  h.quota(h.size({[shot]:snapshot})+220)
  await s.append({[shot]:snapshot},"price",[snapshot],2)
  assert.ok(h.values[shot],"journal fits without queue")
  assert.equal(h.calls.length,0)
}
async function auth() {
  const h=harness(), s=h.make()
  await s.append({[shot]:snapshot},"price",[snapshot],2)
  await s.append({},"diagnostic",[diag],1)
  const priceBefore=JSON.stringify(h.values["edge-native-packet-price"])
  let checks=0
  h.mode(()=>{if(++checks===1)return {general:true,prices:true};throw Error("permission check unavailable")})
  await s.drain()
  assert.equal(h.calls.length,0)
  assert.deepEqual(h.values[L].pending.map(r=>[r.attempts,r.attemptAt]),[[0,0],[0,0]])
  h.mode({general:true,prices:false})
  await h.make().drain()
  assert.deepEqual(h.calls.map(x=>x.batchId),["diagnostic"])
  h.mode({general:false,prices:false})
  await h.make().drain()
  assert.equal(h.values[L].pending[0].attempts,0)
  h.mode({general:true,prices:true})
  await h.make().drain()
  assert.equal(JSON.stringify(h.calls[1]),priceBefore)
  assert.equal(h.values[L].pending.length,0)
}
async function pressure() {
  const h=harness(), journal={[shot]:snapshot}, size=h.size(journal)
  h.quota(size+430)
  const deferred=await h.make().append(journal,"pressure",[snapshot],2)
  assert.equal(deferred.status,"deferred")
  assert.equal(h.values[L].pending.length,0)
  assert.equal(h.values[L].deferred.length,1)
  await h.make().drain() // still no room for payload
  assert.equal(h.calls.length,0)
  h.quota(Infinity)
  await h.make().drain()
  assert.equal(h.calls.length,1)
  assert.ok(Number.isFinite(h.values[L].lastAckAt))
  const only=harness()
  only.quota(size)
  const s=only.make()
  assert.equal((await s.append(journal,"only",[snapshot],2)).status,"manual_json")
  assert.equal(s.transient(),"manual_json")
  assert.ok(only.values[shot])
  const full=harness()
  full.quota(size-1)
  await assert.rejects(full.make().append(journal,"full",[snapshot],2),/QUOTA_BYTES journal/)
  assert.equal(full.values[shot],undefined)
  const interrupted=harness()
  interrupted.fail("uncertain")
  assert.equal((await interrupted.make().append(journal,"same",[snapshot],2)).status,"pending")
  assert.equal(interrupted.values[L].pending.length,1)
  assert.deepEqual(interrupted.values[L].deferred,[])
  interrupted.fail("error")
  await assert.rejects(interrupted.make().append({},"bad",[diag],1),/unexpected storage/)
}
async function reserve() {
  const h=harness({capacityBytes:1100000,reserveBytes:130000})
  const existing=Object.fromEntries(Array.from({length:3500},(_,i)=>["event-ordinary-"+i,{...diag,sequence:i+1}]))
  await h.local.set(existing)
  h.host(async()=>({status:"retry"}))
  const start=h.size(h.values)
  for(let i=0;i<80;i++) {
    await h.make().append({["event-new-"+i]:diag},"new-"+i,[diag],1)
  }
  await h.make().append({[shot]:snapshot},"reserve-price",[snapshot],2)
  assert.equal(Object.keys(h.values).filter(k=>k.startsWith("event-ordinary-")).length,3500)
  assert.ok(h.values[shot])
  assert.ok(h.size(h.values)<1100000)
  assert.equal(h.values[L].lastReceipt,null)
  console.log("reserve fixture bytes",start,h.size(h.values))
}
async function cleanup() {
  const h=harness({limit:1,ageMs:3}), s=h.make(), marker="export-2026-12-20"
  await h.local.set({[marker]:{complete:true}})
  await s.append({},"old",[diag],1)
  await s.append({[shot]:snapshot},"price",[snapshot],2)
  h.advance(5);await s.drain()
  assert.equal(h.values[L].deferred[0].blocked,true)
  assert.equal(h.values[L].lastDeferredCode,"deferred_expired")
  assert.deepEqual(await s.pruneJournal([shot,marker]),[])
  assert.ok(h.values[shot] && h.values[marker])
  await s.retryBlocked()
  await s.drain()
  assert.deepEqual(await s.pruneJournal([shot,marker]),[shot,marker])
  assert.equal(h.values[marker],undefined)
}
async function popup() {
  const values=Object.fromEntries(Array.from({length:2201},(_,i)=>["event-"+i,diag]))
  values.paused=true
  const elements={}, calls=[]
  let fail=false
  const context={readShiftJournal:async()=>values,shiftStats:()=>({capture:{}}),confirm:()=>true,
    currentExtensionBuild:()=>"0.11.1",compatibleRuntimeBuild:()=>true,
    document:{getElementById:id=>elements[id]??={style:{}}},
    chrome:{storage:{local:{}},runtime:{sendMessage:async request=>{
      if (request==="edge-native-transient") return null
      if (request==="edge-export-build") return {loaded:"0.11.1",manifest:"0.11.1",dailyProtocol:2,snapshotProtocol:2}
      calls.push(request.keys.length)
      return fail && calls.length===2 ? {ok:false} : {ok:true,protectedCount:1}
    }}}}
  const refresh=vm.runInNewContext(read("popup.js")+"\nrefresh",context)
  await refresh()
  await elements.clear.onclick()
  assert.deepEqual(calls,[1000,1000,201])
  assert.match(elements.info.textContent,/Защищённые снимки оставлены: 3/)
  calls.length=0;fail=true
  await elements.clear.onclick()
  assert.deepEqual(calls,[1000,1000])
  assert.match(elements.info.textContent,/не подтверждена полностью/)
}
const failures={stop:"stop-after-first",recovery:"recovered-price-at-restart",quota:"QUOTA_BYTES"}
const args=process.argv.slice(2), baseline=args.includes("--baseline")
for(const name of (args.filter(x=>x!=="--baseline").length?args.filter(x=>x!=="--baseline"):Object.keys(failures))) {
  const check={stop,recovery,quota,auth,deferred,scan,pressure,reserve,cleanup,popup}[name]
  if (baseline) {
    await assert.rejects(check,new RegExp(failures[name]))
    console.log(name+": EXPECTED FAILURE on base")
  } else {
    await check()
    console.log(name+": PASS")
  }
}
