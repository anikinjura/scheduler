import assert from "node:assert/strict"
import vm from "node:vm"
import {readFileSync} from "node:fs"
import {webcrypto as crypto} from "node:crypto"

const path=new URL("shift/spool.js",import.meta.url)
const make=vm.runInNewContext(readFileSync(path,"utf8")+"\ncreateEdgeSpool",
  {TextEncoder,crypto,Date,structuredClone})
const INDEX="edge-native-index", PREFIX="edge-native-packet-"
const RESERVE=512*1024
const id=i=>"00000000-0000-4000-8000-"+String(i).padStart(12,"0")
const keys=Array.from({length:4},(_,i)=>"event-snapshot-2026-12-20-"+String(i+1).repeat(64))

function harness() {
  const values={}, saved=[], calls=[], accepted=new Map()
  const utf=s=>new TextEncoder().encode(s).length
  const size=doc=>Object.entries(doc).reduce((n,[k,v])=>n+utf(k)+utf(JSON.stringify(v)),0)
  let prices=true,capacity=Infinity,t=0,lost=false, intercept=null, readIntercept=null
  const readKeys=keys=>Object.fromEntries((Array.isArray(keys)?keys:[keys])
    .filter(k=>Object.hasOwn(values,k)).map(k=>[k,structuredClone(values[k])]))
  const local={
    async get(keys){if(readIntercept)readIntercept(keys);return keys===null?structuredClone(values):readKeys(keys)},
    async getBytesInUse(keys){return size(keys===null?values:readKeys(keys))},
    async set(writes){
      const adjusted={...values,...structuredClone(writes)}
      if(intercept)intercept(writes,adjusted,values)
      if(size(adjusted)>capacity) throw Error("QUOTA_BYTES quota exceeded")
      Object.assign(values,adjusted)
      if(Object.entries(writes).some(([k,p])=>k.startsWith(PREFIX)&&p?.ingressVersion===2))
        saved.push({bytes:size(values),writes:structuredClone(writes),peak:values[INDEX].pending.length})
    },
    async remove(keys){for(const k of Array.isArray(keys)?keys:[keys])delete values[k]}
  }
  const create=(options={})=>make({local,capacityBytes:capacity,limit:8,clock:()=>t,waitMs:3,
    authorize:async()=>({general:true,prices}),send:async packet=>{
      const raw=JSON.stringify(packet)
      calls.push({id:packet.batchId,raw,version:packet.ingressVersion})
      if(accepted.has(packet.batchId))assert.equal(accepted.get(packet.batchId),raw)
      else accepted.set(packet.batchId,raw)
      if(lost && packet.ingressVersion===2){lost=false;return {status:"retry"}}
      return {status:"acked",receiptId:"a".repeat(32)}
    },...options})
  return {values,saved,calls,accepted,size,local,create,enable:p=>{prices=p},cap:n=>{capacity=n},
    advance:n=>{t+=n},lose:()=>{lost=true},intercept:cb=>{intercept=cb},reads:cb=>{readIntercept=cb}}
}

async function fixture() {
  const h=harness(), full=h.create({limit:1})
  await full.append({},id(88),[{kind:"http",status:200}],1)
  for(let i=0;i<keys.length;i++){
    const row={kind:"snapshot",at:"2026-12-20T08:01:00.000Z",day:"2026-12-20",area:"выдача",
      source:"orders",observationId:String(i+1).repeat(64),accounting:"unconfirmed",completeness:"complete",
      snapshot:{postingId:"8700"+(i+1),price:15.01,currencyCode:"RUB",
        items:Array.from({length:4},(_,j)=>({id:"87"+j,price:0.01,currencyCode:"RUB"}))}}
    assert.equal((await full.append({[keys[i]]:row},id(i+10),[row],2)).status,"deferred")
  }
  h.enable(false)
  await h.create().drain() // independently clear initial logical blockage.
  h.enable(true)
  assert.equal(h.values[INDEX].pending.length,0)
  assert.equal(h.values[INDEX].deferred.length,4)
  return h
}

async function measure(n) {
  const h=await fixture()
  await h.create({recoveryMax:n,alarmMax:1}).drain()
  assert.equal(h.saved[0].peak,n)
  return h.saved[0].bytes
}
const one=await measure(1), two=await measure(2), group=await measure(4)
const usable=4022 // Frozen TZ01 budget; do not make room for the fix.
assert.ok(one<=usable && usable<two && two<group)
const physicalCap=usable+RESERVE
const expectedBase=process.argv.includes("--baseline")
async function run(control) {
  const h=await fixture()
  h.cap(physicalCap)
  for(let i=0;i<4;i++) await h.create(control?{recoveryMax:1,alarmMax:1}:{alarmMax:1}).drain()
  const priced=h.calls.filter(p=>p.version===2)
  if (expectedBase && !control) {
    assert.equal(priced.length,0)
    assert.equal(h.values[INDEX].deferred.length,4)
    assert.equal(h.saved.length,0)
  } else {
    assert.equal(priced.length,4)
    assert.equal(new Set(priced.map(p=>p.id)).size,4)
    assert.equal(h.values[INDEX].deferred.length,0)
    assert.equal(Math.max(...h.saved.map(s=>s.peak)),1)
  }
  assert.ok(keys.every(key=>h.values[key]?.kind==="snapshot"))
  return priced.length
}
console.log(JSON.stringify({reserveBytes:RESERVE,one,two,group,usable,physicalCap,
  defaultRecovery:await run(false),singleItemControl:await run(true),
  result:expectedBase?"EXPECTED_BASE_DEFECT":"PASS"}))

if (!expectedBase) {
  const full=await fixture()
  await full.create({alarmMax:1}).drain()
  assert.equal(full.saved[0].peak,4)
  assert.equal(full.values[INDEX].deferred.length,0)
  const zero=await fixture()
  zero.cap(zero.size(zero.values)+RESERVE)
  await zero.create({alarmMax:1}).drain()
  assert.equal(zero.saved.length,0)
  assert.deepEqual(zero.values[INDEX].deferred.map(ref=>ref.source),keys)
  const narrow=await fixture()
  narrow.cap(physicalCap)
  await narrow.create({alarmMax:1}).drain()
  assert.equal(narrow.saved[0].peak,1)
  assert.deepEqual(narrow.values[INDEX].deferred.map(ref=>ref.source),keys.slice(1))
  assert.deepEqual(await narrow.create().pruneJournal(keys),keys.slice(0,1))
  assert.ok(keys.slice(1).every(key=>narrow.values[key]))
  console.log("full/zero/narrow group budgets and source protection PASS")
}

if (!expectedBase && !process.argv.includes("--prediction-only")) {
  const countPackets=writes=>Object.entries(writes).filter(([k,p])=>k.startsWith(PREFIX) && p?.ingressVersion===2).length
  const race=await fixture(), attempted=[]
  race.cap(physicalCap+group)
  race.intercept(writes=>{
    const n=countPackets(writes)
    if (!n) return
    attempted.push(n)
    if (attempted.length===1) race.cap(usable) // space disappears after preflight
  })
  await race.create({alarmMax:1}).drain()
  assert.deepEqual(attempted,[4,2,1])
  assert.equal(race.calls.filter(p=>p.version===2).length,1)
  assert.deepEqual(race.values[INDEX].deferred.map(ref=>ref.source),keys.slice(1))

  const noRoom=await fixture(), noRoomAttempts=[]
  noRoom.cap(physicalCap+group)
  noRoom.intercept(writes=>{
    if (countPackets(writes)) {
      noRoomAttempts.push(countPackets(writes))
      noRoom.cap(noRoom.size(noRoom.values))
    }
  })
  await noRoom.create({alarmMax:1}).drain()
  assert.deepEqual(noRoomAttempts,[4,2,1])
  assert.equal(noRoom.calls.length,1) // only the prior diagnostic packet
  assert.deepEqual(noRoom.values[INDEX].deferred.map(ref=>ref.source),keys)

  const exact=await fixture()
  let committedFailure=false
  exact.intercept((writes,adjusted,values)=>{
    if (countPackets(writes) && !committedFailure) {
      committedFailure=true
      Object.assign(values,adjusted)
      throw Error("QUOTA_BYTES quota exceeded")
    }
  })
  exact.lose()
  await exact.create({alarmMax:1}).drain()
  assert.ok(committedFailure)
  const failedAck=exact.calls.at(-1)
  exact.advance(5)
  await exact.create().drain()
  const sent=exact.calls.filter(p=>p.version===2)
  assert.equal(sent.length,5) // four prices, plus one loss/retry
  assert.equal(sent.filter(p=>p.id===failedAck.id).length,2)
  assert.ok(sent.filter(p=>p.id===failedAck.id).every(p=>p.raw===failedAck.raw))
  assert.equal(exact.accepted.size,5) // prior v1 + four priced packets
  assert.equal(exact.values[INDEX].pending.length,0)

  for (const effect of ["index","packet","unreadable"]) {
    const mixed=await fixture()
    let poisoned=false, attempts=0
    mixed.intercept((writes,adjusted,values)=>{
      if (!countPackets(writes)) return
      attempts++
      if(poisoned) return
      poisoned=true
      if(effect==="index" || effect==="unreadable") values[INDEX]=structuredClone(adjusted[INDEX])
      if(effect==="packet") {
        const key=Object.keys(writes).find(k=>k.startsWith(PREFIX))
        values[key]=structuredClone(writes[key])
      }
      if(effect==="unreadable") mixed.reads(keys=>{
        if (Array.isArray(keys) && keys.some(key=>key.startsWith(PREFIX))) throw Error("storage read failed")
      })
      throw Error("QUOTA_BYTES quota exceeded")
    })
    const worker=mixed.create({alarmMax:1})
    await worker.drain()
    assert.equal(worker.transient(),"deferred_uncertain")
    assert.equal(attempts,1)
    assert.equal(mixed.calls.length,1)
    mixed.reads(null)
    assert.deepEqual(await mixed.create().pruneJournal(keys),[])
    assert.ok(keys.every(key=>mixed.values[key]))
    if (effect==="packet") {
      const partial=Object.keys(mixed.values).find(k=>mixed.values[k]?.ingressVersion===2)
      const before=JSON.stringify(mixed.values[partial])
      await mixed.create().drain()
      assert.equal(mixed.calls.filter(p=>p.version===2).length,4)
      assert.ok(mixed.calls.some(p=>p.id===partial.slice(PREFIX.length) && p.raw===before))
      assert.equal(mixed.values[INDEX].deferred.length,0)
    } else {
      await mixed.create().drain()
      assert.equal(mixed.calls.length,1)
      assert.deepEqual(await mixed.create().pruneJournal(keys),[])
      assert.equal(mixed.values[INDEX].pending.length,4)
      assert.ok(mixed.values[INDEX].pending.every(p=>typeof p.recoverySource==="string"))
    }
  }
  console.log("actual quota race, zero physical space, committed error, index-only, packet-only, read failure and exact ACK replay PASS")
}
