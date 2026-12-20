import assert from "node:assert/strict"
import vm from "node:vm"
import {readFileSync} from "node:fs"
import {performance} from "node:perf_hooks"
const make=vm.runInNewContext(readFileSync(new URL("shift/spool.js",import.meta.url),"utf8")+
  "\ncreateEdgeSpool",{TextEncoder,structuredClone})
const db={}
let failWrite=false
const local={
  async get(k){ if(Array.isArray(k)) return Object.fromEntries(k.map(key=>[key,structuredClone(db[key])]));
    return {[k]:structuredClone(db[k])} },
  async set(rows){ if(failWrite) throw Error("quota"); Object.assign(db,structuredClone(rows)) },
  async remove(key){ delete db[key] }
}
let t=0,received=[],mode="retry"
const send=async batch=>{
  received.push(batch)
  return mode==="supported" ? {status:"acked",receiptId:"a".repeat(32)}
    : mode==="blocked" ? {status:"blocked"} : {status:"retry",code:"edge_storage_limit"}
}
const spool=(extra={})=>make({local,send,clock:()=>t,waitMs:10,...extra})
const snapshot={kind:"snapshot",at:"2026-12-20T08:01:00.000Z",area:"выдача",source:"orders",
                observationId:"a".repeat(64),accounting:"unconfirmed",completeness:"partial",
                snapshot:{postingId:"123",price:10,issues:["invalid-order-id"]}}
const trigger=spool({limit:1})
await trigger.append({"event-a":snapshot},"a",[snapshot])
assert.equal(JSON.stringify(db["edge-native-packet-a"]).includes("postingId"),false)
assert.equal((await trigger.append({"event-b":snapshot},"b",[snapshot])).status,"overflow")
delete db["event-a"]; delete db["event-b"] // manual journal removal does not touch spool.
await trigger.drain()
assert.equal(db["edge-native-index"].lastCode,"edge_storage_limit")
t+=20; mode="supported"; await spool().drain() // new worker instance, same storage.
assert.deepEqual(received[0],received[1])
assert.equal(db["edge-native-index"].lastReceipt,"a".repeat(32))
assert.equal(db["edge-native-index"].pending.length,0)
assert.equal(db["edge-native-packet-a"],undefined)
failWrite=true
await assert.rejects(spool().append({},"failed",[snapshot]))
assert.equal(db["edge-native-index"].pending.length,0)
failWrite=false
mode="blocked"; await spool().append({},"conflict",[snapshot]); await spool().drain()
assert.equal(db["edge-native-index"].pending[0].blocked,true)
const row={kind:"http",sequence:1,signal:"выдача/list",area:"выдача"}
const c=spool({limit:100,maxBytes:512*1024})
const start=performance.now()
for (let i=0;i<35;i++) await c.append({},"volume"+i,Array.from({length:100},(_,j)=>({...row,sequence:i*100+j+1})))
const peak=db["edge-native-index"]
assert.equal(peak.pending.length,36)
const volumeMs=performance.now()-start
for(let i=0;i<70;i++) await c.append({},"stress"+i,Array(100).fill(row))
assert.ok(db["edge-native-index"].pending.length<100)
assert.ok(db["edge-native-index"].bytes<=512*1024)
assert.ok(db["edge-native-index"].overflow>=6)
console.log(JSON.stringify({volumeRows:3500,volumePackets:35,peakWithBlocked:peak.pending.length,
  peakBytes:peak.bytes,volumeLatencyMs:Math.round(volumeMs),stressPackets:105,
  stressRetained:db["edge-native-index"].pending.length,overflows:db["edge-native-index"].overflow}))
