import assert from "node:assert/strict"
import vm from "node:vm"
import {readFileSync} from "node:fs"
import {webcrypto as crypto} from "node:crypto"
const make=vm.runInNewContext(readFileSync(new URL("shift/spool.js",import.meta.url),"utf8")+
  "\ncreateEdgeSpool",{TextEncoder,crypto,structuredClone})
const db={}
const local={
  async get(k){return {[k]:structuredClone(db[k])}},
  async set(rows){Object.assign(db,structuredClone(rows))},
  async remove(key){delete db[key]}
}
const id=i=>"00000000-0000-4000-8000-"+String(i).padStart(12,"0")
const raw={kind:"snapshot",at:"2026-12-19T21:00:00.000Z",day:"2026-12-20",
  area:"выдача",source:"orders",observationId:"a".repeat(64),accounting:"unconfirmed",completeness:"partial",
  snapshot:{postingId:"10001",price:0,currencyCode:"RUB",issues:["invalid-exemplar"],
    items:[{id:"10003",price:15.01,currencyCode:"RUB",exemplars:[{id:"10004",price:0.001,currencyCode:"RUB"}]}]}}
raw.snapshot.customer="not an allowed input field"
let state="retry",clock=0
let saved=[]
const send=async wire=>{saved.push(wire);return state==="retry"?{status:"retry",code:"edge_price_limit"}:
  {status:"acked",receiptId:"a".repeat(32)}}
const start=()=>make({local,send,clock:()=>clock,waitMs:5,maxBytes:8*1024*1024})
const a=start()
await a.append({"event-a":raw},id(1),[raw],1)
await a.append({"event-b":raw},id(2),[raw],2)
const one=db["edge-native-packet-"+id(1)],two=db["edge-native-packet-"+id(2)]
assert.equal(one.ingressVersion,1)
assert.equal(two.ingressVersion,2)
assert.equal(one.events[0].snapshot,undefined)
assert.equal(two.events[0].snapshot.customer,undefined)
assert.equal(two.events[0].snapshot.items[0].exemplars[0].price,0.001)
await a.drain()
clock=10; state="up"
await start().drain()
assert.deepEqual(saved[0],saved[1])
assert.equal(saved[2].batchId,id(2))
assert.deepEqual(saved[2],two)
assert.equal(db["edge-native-index"].pending.length,0)
const huge={...raw,area:"я".repeat(65000)}
const many=[huge,huge,huge]
await start().append({},id(3),many,2)
assert.equal(db["edge-native-index"].pending.length,3)
const payloads=db["edge-native-index"].pending.map(entry=>db[entry.key])
assert.ok(payloads.every(packet=>new TextEncoder().encode(JSON.stringify(packet)).length<=128*1024))
const oldIds=payloads.map(p=>p.batchId)
await start().append({},id(3),many,2)
assert.deepEqual(db["edge-native-index"].pending.map(p=>p.key),oldIds.map(x=>"edge-native-packet-"+x))
await start().append({"event-oversized":huge},id(4),[{...huge,area:"я".repeat(70000)}],2)
assert.ok(db["edge-native-index"].overflow>=1)
assert.ok(db["event-oversized"])
assert.equal(db["edge-native-index"].pending.length,3)
console.log("Price spool PASS: v1/v2 co-exist, restart stable, exact prices, UTF-8 parts and visible oversize")
