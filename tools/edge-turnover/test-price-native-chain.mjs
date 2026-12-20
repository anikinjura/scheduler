/* One synthetic extraction -> journal+durable spool -> actual local host. */
import assert from "node:assert/strict"
import vm from "node:vm"
import {readFileSync,writeFileSync,existsSync,renameSync} from "node:fs"
import {spawnSync} from "node:child_process"
import {webcrypto as crypto} from "node:crypto"
const [python,config,directory]=process.argv.slice(2)
const files=["shift/snapshots.js","shift/snapshot-store.js","shift/spool.js"]
const api=vm.runInNewContext(files.map(f=>readFileSync(new URL(f,import.meta.url),"utf8")).join("\n")+
  "\n({pvzExtractSnapshots,createSnapshotStore,createEdgeSpool})",{TextEncoder,crypto,setTimeout,Date,structuredClone})
const statePath=directory+"/model-browser-state.json"
function storage() {
  const snapshot=()=>existsSync(statePath)?JSON.parse(readFileSync(statePath,"utf8")):{}
  const update=value=>{writeFileSync(statePath+".tmp",JSON.stringify(value));renameSync(statePath+".tmp",statePath)}
  return {
    async get(key){
      const objects=snapshot()
      if (key===null) return objects
      return Object.fromEntries((Array.isArray(key)?key:[key])
        .filter(name=>Object.hasOwn(objects,name)).map(name=>[name,objects[name]]))
    },
    async set(rows){update({...snapshot(),...rows})},
    async remove(key){const rows=snapshot();delete rows[key];update(rows)}
  }
}
let receipt=null,now=0,enabled=true
const authorize=async()=>({general:enabled,prices:enabled})
function native(packet,lose) {
  assert.ok([1,2].includes(packet.ingressVersion))
  const raw=Buffer.from(JSON.stringify({protocolVersion:1,kind:"sendBatch",batch:packet}))
  const header=Buffer.alloc(4);header.writeUInt32LE(raw.length)
  const proc=spawnSync(python,["-m","scheduler_runner.tasks.edge_capture.native_host","--config",config,
                  "chrome-extension://"+"a".repeat(32)+"/"],{input:Buffer.concat([header,raw]),timeout:7000})
  assert.equal(proc.status,0,proc.stderr?.toString())
  assert.equal(proc.stdout.readUInt32LE(),proc.stdout.length-4)
  const ack=JSON.parse(proc.stdout.subarray(4))
  assert.equal(ack.batchId,packet.batchId)
  if(packet.ingressVersion===1) {
    assert.equal(ack.status,"accepted");enabled=false
    return {status:"acked",receiptId:ack.receiptId}
  }
  if(lose) {
    assert.equal(ack.status,"accepted");assert.equal(ack.priceInserted,1);receipt=ack.receiptId
    return {status:"retry"}
  }
  assert.equal(ack.status,"duplicate");assert.equal(ack.receiptId,receipt)
  return {status:"acked",receiptId:ack.receiptId}
}
const old=api.createEdgeSpool({local:storage(),clock:()=>now,waitMs:2,limit:1,authorize,send:packet=>native(packet,true)})
const raw={postings:[{id:10001,orderId:10002,price:0,currencyCode:"RUB",
  items:[{id:10003,price:15.01,currencyCode:"RUB",exemplars:[{id:10004,price:.001,currencyCode:"RUB"}]}]}]}
const capture=api.pvzExtractSnapshots(raw,"orders")
const session={async set(){},async remove(){}}
const id=n=>"00000000-0000-4000-8000-"+String(n).padStart(12,"0")
const prior={kind:"http",at:"2026-12-19T20:59:00.000Z",area:"выдача",sequence:1,
  signal:"выдача/list",method:"GET",status:200,completedAt:1,tab:id(10),page:id(12),visible:true}
await old.append({},id(21),[prior],1)
const collector=api.createSnapshotStore({local:storage(),session,tabKey:async()=>id(10),
  clock:()=>new Date("2026-12-19T21:00:00.000Z"),publish:(updates,key,rows)=>old.append(updates,key,rows,2)})
const outcome=await collector.submit({...capture,source:"orders",batchId:id(11)},{page:id(12),area:"выдача",tabId:1})
assert.equal(outcome.ok,true)
assert.equal(outcome.nativeStatus,"deferred")
const entries=()=>storage().get("edge-native-index").then(v=>v["edge-native-index"])
assert.equal((await entries()).deferred.length,1)
await old.drain() // v1 confirmed; sending flips the transfer flag.
assert.equal(enabled,false)
assert.equal((await entries()).pending.length,0)
assert.equal((await entries()).deferred.length,1)
enabled=true
const resumed=api.createEdgeSpool({local:storage(),clock:()=>now,waitMs:2,limit:1,authorize,send:packet=>native(packet,true)})
await resumed.drain() // recovery promotes and local host commits, but drops ACK.
assert.equal((await entries()).pending.length,1)
assert.equal((await entries()).deferred.length,0)
now=10
const restarted=api.createEdgeSpool({local:storage(),clock:()=>now,waitMs:2,authorize,send:packet=>native(packet,false)})
await restarted.drain()
assert.equal((await storage().get("edge-native-index"))["edge-native-index"].pending.length,0)
const events=Object.entries(await storage().get(null)).filter(([key])=>key.startsWith("event-")).map(([,row])=>row)
const snap=events.find(row=>row.kind==="snapshot")
assert.equal(snap.snapshot.items[0].exemplars[0].price,.001)
writeFileSync(directory+"/archive-v11.json",JSON.stringify({version:11,stats:{},day:"2026-12-20",timezone:"Europe/Moscow",events}))
writeFileSync(directory+"/selected.json",JSON.stringify(snap))
const historical=structuredClone(snap);delete historical.completeness;delete historical.snapshot.issues
writeFileSync(directory+"/archive-v10.json",JSON.stringify({version:10,stats:{},events:[historical]}))
console.log(JSON.stringify({extracted:true,oldExportShape:true,lostAckReplay:true,receiptStable:true,stoppedWithDeferred:true,recoveredAfterRestart:true}))
