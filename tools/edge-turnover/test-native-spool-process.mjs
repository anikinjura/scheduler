/* A filesystem-backed stand-in for Chromium storage; real framed Python CLI. */
import assert from "node:assert/strict"
import {readFileSync,writeFileSync,renameSync,existsSync} from "node:fs"
import {spawnSync} from "node:child_process"
import vm from "node:vm"
const [python,config,input,statePath]=process.argv.slice(2)
const batch=JSON.parse(readFileSync(input,"utf8"))
const files=["shift/native-client.js","shift/spool.js"]
const factory=vm.runInNewContext(files.map(f=>readFileSync(new URL(f,import.meta.url),"utf8")).join("\n")+"\ncreateEdgeSpool",
  {TextEncoder,setTimeout,clearTimeout,structuredClone})
function store() {
  const snapshot=()=>existsSync(statePath)?JSON.parse(readFileSync(statePath,"utf8")):{}
  const update=value=>{writeFileSync(statePath+".tmp",JSON.stringify(value));renameSync(statePath+".tmp",statePath)}
  return {
    async get(key){return {[key]:snapshot()[key]}},
    async set(rows){update({...snapshot(),...rows})},
    async remove(key){const rows=snapshot();delete rows[key];update(rows)}
  }
}
let captured=null, receipt=null, now=0
function transport(packet,loseAck) {
  const request=Buffer.from(JSON.stringify({protocolVersion:1,kind:"sendBatch",batch:packet}),"utf8")
  const size=Buffer.alloc(4);size.writeUInt32LE(request.length)
  const process=spawnSync(python,["-m","scheduler_runner.tasks.edge_capture.native_host","--config",config,
                                  "chrome-extension://"+"a".repeat(32)+"/"],
                         {input:Buffer.concat([size,request]),timeout:5000})
  assert.equal(process.status,0,process.stderr?.toString())
  const bytes=process.stdout
  assert.equal(bytes.readUInt32LE(0),bytes.length-4)
  const wire=JSON.parse(bytes.subarray(4))
  assert.equal(wire.batchId,packet.batchId)
  if(loseAck) {
    assert.equal(wire.status,"accepted");captured=wire.receiptId
    return {status:"retry"}
  }
  assert.equal(wire.status,"duplicate")
  assert.equal(wire.receiptId,captured)
  receipt=wire.receiptId
  return {status:"acked",receiptId:receipt}
}
const old=factory({local:store(),clock:()=>now,waitMs:10,send:packet=>transport(packet,true)})
await old.append({},batch.batchId,batch.events.map(row=>row.kind==="snapshot" ? {...row,snapshot:{issues:row.issues}} : row))
await old.drain()
assert.equal((await store().get("edge-native-index"))["edge-native-index"].pending.length,1)
now=20
const restarted=factory({local:store(),clock:()=>now,waitMs:10,send:packet=>transport(packet,false)})
await restarted.drain()
const index=(await store().get("edge-native-index"))["edge-native-index"]
assert.equal(index.pending.length,0)
assert.equal(index.lastReceipt,receipt)
console.log(JSON.stringify({spoolPersisted:true,ackLostAfterCommit:true,hostProcessRestart:true,identicalReceipt:true,spoolSettled:true}))
