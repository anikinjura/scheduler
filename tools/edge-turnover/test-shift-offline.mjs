/* Issue #3 deterministic synthetic shift. No live browser, marketplace, network, or original export. */
import assert from "node:assert/strict"
import vm from "node:vm"
import {readFileSync,mkdtempSync,rmSync} from "node:fs"
import {tmpdir} from "node:os"
import {join} from "node:path"
import {fileURLToPath} from "node:url"
import {spawn,spawnSync} from "node:child_process"
import {once} from "node:events"
import {webcrypto as crypto} from "node:crypto"

const repo=fileURLToPath(new URL("../../",import.meta.url))
const python=process.env.PYTHON || "python3"
const clone=value=>value===undefined ? undefined : JSON.parse(JSON.stringify(value))
const sources=["snapshots","snapshot-store","spool","native-client"]
const api=vm.runInNewContext(sources.map(f=>readFileSync(new URL("shift/"+f+".js",import.meta.url),"utf8")).join("\n")+
  "\n({pvzExtractSnapshots,createSnapshotStore,createEdgeSpool,createNativeClient})",
  {crypto,TextEncoder,structuredClone:clone,setTimeout,clearTimeout})
const indexKey="edge-native-index"
const id=n=>"00000000-0000-4000-8000-"+String(n).padStart(12,"0")
const start=Date.parse("2026-12-21T06:00:00.000Z")
const quick=process.argv.includes("--quick")
const regular=quick?47:4475, limit=quick?40:4000
const receipts=26, expected=85
const PY=`
from contextlib import closing
import json
from pathlib import Path
import sqlite3
import sys
from scheduler_runner.tasks.edge_capture.ingress import Scope
from scheduler_runner.tasks.edge_capture.store import migrate
from scheduler_runner.tasks.edge_capture.native_host import open_config, serve_one
from scheduler_runner.tasks.reports.storage.kpi_sqlite_store import KPIStore, migrate_camera_schema
from scheduler_runner.tasks.reports.kpi_contract import load_profile
mode, root = sys.argv[1:]
root=Path(root).resolve()
db=root/"agent.sqlite"
conf=root/"native.json"
origin="chrome-extension://"+("a"*32)+"/"
scope=Scope("agent","point","profile")
if mode=="init":
    writer=KPIStore(db,state_root=root,mode="test",agent_code=scope.agent,
        profile=load_profile(Path("docs/kpi-agent/contracts/profile-v1.json")))
    migrate_camera_schema(writer,root/"v1.sqlite")
    for version in (3,4,5):
        migrate(writer,scope,root/f"v{version-1}.sqlite",target_version=version)
    conf.write_text(json.dumps(dict(mode="test",origin=origin,db=str(db),stateRoot=str(root),
                                    agent=scope.agent,point=scope.point,profile=scope.profile)))
elif mode=="native":
    edge=open_config(conf,origin)
    # Loop only in this test harness; actual framed handler and SQLite are unchanged.
    while sys.stdin.buffer.peek(1):
        if serve_one(sys.stdin.buffer,sys.stdout.buffer,lambda:edge):
            raise SystemExit(2)
else:
    with closing(sqlite3.connect(db)) as conn:
        counts={key:conn.execute("SELECT COUNT(*) FROM "+key).fetchone()[0] for key in
            ("edge_diagnostic","edge_capture_receipt","edge_price_observation","edge_price_provenance",
             "edge_ingress_receipt","outbox")}
        counts["sources"]=dict(conn.execute("SELECT source,COUNT(*) FROM edge_price_observation GROUP BY source"))
        amounts=[json.loads(row[0]) for row in conn.execute("SELECT semantics FROM edge_price_observation")]
        counts["components"]=sum(len(row["prices"]) for row in amounts)
        counts["exactMinor"]=sum(type(price["minor"]) is int for row in amounts for price in row["prices"])
        print(json.dumps(counts))
`
const bytes=v=>Buffer.byteLength(JSON.stringify(v),"utf8")
const cost=(k,v)=>Buffer.byteLength(k,"utf8")+bytes(v)
function storage() {
  const values=new Map()
  let used=0
  const size=keys=>keys===null ? used : (Array.isArray(keys)?keys:[keys])
    .reduce((n,k)=>n+(values.has(k)?cost(k,values.get(k)):0),0)
  return {
    values,size, QUOTA_BYTES:10*1024*1024, capacity:10*1024*1024, shrinkOnSet:null,
    async get(keys) {
      const names=keys===null ? [...values.keys()] : Array.isArray(keys)?keys:[keys]
      return Object.fromEntries(names.filter(k=>values.has(k)).map(k=>[k,clone(values.get(k))]))
    },
    async getBytesInUse(keys){return size(keys)},
    async set(writes) {
      if(this.shrinkOnSet) this.shrinkOnSet(writes)
      const entries=Object.entries(writes)
      const next=used-size(Object.keys(writes))+entries.reduce((n,[k,v])=>n+cost(k,v),0)
      if(next>this.capacity)throw Error("QUOTA_BYTES quota exceeded")
      for(const [k,v] of entries)values.set(k,clone(v))
      used=next
    },
    async remove(keys) {
      for(const k of Array.isArray(keys)?keys:[keys]) {
        if(values.has(k))used-=cost(k,values.get(k))
        values.delete(k)
      }
    },
  }
}
function diagnostics(i,now) {
  return {kind:"http",at:new Date(now).toISOString(),area:"выдача",sequence:i+1,
    signal:"выдача/list",method:"GET",status:200,completedAt:1,tab:id(4800),page:id(4801),visible:true}
}
function raw(group) {
  if(group===25)return {article:{articleType:"ArticlePosting",id:8801,priceInCurrency:55.01,currencyCode:"RUB",statusGroup:"Success"}}
  return {postings:Array.from({length:group<9?4:3},(_,i)=>{
    const exemplars=[{id:100,price:0.01,currencyCode:"RUB"}]
    if((group===0 || group===1) && i===0)exemplars.push({id:101,price:0.02,currencyCode:"RUB"})
    return {id:10000+10*group+i,orderId:20000+group,price:15.01,currencyCode:"RUB",
      items:[{id:300,price:.03,currencyCode:"RUB",exemplars}]}
  })}
}
function collector(local,session,spool,clock) {
  return api.createSnapshotStore({local,session,tabKey:async()=>id(4800),clock:()=>new Date(clock()),wait:async()=>{},
    publish:(updates,key,rows)=>spool.append(updates,key,rows,2)})
}
const byKind=(local,kind)=>[...local.values].filter(([k,v])=>k.startsWith("event-") && v.kind===kind)
async function submit(writer,group) {
  const source=group===25 ? "full-info":"orders"
  return writer.submit({...api.pvzExtractSnapshots(raw(group),source),source,batchId:id(5000+group)},
    {tabId:1,page:id(4801),area:"выдача"})
}
const run=(mode,dir)=>{
  const p=spawnSync(python,["-B","-c",PY,mode,dir],{cwd:repo,encoding:"utf8",timeout:30000})
  assert.equal(p.status,0,p.stderr || p.error?.message)
  return p.stdout
}
function startHost(dir){
  const child=spawn(python,["-B","-c",PY,"native",dir],{cwd:repo,stdio:["pipe","pipe","inherit"]})
  const done=once(child,"exit")
  const iter=child.stdout[Symbol.asyncIterator]()
  let buffer=Buffer.alloc(0)
  async function need(n) {
    while(buffer.length<n) {
      const part=await iter.next()
      if(part.done)throw Error("native host exited")
      buffer=Buffer.concat([buffer,part.value])
    }
  }
  return {
    async request(request) {
      const raw=Buffer.from(JSON.stringify(request)), size=Buffer.alloc(4)
      size.writeUInt32LE(raw.length)
      await new Promise((ok,fail)=>child.stdin.write(Buffer.concat([size,raw]),err=>err?fail(err):ok()))
      await need(4)
      const n=buffer.readUInt32LE()
      assert.ok(n>0 && n<16384)
      await need(n+4)
      const ack=JSON.parse(buffer.subarray(4,n+4))
      buffer=buffer.subarray(n+4)
      return ack
    },
    async stop(){
      child.stdin.end()
      const [code]=await done
      assert.equal(code,0)
    },
    kill:()=>child.kill(),
  }
}
async function replay(dir) {
  run("init",dir)
  const local=storage(),session=storage()
  let now=start, host=null, enabled=false, calls=0, dropped=null, duplicate=null, retransmit=false
  const clock=()=>now
  const send=api.createNativeClient(async request=>{
    calls++
    if(!host)throw Error("host unavailable")
    const ack=await host.request(request)
    if(request.batch.ingressVersion===2 && dropped===null) {
      assert.equal(ack.status,"accepted")
      dropped={raw:JSON.stringify(request),receipt:ack.receiptId,batch:request.batch.batchId}
      throw Error("opaque failure after durable commit")
    }
    if(dropped && request.batch.batchId===dropped.batch) {
      assert.equal(ack.status,"duplicate")
      assert.equal(ack.receiptId,dropped.receipt)
      assert.equal(JSON.stringify(request),dropped.raw)
      duplicate=ack.receiptId
      retransmit=true
    }
    return ack
  })
  const build=(options={})=>api.createEdgeSpool({local,clock,send,limit,authorize:async()=>({general:enabled,prices:enabled}),...options})
  let spool=build()
  await spool.drain()
  assert.equal(calls,0,"transfer is off by default")
  enabled=true
  // Worst-case group ordering: 4475 one-event diagnostic packets, then batch
  // groups with 85 observations; no real sequence/tabs/endpoints are reproduced.
  for(let i=0;i<regular;i++){
    now=start+i*7500
    const row=diagnostics(i,now), key=id(i+1)
    const result=await spool.append({["event-"+key]:row},key,[row],1)
    assert.equal(result.status,i<limit?"pending":"overflow")
    if(i===0)await spool.drain()
  }
  assert.ok(calls>0)
  const writer=collector(local,session,spool,clock)
  for(let group=0;group<receipts;group++){
    now+=1000
    const outcome=await submit(writer,group)
    assert.ok(outcome.ok)
    assert.equal(outcome.nativeStatus,"deferred")
  }
  const offline=clone(local.values.get(indexKey))
  assert.equal(offline.pending.length,limit)
  assert.equal(offline.deferred.length,expected)
  assert.equal(offline.manualCount,0)
  const journal=Object.fromEntries(["http","snapshot-batch","snapshot"].map(k=>[k,byKind(local,k).length]))
  assert.deepEqual(journal,{"http":regular,"snapshot-batch":receipts,"snapshot":expected})
  assert.equal(byKind(local,"snapshot").every(([,v])=>v.accounting==="unconfirmed"),true)
  assert.equal(byKind(local,"snapshot-batch").every(([,v])=>v.saved+v.duplicates+v.failed+v.rejected+v.skipped===v.detected),true)
  assert.equal(session.values.size,0)
  now+=120000
  host=startHost(dir)
  try {
    spool=build()
    for(let i=0;i<160 && !dropped;i++)await spool.drain()
    assert.ok(dropped,"expected to lose a priced ACK after SQLite commit")
    assert.equal(local.values.get(indexKey).pending.some(e=>e.key.endsWith(dropped.batch)),true)
    await host.stop()
    host=startHost(dir)
    spool=build()
    now+=120000
    for(let i=0;i<160;i++){
      const state=local.values.get(indexKey)
      if(!state.pending.length && !state.deferred.length)break
      await spool.drain()
    }
    assert.equal(retransmit,true)
    assert.ok(duplicate)
    const drained=local.values.get(indexKey)
    assert.equal(drained.pending.length,0)
    assert.equal(drained.deferred.length,0)
    assert.equal(drained.bytes,0)
    assert.equal(drained.manualCount,0)
    const sqlite=JSON.parse(run("stats",dir))
    assert.deepEqual(sqlite,{
      edge_diagnostic:limit,edge_capture_receipt:0,edge_price_observation:85,edge_price_provenance:85,
      edge_ingress_receipt:limit+expected,outbox:0,sources:{orders:84,"full-info":1},components:255,exactMinor:255,
    })
    await host.stop()
    host=null
    return {journal,offline:{pending:offline.pending.length,deferred:offline.deferred.length},
      journalOnly:{diagnostics:regular-sqlite.edge_diagnostic,captureReceipts:receipts-sqlite.edge_capture_receipt,prices:0},
      sqlite,lostAckRetriedWithoutNewReceipt:retransmit}
  }finally{if(host)host.kill()}
}
async function quota() {
  // Error race: another browser allocation leaves room only for journal rows.
  const local=storage(),session=storage()
  const gate=async()=>({general:true,prices:true})
  const neverSend=()=>{throw Error("nothing should be delivered under quota")}
  const build=()=>api.createEdgeSpool({local,clock:()=>start,authorize:gate,send:neverSend})
  const spool=build()
  await local.set({[indexKey]:{pending:[],bytes:0,overflow:0,lastReceipt:null,deferred:[],manualCount:0}})
  local.shrinkOnSet=writes=>{
    if(!Object.keys(writes).some(k=>k.startsWith("edge-native-packet-")))return
    const journal=Object.entries(writes).filter(([k])=>k.startsWith("event-"))
    local.capacity=local.size(null)+journal.reduce((n,[k,v])=>n+cost(k,v),0)
    local.shrinkOnSet=null
  }
  const outcome=await submit(collector(local,session,spool,()=>start),25)
  assert.equal(outcome.ok,true)
  assert.equal(outcome.nativeStatus,"manual_json")
  assert.equal(spool.transient(),"manual_json")
  const journal=byKind(local,"snapshot").length
  assert.equal(journal,1)
  await build().drain()
  const state=local.values.get(indexKey)
  assert.equal(state.pending.length,0)
  assert.equal(state.deferred.length,0)
  return {journal,notDelivered:journal,persistedManualCounter:state.manualCount,
    explicitResult:outcome.nativeStatus,pending:state.pending.length,deferred:state.deferred.length}
}
const dir=mkdtempSync(join(tmpdir(),"edge-shift-synthetic-"))
try {
  console.log(JSON.stringify({shift:await replay(dir),quota:await quota(),mode:quick?"quick":"full",platform:process.platform,
    nativeBrowserHostRegistrationVerified:false}))
} finally{rmSync(dir,{recursive:true,force:true})}
