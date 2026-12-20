import assert from "node:assert/strict"
import {readFileSync} from "node:fs"
import vm from "node:vm"
import {webcrypto} from "node:crypto"
const source = ["snapshots.js","snapshot-store.js"].map(f=>readFileSync(new URL("shift/"+f,import.meta.url),"utf8")).join("\n")
const {createSnapshotStore,pvzExtractSnapshots} = vm.runInNewContext(source+";({createSnapshotStore,pvzExtractSnapshots})",{crypto:webcrypto,TextEncoder,setTimeout})
const row = {postingId:"123",price:240,currencyCode:"RUB"}
const context = {tabId:1,page:webcrypto.randomUUID(),area:"выдача"}
const message = (rows=[row]) => ({source:"orders",rows,detected:rows.length,rejected:0,reasons:{},batchId:webcrypto.randomUUID()})
const storage = () => {
 const db = {}
 return {db,async get(){return structuredClone(db)},async set(data){Object.assign(db,structuredClone(data))},async remove(keys){for(const k of Array.isArray(keys)?keys:[keys])delete db[k]}}
}
function harness() {
 const local=storage(),session=storage(),waits=[]
 let time=new Date("2026-12-20T12:00:00Z")
 const make=()=>createSnapshotStore({local,session,tabKey:async()=>"tab-1",clock:()=>time,wait:async ms=>waits.push(ms)})
 return {local,session,waits,make,setTime:t=>{time=new Date(t)}}
}
const events=h=>Object.values(h.local.db)
const snapshots=h=>events(h).filter(e=>e.kind==="snapshot")
const batches=h=>events(h).filter(e=>e.kind==="snapshot-batch")
function balance(a) {assert.equal(a.detected,a.saved+a.duplicates+a.rejected+a.failed+a.skipped)}
{
 const h=harness(),store=h.make()
 await Promise.all([store.submit(message(),context),store.submit(message(),{...context,tabId:2})])
 assert.equal(snapshots(h).length,1);assert.deepEqual(batches(h).map(e=>e.duplicates).sort(),[0,1])
 for(const b of batches(h)) balance(b)
 const restart=h.make();await restart.submit(message(),context)
 assert.equal(snapshots(h).length,1)
 h.setTime("2026-12-20T21:00:00Z");await restart.submit(message(),context)
 assert.equal(snapshots(h).length,2,"new Moscow day")
}
{
 const h=harness();let failures=2
 const set=h.local.set
 h.local.set=async updates=>{if(failures-->0)throw Error("temporary");return set(updates)}
 assert.equal((await h.make().submit(message(),context)).ok,true)
 assert.equal(batches(h)[0].attempts,3);assert.deepEqual(h.waits,[150,600]);assert.equal(snapshots(h).length,1)
}
{
 const h=harness();let failures=1
 const set=h.local.set
 h.local.set=async updates=>{await set(updates);if(failures-->0)throw Error("reply lost after write")}
 await h.make().submit(message(),context)
 assert.equal(snapshots(h).length,1);assert.equal(batches(h)[0].saved,1);assert.equal(batches(h)[0].duplicates,0)
}
{
 const h=harness(),m=message(),set=h.local.set
 h.local.set=async()=>{throw Error("full")}
 assert.equal((await h.make().submit(m,context)).reason,"storage-write")
 assert.equal(events(h).length,0)
 const failure=Object.values(h.session.db)[0];balance(failure);assert.equal(failure.failed,1);assert.equal(failure.reasons["storage-write"],1)
 // Reprocess the same batch after a worker restart: local success replaces the failure receipt.
 h.local.set=set;assert.equal((await h.make().submit(m,context)).ok,true)
 assert.equal(Object.keys(h.session.db).length,0);assert.equal(snapshots(h).length,1)
}
{
 const h=harness();let failures=2;const get=h.local.get
 h.local.get=async()=>{if(failures-->0)throw Error("read unavailable");return get()}
 assert.equal((await h.make().submit(message(),context)).ok,true);assert.equal(h.waits.length,2)
}
{
 const h=harness();h.local.db.paused=true
 await h.make().submit(message(),context)
 assert.equal(snapshots(h).length,0);assert.equal(batches(h)[0].skipped,1);balance(batches(h)[0])
}
{
 const h=harness()
 for(let i=0;i<2000;i++)h.local.db['event-snapshot-2026-12-20-'+i]={}
 assert.equal((await h.make().submit(message(),context)).reason,"daily-limit")
 const b=batches(h)[0];balance(b);assert.equal(b.failed,1);assert.equal(b.reasons['daily-limit'],1)
}
{
 const h=harness(),store=h.make();let unlock
 const gate=new Promise(r=>{unlock=r});const get=h.local.get
 h.local.get=async()=>{await gate;return get()}
 const jobs=Array.from({length:20},()=>store.submit(message(),context))
 assert.equal((await store.submit(message(),context)).reason,"queue-limit")
 unlock();await Promise.all(jobs)
 const failure=Object.values(h.session.db).find(e=>e.reasons?.['queue-limit'])
 balance(failure);assert.equal(failure.failed,1);assert.equal(snapshots(h).length,1)
}
{
 const h=harness(),store=h.make()
 const extracted=pvzExtractSnapshots({postings:[{id:123,price:240,currencyCode:"RUB",items:[null]},{id:456,price:null,currencyCode:"RUB"}]},"orders")
 await store.submit({...message(),...extracted},context)
 const b=batches(h)[0];balance(b);assert.equal(b.saved,1);assert.equal(b.rejected,1);assert.equal(b.partial,1)
 assert.equal(snapshots(h)[0].completeness,"partial")
}
console.log("Snapshot queue checks OK: concurrency, restart, midnight, partial/rejected data, retries, uncertain writes, persistent failure, pause, daily/queue limits")
