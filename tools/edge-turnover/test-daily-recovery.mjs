/* Issue #4 review: model actual daily.js and browser download conflicts.
 * Synthetic events, files, download status and failures only. */
import assert from "node:assert/strict"
import {readFileSync} from "node:fs"
import vm from "node:vm"
import {webcrypto} from "node:crypto"
const source = name=>readFileSync(new URL("shift/"+name+".js",import.meta.url),"utf8")
const t=Date.parse("2026-12-22T18:15:00Z"), dayMs=86400000
const marker="export-2026-12-22", filename="PVZ-Diagnostics/pvz-shift-2026-12-22.json"
const build=JSON.parse(readFileSync(new URL("shift/manifest.json",import.meta.url))).version
const original={id:17,hash:"original",count:2,complete:true,exporterBuild:"0.11.0"}
const row=i=>({at:new Date(t-60000+i).toISOString(),kind:"control",sequence:i})
const listener={addListener(){}}
function harness(initial=original) {
  const db={"event-1":row(1),"event-2":row(2)}, originals=new Map([[filename,"ORIGINAL"]]), attempts=[], items=new Map()
  if(initial) db[marker]=structuredClone(initial)
  let rejectStore=false
  const local={async get(){return structuredClone(db)},async set(updates){
    if(rejectStore && Object.hasOwn(updates,marker)){rejectStore=false;throw Error("marker write interrupted")}
    Object.assign(db,structuredClone(updates))
  },async remove(keys){for(const k of keys) delete db[k]}}
  const downloads={async search({id}){const item=items.get(id);return item?[structuredClone(item)]:[]},
    async download({filename,conflictAction,url}) {
      let chosen=filename
      if(conflictAction==="uniquify"){
        let n=1;while(originals.has(chosen))chosen=filename+"-"+n++
      }
      const id=100+attempts.length, item={id,state:"in_progress",exists:true,filename:chosen}
      originals.set(chosen,JSON.parse(decodeURIComponent(url.split(",")[1])))
      items.set(id,item);attempts.push({id,conflictAction,filename:chosen});return id
    }}
  const chrome={storage:{local},downloads,alarms:{onAlarm:listener},runtime:{onInstalled:listener,onStartup:listener,getManifest:()=>({version:build})}}
  return {db,attempts,items,originals,start:()=>vm.runInNewContext(source("signals")+"\n"+source("daily")+"\nexportDays",{chrome,crypto:webcrypto,TextEncoder}),
    latest(){return items.get(attempts.at(-1).id)},rejectNextStore(){rejectStore=true},
    protected(){assert.equal(originals.get(filename),"ORIGINAL");assert.ok(attempts.every(a=>a.conflictAction==="uniquify"))}}
}
// Primary reproducer: old completed export; retry interrupted after restart.
{
  const h=harness();let run=h.start()
  await run(t);assert.equal(h.attempts.length,1);h.protected()
  // In-progress does not launch a new attempt.
  await run(t+300000);assert.equal(h.attempts.length,1)
  h.latest().state="interrupted";run=h.start()
  await run(t+600000);assert.equal(h.attempts.length,2);h.protected()
  assert.deepEqual(h.db[marker].lastComplete,{id:17,hash:"original",count:2,exporterBuild:"0.11.0"})
  // Missing history and completed download whose file no longer exists.
  h.items.delete(h.attempts.at(-1).id);await h.start()(t+900000)
  assert.equal(h.attempts.length,3);h.protected()
  Object.assign(h.latest(),{state:"complete",exists:false});await h.start()(t+1200000)
  assert.equal(h.attempts.length,4);h.protected()
  Object.assign(h.latest(),{state:"complete",exists:true});await h.start()(t+1500000)
  assert.equal(h.attempts.length,4);assert.equal(h.db[marker].complete,true)
  assert.ok(!("lastComplete" in h.db[marker]))
  // A later update to yesterday's export is a new unique file, not overwrite.
  h.db["event-3"]=row(3);await h.start()(t+dayMs)
  assert.equal(h.attempts.length,5);h.protected()
  assert.equal(h.db[marker].lastComplete.id,h.attempts[3].id)
  h.latest().state="interrupted";delete h.db["event-3"]
  await h.start()(t+dayMs+300000);assert.equal(h.attempts.length,5);h.protected()
  assert.match(h.db.exportStatus,/журнал неполный/)
}
// A truncation after the first failed attempt must not bypass the row-count floor.
{
  const h=harness();await h.start()(t);h.latest().state="interrupted";delete h.db["event-2"]
  await h.start()(t+300000);assert.equal(h.attempts.length,1);h.protected()
  assert.match(h.db.exportStatus,/журнал неполный/);assert.equal(h.db[marker].lastComplete.count,2)
  h.db["event-2"]=row(2);await h.start()(t+600000);assert.equal(h.attempts.length,2);h.protected()
}
// A legacy pending marker (0.11.1) lacks lastComplete. Never overwrite an
// existing file, even when the previous complete receipt cannot be reconstructed.
{
  const h=harness({id:56,hash:"pending",count:2,exporterBuild:"0.11.1"})
  delete h.db["event-2"];await h.start()(t);assert.equal(h.attempts.length,0);h.protected()
  h.db["event-2"]=row(2);await h.start()(t+300000);assert.equal(h.attempts.length,1);h.protected()
}
// Historic completed marker from 0.10.1 had no exporterBuild property.
{
  const {exporterBuild,...unstamped}=original
  const h=harness(unstamped);await h.start()(t);assert.equal(h.db[marker].lastComplete.exporterBuild,null)
  h.latest().state="interrupted";delete h.db["event-2"];await h.start()(t+300000)
  assert.equal(h.attempts.length,1);h.protected()
}
// Crash between the download call and storage write: marker absent, existing
// file unknown to the journal. Both initial and retry attempts must uniquify.
{
  const h=harness(null);h.rejectNextStore();await assert.rejects(h.start()(t),/marker write interrupted/)
  assert.equal(h.db[marker],undefined);await h.start()(t+300000)
  assert.equal(h.attempts.length,2);h.protected()
}
console.log("Interrupted/missing downloads, restart, count floor, late update and crash-safe unique filenames PASS")
