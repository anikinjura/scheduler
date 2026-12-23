/* Exact historical source replay, not an actual browser process/cache test. */
import assert from "node:assert/strict"
import {execFileSync} from "node:child_process"
import vm from "node:vm"
import {webcrypto} from "node:crypto"
const source=(commit,file)=>execFileSync("git",["show",`${commit}:tools/edge-turnover/shift/${file}.js`],{encoding:"utf8"})
const old="34e8b609f70c54bbf5eac938e14752db08e86526", next="0e2898ef233c08b38e5f40029a6179e294f62134"
const now=Date.parse("2026-12-22T18:15:00Z"), at=new Date(now-60000).toISOString()
const runtime={getManifest:()=>({version:"0.11.0"})}
const db={"event-ordinary":vm.runInNewContext(source(next,"signals")+"\ntagJournalEvent({at:"+JSON.stringify(at)+",kind:'control'})",{chrome:{runtime}}),
  "event-legacy-snapshot":{at,kind:"snapshot"},"event-legacy-receipt":{at,kind:"snapshot-batch"}}
const event={addListener(){}}
let doc
const chrome={runtime:{...runtime,onInstalled:event,onStartup:event},alarms:{onAlarm:event},
  storage:{local:{get:async()=>structuredClone(db),set:async updates=>Object.assign(db,updates)}},
  downloads:{download:async({url})=>{doc=JSON.parse(decodeURIComponent(url.split(",")[1]));return 1}}}
const run=vm.runInNewContext(source(old,"signals")+"\n"+source(old,"daily")+"\nexportDays",{chrome,crypto:webcrypto,TextEncoder})
await run(now)
assert.equal(doc.version,11)
assert.ok(!("exporterBuild" in doc)&&!("eventBuilds" in doc))
assert.deepEqual(doc.events.filter(r=>r._captureBuild).map(r=>[r.kind,r._captureBuild]),[["control","0.11.0"]])
assert.deepEqual(doc.events.filter(r=>!r._captureBuild).map(r=>r.kind).sort(),["snapshot","snapshot-batch"])
console.log("Exact old exporter + new ordinary capture reproduces mixed shape; actual MV3 cause unproven")
