import assert from "node:assert/strict"
import {readFileSync} from "node:fs"
import vm from "node:vm"
import {webcrypto} from "node:crypto"

const t = Date.parse("2026-12-14T18:15:00Z")
const day = 86400000
const db = {"event-1":{at:new Date(t-60000).toISOString()}}
const local = {
  async get(){return structuredClone(db)},
  async set(data){Object.assign(db, structuredClone(data))},
  async remove(keys){for (const key of keys) delete db[key]}
}
const files = []
let state = "in_progress"
const downloads = {
  async search(){return [{state,exists:true}]},
  async download({url}) {
    files.push(JSON.parse(decodeURIComponent(url.split(",")[1])))
    return files.length
  }
}
const listener = {addListener(){}}
const chrome = {storage:{local},downloads,alarms:{onAlarm:listener},
  runtime:{onInstalled:listener,onStartup:listener}}
const run = vm.runInNewContext(readFileSync(new URL("shift/signals.js",import.meta.url),"utf8")+"\n"+readFileSync(new URL("shift/daily.js",import.meta.url),"utf8")+
  "\nexportDays", {chrome,crypto:webcrypto,TextEncoder})
await run(t-1)
assert.equal(files.length,0)
await run(t)
assert.equal(files[0].day,"2026-12-14")
await run(t+300000)
assert.equal(files.length,1)
state = "complete"
db["event-2"] = {at:new Date(t+60000).toISOString()}
await run(t+600000)
assert.equal(files.length,1)
db["event-snapshot-test"] = {kind:"snapshot",at:new Date(t+120000).toISOString(),accounting:"unconfirmed",snapshot:{postingId:"123",price:240,currencyCode:"RUB"}}
await run(t+day)
assert.equal(files[1].version,10)
assert.equal(files[1].events.length,3)
assert.equal(files[1].events.find(e=>e.kind==="snapshot").snapshot.price,240)
state = "interrupted"
await run(t+8*day)
assert.ok(db["event-1"])
assert.equal(files.length,3)
state = "complete"
await run(t+8*day)
assert.ok(!db["event-1"] && !db["event-2"] && !db["event-snapshot-test"])
