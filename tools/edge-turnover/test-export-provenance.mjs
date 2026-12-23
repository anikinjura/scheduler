import assert from "node:assert/strict"
import {readFileSync} from "node:fs"
import vm from "node:vm"

const src = file=>readFileSync(new URL("shift/"+file,import.meta.url),"utf8")
const build=JSON.parse(src("manifest.json")).version
const nodes = new Map()
const data={
  "event-older":{kind:"control",at:"2026-12-21T18:00:00Z"},
  "event-current":{kind:"control",at:"2026-12-21T18:05:00Z",_captureBuild:build}
}
let blob, downloaded, worker={loaded:build,manifest:build,dailyProtocol:2,snapshotProtocol:2}
const chrome={runtime:{getManifest:()=>({version:build}),sendMessage:async m=>m==="edge-export-build"?worker:null},
  storage:{local:{get:async()=>data}}}
const document={
  getElementById(id){if(!nodes.has(id)) nodes.set(id,{style:{}});return nodes.get(id)},
  createElement(){return {click(){downloaded=this.download}}}
}
const run=vm.runInNewContext(src("signals.js")+"\n"+src("popup.js")+"\nrefresh",
  {chrome,document,Blob,URL:{createObjectURL(b){blob=b;return "blob:test"},revokeObjectURL(){}},
  setTimeout(){}});
await run()
assert.match(nodes.get("build").textContent,new RegExp(build.replaceAll(".","\\.")))
assert.match(nodes.get("capture").textContent,/За сегодня/)
assert.doesNotMatch(nodes.get("build").textContent,/перезагрузите/)
worker={loaded:build,manifest:build,dailyProtocol:null,snapshotProtocol:2}
await run()
assert.match(nodes.get("build").textContent,/перезагрузите/)
worker=null
await run()
assert.match(nodes.get("build").textContent,/перезагрузите/)
assert.doesNotMatch(nodes.get("capture").textContent,/0\.10\.1/)
await nodes.get("save").onclick()
assert.equal(downloaded,"pvz-shift-v11.json")
const exported=JSON.parse(await blob.text())
assert.equal(exported.version,11)
assert.equal(exported.exporterBuild,build)
assert.deepEqual(exported.eventBuilds,[null,build])
assert.ok(exported.events.every(e=>!("_captureBuild" in e)))
console.log("manual export and popup provenance OK")
