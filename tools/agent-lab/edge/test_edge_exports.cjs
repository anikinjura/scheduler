const {readFileSync} = require("node:fs");
const vm = require("node:vm");
const {webcrypto} = require("node:crypto");
const {test} = require("node:test");
const assert = require("node:assert/strict");
const code = f => readFileSync(new URL("./edge-shift/"+f,"file://"+__filename),"utf8");

test("manual and daily share stable IDs on legacy and new records, late daily replay remains safe", async () => {
  const id = "00000000-0000-4000-8000-000000000001";
  const next = "00000000-0000-4000-8000-000000000002";
  const first = {at:"2026-12-20T07:00:00.000Z",kind:"ui",area:"выдача",signal:"сообщение о выдаче",page:id,tab:id,sequence:1,visible:true};
  const data = {["event-"+id]:first};
  const exports = [];
  let manual;
  const elements = {};
  const chrome = {
    storage:{local:{get:async()=>structuredClone(data),set:async (d)=>Object.assign(data,structuredClone(d)),
      remove:async()=>{throw new Error("must not delete on download completion")}}},
    downloads:{download:async x=>exports.push(JSON.parse(decodeURIComponent(x.url.split(",")[1]))),
      search:async()=>[{state:"complete",exists:true}]},
    runtime:{onInstalled:{addListener(){}},onStartup:{addListener(){}}},
    alarms:{onAlarm:{addListener(){}}}
  };
  const ctx=vm.createContext({chrome,crypto:webcrypto,TextEncoder,Blob,setTimeout(){},
    document:{getElementById:k=>elements[k] ||= {},createElement:()=>({click(){}})},
    URL:{createObjectURL(blob){manual=blob;return "blob:test";}}
  });
  vm.runInContext(code("signals.js"),ctx);
  vm.runInContext(code("daily.js"),ctx);
  await vm.runInContext('exportDays(Date.parse("2026-12-20T18:14:59Z"))',ctx);
  assert.equal(exports.length,0);
  await vm.runInContext('exportDays(Date.parse("2026-12-20T18:15:00Z"))',ctx);
  assert.equal(exports[0].version,8);
  assert.equal(exports[0].events[0].eventId,id);
  await vm.runInContext(code("popup.js"),ctx);
  await elements.save.onclick();
  assert.equal(JSON.parse(await manual.text()).events[0].eventId,id);
  data["event-"+next]={...first,eventId:next,sequence:2,at:"2026-12-20T19:00:00.000Z"};
  await vm.runInContext('exportDays(Date.parse("2026-12-20T19:01:00Z"))',ctx);
  assert.deepEqual(exports[1].events.map(e=>e.eventId),[id,next]);
  await elements.save.onclick();
  assert.deepEqual(JSON.parse(await manual.text()).events.map(e=>e.eventId),[id,next]);
  await vm.runInContext('exportDays(Date.parse("2026-12-30T19:01:00Z"))',ctx);
  assert.equal(exports.length,2);
  assert.ok(data["event-"+id]);
});
