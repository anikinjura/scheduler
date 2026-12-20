import assert from "node:assert/strict"
import vm from "node:vm"
import {readFileSync} from "node:fs"
const make=vm.runInNewContext(readFileSync(new URL("shift/native-client.js",import.meta.url),"utf8")+
  "\ncreateNativeClient",{setTimeout,clearTimeout})
const batch={batchId:"id"}
assert.equal((await make(()=>Promise.reject())(batch)).status,"retry")
assert.equal((await make(()=>new Promise(()=>{}),{timeoutMs:3})(batch)).status,"retry")
for(const result of [
  {protocolVersion:2,batchId:"id",status:"accepted",receiptId:"a".repeat(32)},
  {protocolVersion:1,batchId:"other",status:"accepted",receiptId:"a".repeat(32)},
  {protocolVersion:1,batchId:"id",status:"accepted"}
]) assert.equal((await make(()=>result)(batch)).status,"retry")
assert.equal((await make(()=>({protocolVersion:1,batchId:"id",status:"duplicate",receiptId:"a".repeat(32)}))(batch)).status,"acked")
assert.equal((await make(()=>({protocolVersion:1,batchId:"id",status:"rejected"}))(batch)).status,"blocked")
console.log("Native client: unavailable, timeout, malformed/foreign ACK and positive replay PASS")
