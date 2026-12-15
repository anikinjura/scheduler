import assert from "node:assert/strict"
import vm from "node:vm"
import {readFileSync} from "node:fs"
const {operation,label,shiftStats} = vm.runInNewContext(
  readFileSync(new URL("shift/signals.js", import.meta.url),"utf8") + "\n;({operation,label,shiftStats})", {URL})
const root = "https://turbo-pvz.ozon.ru/api2/"
assert.equal(operation(root+"giveout/reject/1234?orderId=123"),"отказ/прочее")
assert.equal(operation(root+"returns-from-customer/scan/1234"),"приём возврата/scan")
assert.equal(operation(root+"article-tracking/Entity/full-info?foo=123"),"Entity/full-info")
assert.equal(operation(root+"login"),undefined)
assert.equal(operation("https://example.org/api2/order"),undefined)
assert.equal(label("Выдача завершена"),"сообщение о выдаче")
assert.equal(label("Покупатель 12345"),undefined)
const e = {tab:"a",page:"a",at:"2026-12-15T10:00:00Z",area:"выдача",sequence:1,kind:"ui",signal:"примерка"}
const http = {...e,sequence:2,kind:"http",method:"POST",signal:"выдача/confirm",status:429}
const stats = shiftStats([http,{...e,tab:"b"},{...http,kind:"timing"},e,
  {...e,at:"2026-12-15T10:05:00Z",sequence:3}])
assert.equal(stats.http["POST выдача/confirm 429"],1)
assert.deepEqual(Object.keys(stats.transitions),["выдача · примерка → выдача · выдача/confirm"])
