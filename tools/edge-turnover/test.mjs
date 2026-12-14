import assert from "node:assert/strict"
import { category, schema } from "./panel/schema.mjs"
assert.equal(category("https://turbo-pvz.ozon.ru/api2/reports/give_out/logV2?search=secret"), "выдача")
assert.equal(category("https://other.example/api2/order"), undefined)
assert.equal(category("https://turbo-pvz.ozon.ru/api2/login"), undefined)
const result = schema({article:{priceInCurrency:240, exemplars:[{exemplarId:123,isReturned:false}]},
  customer:{id:99}, "private-key":{postingId:42}, token:"secret"})
assert.deepEqual(result, ["$.*.postingId number","$.article object","$.article.exemplars array",
  "$.article.exemplars[] object","$.article.exemplars[].exemplarId number",
  "$.article.exemplars[].isReturned boolean","$.article.priceInCurrency number"].sort())
assert.throws(()=>schema(Array(5001).fill(1)))
import {source} from "./panel/schema.mjs"
assert.equal(source("https://turbo-pvz.ozon.ru/api2/article-tracking/Entity/full-info?entityId=123"),"Entity/full-info")
assert.equal(source("https://turbo-pvz.ozon.ru/api2/order/123/confirm"),"order/confirm")
assert.deepEqual(schema({exemplarName:"secret",refundAmount:120}), ["$.exemplarName string","$.refundAmount number"])
import {monetaryFields} from "./panel/schema.mjs"
const base = "https://turbo-pvz.ozon.ru/api2/"
assert.equal(category(base+"giveout/reject"),"отказ")
assert.equal(category(base+"returns-from-customer/scan"),"возврат от покупателя")
assert.equal(category(base+"return/info"),"возврат (тип не уточнён)")
assert.equal(source(base+"returns-from-customer/987654/scan?secret=123"),"returns-from-customer/scan")
const paths = schema({originalPostingId:123,returnItems:[{itemPrice:155}],itemPrice:155,
  customer:{paymentAmount:99},barcode:"secret",refundAmount:0})
assert.deepEqual(monetaryFields(paths),["itemPrice","refundAmount"])
assert.ok(paths.includes("$.originalPostingId number"))
assert.ok(!/secret|987654|155|123/.test(JSON.stringify(paths)))
