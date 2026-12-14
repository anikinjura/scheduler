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
