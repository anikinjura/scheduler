import assert from "node:assert/strict"
import {readFileSync} from "node:fs"
import vm from "node:vm"
const {pvzExtractSnapshots:extract,pvzSnapshot:normalize} = vm.runInNewContext(
  readFileSync(new URL("shift/snapshots.js",import.meta.url),"utf8")+";({pvzExtractSnapshots,pvzSnapshot})")
const clean = value => JSON.parse(JSON.stringify(value))
const p = {id:551782744865000,orderId:123,price:240,currencyCode:"RUB",customer:{phone:"secret"},
  items:[{id:2,price:240,currencyCode:"RUB",name:"private-name",exemplars:[
    {id:4,price:120,currencyCode:"RUB"},{id:3,price:120,currencyCode:"RUB"}]}]}
const result = clean(extract({postings:[p]},"orders"))
assert.equal(result.rejected,0)
assert.deepEqual(clean(extract({postings:[{...p,items:[{...p.items[0],exemplars:[...p.items[0].exemplars].reverse()}]}]},"orders")),result)
assert.equal(result.rows[0].price,240) // Do not multiply by exemplars or add price levels.
assert.equal(result.rows[0].postingId,"551782744865000")
assert.deepEqual(result.rows[0].items[0].exemplars.map(e=>e.id),["3","4"])
assert.doesNotMatch(JSON.stringify(result),/secret|private-name|customer|phone|name/)
assert.equal(extract({postings:[{...p,price:null}]},"orders").rejected,1)
assert.equal(extract({postings:[{...p,id:Number.MAX_SAFE_INTEGER+1}]},"orders").rejected,1)
assert.equal(extract({postings:[{...p,currencyCode:"USD"}]},"orders").rejected,1)
assert.equal(extract({postings:Array(101).fill(p)},"orders").rejected,1)
assert.equal(extract({postings:[{...p,price:0}]},"orders").rows[0].price,0)
assert.equal(extract({postings:[null]},"orders").rejected,1)
assert.throws(()=>normalize({postingId:"123",price:NaN,currencyCode:"RUB"}))
assert.equal(extract({article:{id:123,articleType:"ArticleBoxTransit",priceInCurrency:160,currencyCode:"RUB"}},"full-info").rows.length,0)
const card = {article:{id:123,articleType:"ArticlePosting",priceInCurrency:209.61,paymentAmount:811,currencyCode:"RUB",statusGroup:"Success"}}
assert.deepEqual(clean(extract(card,"full-info").rows[0]),{postingId:"123",price:209.61,currencyCode:"RUB",statusGroup:"Success"})
assert.equal(extract(card,"orders").rows.length,0)
console.log("Snapshot unit checks OK")
