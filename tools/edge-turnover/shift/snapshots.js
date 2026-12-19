// Shared, bounded allowlist. No names, barcodes, customer data or request bodies.
function pvzSnapshotId(value) {
  if (typeof value === "number" && Number.isSafeInteger(value) && value > 0) return String(value)
  if (typeof value === "string" && /^[1-9][0-9]{0,15}$/.test(value) && Number.isSafeInteger(Number(value))) return value
  throw Error("Invalid identifier")
}
function pvzMoney(row) {
  if (!row || row.currencyCode !== "RUB" || typeof row.price !== "number" ||
      !Number.isFinite(row.price) || row.price < 0 || row.price > 1e12) throw Error("Invalid money")
  return {price:row.price,currencyCode:"RUB"}
}
function pvzSnapshot(input) {
  let budget = 1000
  const tick = () => { if (--budget < 0) throw Error("Snapshot too large") }
  const out = {postingId:pvzSnapshotId(input.postingId), ...pvzMoney(input)}
  if (input.orderId !== undefined) out.orderId = pvzSnapshotId(input.orderId)
  if (input.items !== undefined) {
    if (!Array.isArray(input.items) || input.items.length > 100) throw Error("Too many items")
    out.items = input.items.map(item => {
      tick()
      const row = {id:pvzSnapshotId(item.id),...pvzMoney(item)}
      if (item.exemplars !== undefined) {
        if (!Array.isArray(item.exemplars) || item.exemplars.length > 100) throw Error("Too many exemplars")
        row.exemplars = item.exemplars.map(e=>{ tick(); return {id:pvzSnapshotId(e.id),...pvzMoney(e)} })
          .sort((a,b)=>a.id.localeCompare(b.id))
        if (new Set(row.exemplars.map(e=>e.id)).size !== row.exemplars.length) throw Error("Duplicate exemplar")
      }
      return row
    }).sort((a,b)=>a.id.localeCompare(b.id))
    if (new Set(out.items.map(e=>e.id)).size !== out.items.length) throw Error("Duplicate item")
  }
  if (input.statusGroup !== undefined) {
    if (!["Success","Neutral","Warning","Error"].includes(input.statusGroup)) throw Error("Unknown status")
    out.statusGroup = input.statusGroup
  }
  return out
}
function pvzExtractSnapshots(root, source) {
  if (!root || typeof root !== "object") return {rows:[],rejected:0}
  let candidates = []
  if (source === "orders" && Array.isArray(root.postings)) {
    if (root.postings.length > 100) return {rows:[],rejected:1}
    candidates = root.postings.map(p=>p && ({postingId:p.id,orderId:p.orderId,
      price:p.price,currencyCode:p.currencyCode,items:p.items}))
  }
  if (source === "full-info" && root.article?.articleType === "ArticlePosting") {
    const a = root.article
    candidates = [{postingId:a.id,price:a.priceInCurrency,currencyCode:a.currencyCode,statusGroup:a.statusGroup}]
  }
  const rows = []
  let rejected = 0
  for (const candidate of candidates) {
    try { rows.push(pvzSnapshot(candidate)) } catch { rejected++ }
  }
  return {rows,rejected}
}
