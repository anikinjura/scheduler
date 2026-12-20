// Shared bounded allowlist. No names, barcodes, customer data or request bodies.
const pvzReasons = ["invalid-posting-id","invalid-price","unsupported-currency","invalid-order-id",
  "invalid-item","invalid-exemplar","items-limit","exemplars-limit","elements-limit",
  "duplicate-item","duplicate-exemplar","unknown-status","message-limit","postings-limit",
  "storage-read","storage-write","queue-limit","processing-error","daily-limit","paused"]
function pvzFault(reason) { return Object.assign(Error(reason), {reason}) }
function pvzSnapshotId(value) {
  if (typeof value === "number" && Number.isSafeInteger(value) && value > 0) return String(value)
  if (typeof value === "string" && /^[1-9][0-9]{0,15}$/.test(value) && Number.isSafeInteger(Number(value))) return value
  throw pvzFault("invalid-posting-id")
}
function pvzMoney(row) {
  if (!row || row.currencyCode !== "RUB") throw pvzFault("unsupported-currency")
  if (typeof row.price !== "number" || !Number.isFinite(row.price) || row.price < 0 || row.price > 1e12)
    throw pvzFault("invalid-price")
  return {price:row.price,currencyCode:"RUB"}
}
function pvzSnapshot(input) {
  const out = {postingId:pvzSnapshotId(input?.postingId), ...pvzMoney(input)}
  const issues = new Set(Array.isArray(input.issues) ? input.issues.filter(k=>pvzReasons.includes(k)) : [])
  let budget = 1000
  if (input.orderId !== undefined) {
    try { out.orderId = pvzSnapshotId(input.orderId) } catch { issues.add("invalid-order-id") }
  }
  function children(values, level) {
    const code = level === "items" ? "invalid-item" : "invalid-exemplar"
    if (!Array.isArray(values)) { issues.add(code); return }
    if (values.length > 100) issues.add(level === "items" ? "items-limit" : "exemplars-limit")
    const rows = [], ids = new Set()
    for (const value of values.slice(0,100)) {
      if (--budget < 0) { issues.add("elements-limit"); break }
      try {
        const row = {id:pvzSnapshotId(value?.id),...pvzMoney(value)}
        if (ids.has(row.id)) { issues.add(level === "items" ? "duplicate-item" : "duplicate-exemplar"); continue }
        if (level === "items" && value.exemplars !== undefined) row.exemplars = children(value.exemplars,"exemplars")
        rows.push(row); ids.add(row.id)
      } catch { issues.add(code) }
    }
    return rows.sort((a,b)=>a.id.localeCompare(b.id))
  }
  if (input.items !== undefined) out.items = children(input.items,"items")
  if (input.statusGroup !== undefined) {
    if (["Success","Neutral","Warning","Error"].includes(input.statusGroup)) out.statusGroup = input.statusGroup
    else issues.add("unknown-status")
  }
  if (issues.size) out.issues = [...issues].sort()
  return out
}
function pvzExtractSnapshots(root, source) {
  if (!root || typeof root !== "object") return {rows:[],detected:0,rejected:0,reasons:{}}
  let candidates = []
  if (source === "orders" && Array.isArray(root.postings)) {
    if (root.postings.length > 100) return {rows:[],detected:root.postings.length,rejected:root.postings.length,reasons:{"postings-limit":root.postings.length}}
    candidates = root.postings.map(p=>p && ({postingId:p.id,orderId:p.orderId,
      price:p.price,currencyCode:p.currencyCode,items:p.items}))
  }
  if (source === "full-info" && root.article?.articleType === "ArticlePosting") {
    const a = root.article
    candidates = [{postingId:a.id,price:a.priceInCurrency,currencyCode:a.currencyCode,statusGroup:a.statusGroup}]
  }
  const rows = [], reasons = {}
  let rejected = 0
  for (const candidate of candidates) {
    try { rows.push(pvzSnapshot(candidate)) } catch (e) {
      rejected++
      const reason = pvzReasons.includes(e.reason) ? e.reason : "processing-error"
      reasons[reason] = (reasons[reason] || 0) + 1
    }
  }
  return {rows,detected:candidates.length,rejected,reasons}
}
function pvzValidateBatch(input) {
  if (!["orders","full-info"].includes(input.source) || !Array.isArray(input.rows) || input.rows.length > 100 ||
      JSON.stringify(input.rows).length > 100000 || !Number.isInteger(input.detected) || input.detected < 1 || input.detected > 1000000 ||
      !Number.isInteger(input.rejected) || input.rejected < 0 || input.detected !== input.rows.length + input.rejected ||
      !input.reasons || Array.isArray(input.reasons) || typeof input.reasons !== "object" ||
      !Object.entries(input.reasons).every(([k,n])=>pvzReasons.includes(k) && Number.isInteger(n) && n > 0) ||
      Object.values(input.reasons).reduce((a,b)=>a+b,0) !== input.rejected) throw Error("Invalid snapshot batch")
  return {...input,rows:input.rows.map(pvzSnapshot),reasons:Object.fromEntries(Object.entries(input.reasons))}
}
