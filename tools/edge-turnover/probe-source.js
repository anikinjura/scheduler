// MAIN world. No persistent data or network requests. Inspect only JSON from eligible routes.
const limit = 1024 * 1024
let enabled = false
window.addEventListener("pvz8-mode", e => { enabled = e.detail === true })
function notify(signal, result, fields = [], paths = []) {
  if (enabled) window.dispatchEvent(new CustomEvent("pvz8-schema", {
    detail:JSON.stringify({signal,result,fields,paths})
  }))
}
function inspect(signal, data, text, status) {
  if (!enabled) return
  try {
    if (text && data.length > limit) return notify(signal,"large")
    const root = text ? JSON.parse(data) : data
    // Values are restricted to observed posting structures and successful responses.
    const source = signal === "Entity/full-info" ? "full-info" : "orders"
    if (status >= 200 && status < 300 &&
        (source === "full-info" || location.pathname === "/orders" || location.pathname.startsWith("/orders/"))) {
      const extracted = pvzExtractSnapshots(root,source)
      if (extracted.rows.length || extracted.rejected) {
        let detail = JSON.stringify({source,signal,status,...extracted})
        if (detail.length > 100000) detail = JSON.stringify({source,signal,status,rows:[],detected:extracted.detected,rejected:extracted.detected,reasons:{"message-limit":extracted.detected}})
        window.dispatchEvent(new CustomEvent("pvz10-snapshot", {detail}))
      }
    }
    const found = new Set(), paths = new Set()
    let budget = 12000
    function walk(value, depth, path = "$") {
      if (--budget < 0 || depth > 16) return false
      const type = value === null ? "null" : Array.isArray(value) ? "array" : typeof value
      if (path !== "$" && !path.endsWith(".*")) {
        paths.add(path + " " + type)
        if (paths.size > 200) { paths.delete(path + " " + type); return false }
      }
      if (!value || typeof value !== "object") return true
      for (const key of Object.keys(value)) {
        if (/customer|recipient|phone|address|passport|token|password|cookie|login|user|client|contact|auth|secret/i.test(key)) continue
        if (knownFields.includes(key)) found.add(key)
        const next = Array.isArray(value) ? path + "[]" : path + "." + (knownFields.includes(key) ? key : "*")
        if (!walk(value[key],depth+1,next)) return false
      }
      return true
    }
    const complete = walk(root,0)
    notify(signal,complete ? "ok" : "partial",[...found].sort(),[...paths].sort())
  } catch { notify(signal,"invalid") }
}
const jsonType = type => /^application\/(?:[\w.-]+\+)?json\s*(?:;|$)/i.test(type || "")
async function examine(response) {
  if (!enabled || !response.url) return
  const signal = operation(response.url)
  if (!signal) return
  try {
    if (!jsonType(response.headers.get("content-type"))) return notify(signal,"skip")
    if (Number(response.headers.get("content-length")) > limit) return notify(signal,"large")
    const reader = response.clone().body.getReader()
    const decoder = new TextDecoder()
    let size = 0, text = ""
    for (;;) {
      const {done,value} = await reader.read()
      if (done) break
      size += value.byteLength
      if (!enabled || size > limit) {
        reader.cancel().catch(()=>{})
        return notify(signal,"large")
      }
      text += decoder.decode(value,{stream:true})
    }
    inspect(signal,text+decoder.decode(),true,response.status)
  } catch { notify(signal,"invalid") }
}
const originalFetch = window.fetch
window.fetch = function(...args) {
  const request = Reflect.apply(originalFetch,this,args)
  if (enabled) request.then(examine,()=>{}).catch(()=>{})
  return request
}
function loaded() {
  if (!enabled || !this.responseURL) return
  const signal = operation(this.responseURL)
  if (!signal) return
  try {
    if (!jsonType(this.getResponseHeader("content-type"))) return notify(signal,"skip")
    if (Number(this.getResponseHeader("content-length")) > limit) return notify(signal,"large")
    if (this.responseType === "json") inspect(signal,this.response,false,this.status)
    else if (!this.responseType || this.responseType === "text") inspect(signal,this.responseText,true,this.status)
    else notify(signal,"skip")
  } catch { notify(signal,"invalid") }
}
const send = XMLHttpRequest.prototype.send
XMLHttpRequest.prototype.send = function(...args) {
  if (enabled && this instanceof XMLHttpRequest) this.addEventListener("load",loaded,{once:true})
  return Reflect.apply(send,this,args)
}
