importScripts("signals.js", "snapshots.js", "daily.js")
const pending = new Map()
// A duplicated tab can inherit sessionStorage. Use the actual sender tab instead.
function getTabKey(tabId) {
  const key = "tab-" + tabId
  if (!pending.has(key)) pending.set(key, chrome.storage.session.get(key).then(async data => {
    if (data[key]) return data[key]
    const id = crypto.randomUUID()
    await chrome.storage.session.set({[key]:id})
    return id
  }).finally(() => pending.delete(key)))
  return pending.get(key)
}
chrome.runtime.onMessage.addListener((message, sender, reply) => {
  if (message !== "tab-key" || !Number.isInteger(sender.tab?.id)) return
  getTabKey(sender.tab.id).then(reply, () => reply(null))
  return true
})

// Passive metadata only. Deliver to the originating document, never to another tab.
function reportRequest(details) {
  if (details.tabId < 0 || details.frameId !== 0 || !details.documentId ||
      details.initiator !== "https://turbo-pvz.ozon.ru") return
  const signal = operation(details.url)
  if (!signal) return
  const method = ["GET","POST","PUT","PATCH","DELETE"].includes(details.method) ? details.method : "other"
  chrome.tabs.sendMessage(details.tabId, {
    kind:"http", signal, method, status:details.error ? "error" : details.statusCode,
    completedAt:details.timeStamp
  }, {documentId:details.documentId}).catch(() => {}) // Page closed or not yet loaded.
}
const filter = {urls:["https://turbo-pvz.ozon.ru/*"], types:["xmlhttprequest"]}
chrome.webRequest.onCompleted.addListener(reportRequest, filter)
chrome.webRequest.onErrorOccurred.addListener(reportRequest, filter)

// Serialize all tabs through the worker. Same observation on the same Moscow day
// shares one storage key, including after worker/browser restarts. Changed values remain.
let snapshotQueue = Promise.resolve()
chrome.runtime.onMessage.addListener((message, sender, reply) => {
  if (message?.kind !== "snapshots") return
  if (sender.id !== chrome.runtime.id || !Number.isInteger(sender.tab?.id) || sender.frameId !== 0 ||
      !sender.url?.startsWith("https://turbo-pvz.ozon.ru/")) return
  const job = snapshotQueue.then(async () => {
    if ((await chrome.storage.local.get("paused")).paused) return {ok:true}
    if (!["orders","full-info"].includes(message.source) || !Array.isArray(message.rows) || message.rows.length > 100 || JSON.stringify(message.rows).length > 100000 ||
        !["выдача","поиск","другая страница","приём возврата","отчёт"].includes(message.area) ||
        typeof message.page !== "string" || !/^[0-9a-f-]{36}$/.test(message.page)) throw Error("Invalid snapshot message")
    if (message.source === "orders" && !new URL(sender.url).pathname.match(/^\/orders(?:\/|$)/)) throw Error("Wrong page")
    const now = new Date(), day = dayOf(now.getTime()), tab = await getTabKey(sender.tab.id)
    const rows = message.rows.map(pvzSnapshot)
    const all = await chrome.storage.local.get(null)
    let count = Object.keys(all).filter(k=>k.startsWith("event-snapshot-"+day+"-")).length
    for (const snapshot of rows) {
      const canonical = JSON.stringify({source:message.source,snapshot})
      const digest = await crypto.subtle.digest("SHA-256",new TextEncoder().encode(canonical))
      const hash = [...new Uint8Array(digest)].map(n=>n.toString(16).padStart(2,"0")).join("")
      const key = "event-snapshot-"+day+"-"+hash
      if (all[key]) continue
      if (count >= 2000) throw Error("Daily snapshot limit")
      const event = {kind:"snapshot",at:now.toISOString(),day,area:message.area,
        source:message.source,signal:"Наблюдение цены",accounting:"unconfirmed",
        snapshot,page:message.page,tab,observationId:hash}
      await chrome.storage.local.set({[key]:event})
      all[key] = event
      count++
    }
    return {ok:true}
  })
  snapshotQueue = job.catch(()=>{})
  job.then(reply,()=>reply({ok:false}))
  return true
})
