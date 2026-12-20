importScripts("signals.js", "daily.js")
const pending = new Map()
// A duplicated tab can inherit sessionStorage. Use the actual sender tab instead.
chrome.runtime.onMessage.addListener((message, sender, reply) => {
  if (message !== "tab-key" || !Number.isInteger(sender.tab?.id)) return
  const key = "tab-" + sender.tab.id
  if (!pending.has(key)) pending.set(key, chrome.storage.session.get(key).then(async data => {
    if (data[key]) return data[key]
    const id = crypto.randomUUID()
    await chrome.storage.session.set({[key]:id})
    return id
  }).finally(() => pending.delete(key)))
  pending.get(key).then(reply, () => reply(null))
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
const filter = {urls:["https://turbo-pvz.ozon.ru/api2/*"], types:["xmlhttprequest"]}
chrome.webRequest.onCompleted.addListener(reportRequest, filter)
chrome.webRequest.onErrorOccurred.addListener(reportRequest, filter)
