importScripts("signals.js", "snapshots.js", "snapshot-store.js", "daily.js")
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

// sender.url can retain the original document URL after SPA navigation.
// The isolated content script supplies the current area; keep origin/frame checks here.
const snapshotStore = createSnapshotStore({local:chrome.storage.local,session:chrome.storage.session,tabKey:getTabKey})
chrome.runtime.onMessage.addListener((message, sender, reply) => {
  if (message?.kind !== "snapshots") return
  if (sender.id !== chrome.runtime.id || !Number.isInteger(sender.tab?.id) || sender.frameId !== 0 ||
      !sender.url?.startsWith("https://turbo-pvz.ozon.ru/")) return
  snapshotStore.submit(message,{page:message.page,area:message.area,tabId:sender.tab.id})
    .then(reply,()=>reply({ok:false,reason:"processing-error"}))
  return true
})
