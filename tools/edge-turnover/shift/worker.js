importScripts("signals.js", "snapshots.js", "snapshot-store.js", "daily.js", "native-client.js", "spool.js")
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
const diagnosticHost="local.scheduler.edge_diagnostics_test"
const edgeClient=createNativeClient(message=>chrome.runtime.sendNativeMessage(diagnosticHost,message))
const edgeSpool=createEdgeSpool({local:chrome.storage.local,send:edgeClient})
async function localTransferEnabled() {
  const state=await chrome.storage.local.get("edge-native-test-enabled")
  return state["edge-native-test-enabled"]===true &&
    await chrome.permissions.contains({permissions:["nativeMessaging"]})
}
async function scheduleSpool() {
  if (await localTransferEnabled()) await edgeSpool.drain()
}
function spoolSustain() {
  chrome.alarms.create("edge-native-test",{periodInMinutes:1})
  scheduleSpool().catch(()=>{})
}
chrome.runtime.onInstalled.addListener(spoolSustain)
chrome.runtime.onStartup.addListener(spoolSustain)
chrome.alarms.onAlarm.addListener(a=>{if(a.name==="edge-native-test")scheduleSpool().catch(()=>{})})
async function journalCommit(updates,batchId,rows) {
  if (!await localTransferEnabled()) return chrome.storage.local.set(updates)
  const opt=await chrome.storage.local.get("edge-native-price-test-enabled")
  const price=opt["edge-native-price-test-enabled"]===true && rows.some(row=>row.kind==="snapshot")
  const result=await edgeSpool.append(updates,batchId,rows,price?2:1)
  scheduleSpool().catch(()=>{})
  return result
}
chrome.runtime.onMessage.addListener((message,sender,reply)=>{
  if (message!=="retry-native-test" || sender.id!==chrome.runtime.id ||
      sender.url!==chrome.runtime.getURL("popup.html")) return
  localTransferEnabled().then(async allowed=>{
    if (allowed) { await edgeSpool.retryBlocked(); scheduleSpool().catch(()=>{}) }
    reply({ok:allowed})
  }).catch(()=>reply({ok:false}))
  return true
})
function originatedHere(sender) {
  return sender.id===chrome.runtime.id && Number.isInteger(sender.tab?.id) && sender.frameId===0 &&
    sender.url?.startsWith("https://turbo-pvz.ozon.ru/")
}
chrome.runtime.onMessage.addListener((message,sender,reply)=>{
  if (message?.kind!=="diagnostic-event" || !originatedHere(sender)) return
  const {event,id}=message
  if (!/^[a-f0-9-]{36}$/.test(id) || !["http","ui","timing","schema","control","snapshot-error"].includes(event?.kind) ||
      JSON.stringify(event).length>65536) return
  journalCommit({["event-"+id]:event},id,[event])
    .then(result=>reply({ok:true,journalOk:true,nativeStatus:result?.status || "disabled"}),()=>reply({ok:false}))
  return true
})
const snapshotStore = createSnapshotStore({local:chrome.storage.local,session:chrome.storage.session,
  tabKey:getTabKey,publish:journalCommit})
chrome.runtime.onMessage.addListener((message, sender, reply) => {
  if (message?.kind !== "snapshots") return
  if (sender.id !== chrome.runtime.id || !Number.isInteger(sender.tab?.id) || sender.frameId !== 0 ||
      !sender.url?.startsWith("https://turbo-pvz.ozon.ru/")) return
  snapshotStore.submit(message,{page:message.page,area:message.area,tabId:sender.tab.id})
    .then(reply,()=>reply({ok:false,reason:"processing-error"}))
  return true
})
