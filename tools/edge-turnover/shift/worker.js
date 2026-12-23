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
const overallKey="edge-native-test-enabled", priceKey="edge-native-price-test-enabled"
let settingsGeneration=0
chrome.storage.onChanged.addListener((changes,area)=>{
  if (area==="local" && (overallKey in changes || priceKey in changes)) {
    settingsGeneration++
    scheduleSpool().catch(()=>{})
  }
})
chrome.permissions.onRemoved?.addListener(()=>{settingsGeneration++})
chrome.permissions.onAdded?.addListener(()=>{settingsGeneration++;scheduleSpool().catch(()=>{})})
async function freshTransferSettings() {
  const started=settingsGeneration
  const state=await chrome.storage.local.get([overallKey,priceKey])
  const permitted=state[overallKey]===true && await chrome.permissions.contains({permissions:["nativeMessaging"]})
  const general=permitted && started===settingsGeneration
  return {general,prices:general && state[priceKey]===true}
}
const edgeSpool=createEdgeSpool({local:chrome.storage.local,send:edgeClient,authorize:freshTransferSettings,capacityBytes:chrome.storage.local.QUOTA_BYTES})
async function localTransferEnabled() { return (await freshTransferSettings()).general }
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
let journalTransportWarning=null
async function journalCommit(updates,batchId,rows,captureBuild = null) {
  // Retain capture provenance in the journal, not in v1/v2 packets or their IDs.
  updates=Object.fromEntries(Object.entries(updates).map(([key,row])=>[key,tagJournalEvent(row,captureBuild)]))
  let settings
  try { settings=await freshTransferSettings() } catch {
    journalTransportWarning="permission_check_unavailable"
    await chrome.storage.local.set(updates)
    return {status:"journal_only",transient:true}
  }
  if (!settings.general) return chrome.storage.local.set(updates)
  if (rows.length===1 && rows[0].kind==="snapshot-batch" && rows[0].duplicates>0 &&
      !rows[0].saved && !rows[0].failed && !rows[0].rejected && !rows[0].skipped) {
    scheduleSpool().catch(()=>{})
    return chrome.storage.local.set(updates)
  }
  const price=settings.prices && rows.some(row=>row.kind==="snapshot")
  try {
    const result=await edgeSpool.append(updates,batchId,rows,price?2:1)
    journalTransportWarning=null
    scheduleSpool().catch(()=>{})
    return result
  } catch {
    // Unexpected transport/metadata failure is not called quota. If the
    // legacy journal still works, acknowledge its write only, not the agent.
    journalTransportWarning="transport_write_error"
    await chrome.storage.local.set(updates)
    return {status:"journal_only",transient:true}
  }
}
function runtimeBuildReport() {
  return {loaded:currentExtensionBuild(),manifest:manifestExtensionBuild(),
    dailyProtocol:typeof dailyExportProtocol === "undefined" ? null : dailyExportProtocol,
    snapshotProtocol:typeof snapshotJournalProtocol === "undefined" ? null : snapshotJournalProtocol}
}
function trustedCaptureBuild(senderBuild) {
  return compatibleRuntimeBuild(runtimeBuildReport()) ? agreedCaptureBuild(senderBuild) : null
}
chrome.runtime.onMessage.addListener((message,sender,reply)=>{
  if (message==="edge-export-build" && (originatedHere(sender) ||
      sender.id===chrome.runtime.id && sender.url===chrome.runtime.getURL("popup.html"))) {
    reply(runtimeBuildReport()); return
  }
  if ((message!=="retry-native-test" && message?.kind!=="prune-edge-journal" && message!=="edge-native-transient") || sender.id!==chrome.runtime.id ||
      sender.url!==chrome.runtime.getURL("popup.html")) return
  if (message==="edge-native-transient") { reply({code:journalTransportWarning || edgeSpool.transient()}); return }
  if (message?.kind==="prune-edge-journal") {
    if (!Array.isArray(message.keys) || message.keys.length>20000) return
    chrome.storage.local.get("paused").then(async state=>{
      if (!state.paused) return reply({ok:false})
      const removed=await removeShiftEvents(message.keys)
      reply({ok:true,protectedCount:message.keys.length-removed.length})
    }).catch(()=>reply({ok:false}))
    return true
  }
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
  journalCommit({["event-"+id]:event},id,[event],trustedCaptureBuild(message.captureBuild))
    .then(result=>reply({ok:true,journalOk:true,nativeStatus:result?.status || "disabled"}),()=>reply({ok:false}))
  return true
})
const snapshotStore = createSnapshotStore({local:chrome.storage.local,session:chrome.storage.session,
  tabKey:getTabKey,publish:journalCommit,tag:(row,build=null)=>tagJournalEvent(row,build)})
chrome.runtime.onMessage.addListener((message, sender, reply) => {
  if (message?.kind !== "snapshots") return
  if (sender.id !== chrome.runtime.id || !Number.isInteger(sender.tab?.id) || sender.frameId !== 0 ||
      !sender.url?.startsWith("https://turbo-pvz.ozon.ru/")) return
  snapshotStore.submit(message,{page:message.page,area:message.area,tabId:sender.tab.id,captureBuild:trustedCaptureBuild(message.captureBuild)})
    .then(result=>{scheduleSpool().catch(()=>{});reply(result)},()=>reply({ok:false,reason:"processing-error"}))
  return true
})
