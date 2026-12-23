// Fixed vocabulary shared by the worker, content script and exports.
function operation(raw) {
  const url = new URL(raw)
  if (url.origin !== "https://turbo-pvz.ozon.ru") return
  const path = url.pathname.toLowerCase()
  if (!/^\/(api[0-9]*|graphql)(\/|$)/.test(path)) return
  if (/auth|login|password|token|session|profile|passport|credential|cookie|oauth|account|permission|phone|address|contact|payment-card|secret/i.test(path)) return
  if (path === "/api2/article-tracking/entity/full-info") return "Entity/full-info"
  if (path === "/api2/reports/give_out/logv2") return "give_out/logV2"
  const family = /reject|refus|decline/.test(path) ? "отказ"
    : /returns?[-_]?from[-_]?customer|customer[-_]?returns?/.test(path) ? "приём возврата"
    : /return|refund/.test(path) ? "возврат"
    : /give[-_]?out|issuance|hand[-_]?out/.test(path) ? "выдача"
    : /posting|order|exemplar|article/.test(path) ? "отправление" : "другое"
  const actions = path.match(/confirm|complete|finish|cancel|validate|scan|barcode|search|check|list|detail|info|create|accept|prepare|preview|calculate|reason|price|status|available|history|resolve|process|init|submit|find|start|partial|payment|refund|items|products|assign|reserve|release|update|state|commit|receive|calculate|summary|basket|position|batch|finish|deliver|cash|amount|cost|value|total|estimate|content|verify|issue|package|pick|close|open|save|change|remove|add|load|fetch|read|get|print|code|operation/g)
  return family + "/" + (actions?.slice(0,4).join("/") || "прочее")
}

function label(text) {
  if (text.length > 100) return
  const s = text.toLowerCase().replace(/\s+/g," ").trim().replace(/:$/, "")
  if (s === "оценочная стоимость") return "оценочная стоимость"
  if (/^(сумма )?к оплате$/.test(s)) return "к оплате"
  if (/^(отсканируйте|сканировать) (штрихкод|штрих-код|код)( клиента| покупателя| товара)?$/.test(s)) return "сканирование"
  if (/^(состав заказа|товары в заказе|товары к выдаче)$/.test(s)) return "состав заказа"
  if (/^(примерка|на примерке|передать на примерку)$/.test(s)) return "примерка"
  if (/^(выдать|выдать заказ|подтвердить выдачу|завершить выдачу)$/.test(s)) return "подтверждение выдачи"
  if (/^(заказ выдан|выдача завершена|товары выданы)$/.test(s)) return "сообщение о выдаче"
  if (/^(отказ|отказаться|отказ от товара|частичный отказ)$/.test(s)) return "отказ"
  if (/^(принять возврат|оформить возврат|возврат оформлен)$/.test(s)) return "возврат"
}

function shiftStats(events) {
  const http = {}, transitions = {}, previous = new Map()
  for (const e of [...events].sort((a,b) => a.at.localeCompare(b.at) || a.sequence - b.sequence)) {
    if (e.kind === "http") {
      const key = [e.method,e.signal,e.status].join(" ")
      http[key] = (http[key] || 0) + 1
    }
    if (!e.page || !e.tab) continue
    const scope = e.tab + "/" + e.page
    if (e.kind === "control") previous.delete(scope)
    if (!["http","ui"].includes(e.kind)) continue
    const current = e.area + " · " + e.signal
    const last = previous.get(scope)
    if (last && Date.parse(e.at) - Date.parse(last.at) <= 120000) {
      const key = last.current + " → " + current
      transitions[key] = (transitions[key] || 0) + 1
    }
    previous.set(scope, {at:e.at,current})
  }
  const coverage = {}, candidates = {}, structures = {}
  for (const e of events) {
    if (!["schema","http","timing"].includes(e.kind)) continue
    const key = e.area + " · " + e.signal
    const row = coverage[key] ||= {http:0,timing:0,schema:0}
    row[e.kind]++
    if (e.kind !== "schema") continue
    const outcome = "result/" + e.result
    row[outcome] = (row[outcome] || 0) + 1
    for (const path of e.paths || []) {
      const field = key + " · " + path
      structures[field] = (structures[field] || 0) + 1
    }
    for (const name of e.fields) {
      const field = key + " · " + name
      candidates[field] = (candidates[field] || 0) + 1
    }
  }
  const capture = {batches:0,detected:0,saved:0,duplicates:0,rejected:0,failed:0,skipped:0,partial:0,retriedBatches:0,reasons:{},partialReasons:{}}
  for (const e of events) {
    if (e.kind !== "snapshot-batch") continue
    capture.batches++
    for (const k of ["detected","saved","duplicates","rejected","failed","skipped","partial"]) capture[k] += e[k] || 0
    if (e.attempts > 1) capture.retriedBatches++
    for (const k of ["reasons","partialReasons"]) for (const [reason,n] of Object.entries(e[k] || {}))
      capture[k][reason] = (capture[k][reason] || 0) + n
  }
  return {http, transitions, coverage, candidates, structures, capture}
}


// Failure receipts use session storage when local writes fail. Local success wins.
async function readShiftJournal() {
  const local = await chrome.storage.local.get(null)
  const session = chrome.storage.session ? await chrome.storage.session.get(null) : {}
  return {...Object.fromEntries(Object.entries(session).filter(([k])=>k.startsWith("event-"))),...local}
}
async function removeShiftEvents(keys) {
  const allowed=typeof edgeSpool==="undefined" ? keys : await edgeSpool.pruneJournal(keys)
  if (typeof edgeSpool==="undefined") await chrome.storage.local.remove(allowed)
  if (chrome.storage.session) await chrome.storage.session.remove(allowed)
  return allowed
}

const extensionBuildPattern = /^(?:0|[1-9][0-9]{0,4})(?:\.(?:0|[1-9][0-9]{0,4})){2,3}$/
// Build stamp of the loaded code, not just the manifest on disk. Keep in
// sync with manifest.json (regression checks this at release time).
const loadedExtensionBuild = "0.11.2"
function currentExtensionBuild() { return loadedExtensionBuild }
function manifestExtensionBuild() {
  const build = chrome.runtime.getManifest?.().version
  return typeof build === "string" && extensionBuildPattern.test(build) ? build : null
}
function compatibleRuntimeBuild(report) {
  const build = currentExtensionBuild()
  return build === manifestExtensionBuild() && report?.loaded === build &&
    report.manifest === build && report.dailyProtocol === 3 && report.snapshotProtocol === 2
}
function agreedCaptureBuild(senderBuild) {
  // Old content scripts did not provide a stamp. A mixed producer/writer
  // pair is unknown; never infer its version from today's manifest.
  return senderBuild === loadedExtensionBuild ? loadedExtensionBuild : null
}
function tagJournalEvent(row, build = loadedExtensionBuild) {
  const {_captureBuild, ...clean} = row
  return build === loadedExtensionBuild ? {...clean, _captureBuild:build} : clean
}
function shiftExportDocument(journal, daily = {}) {
  const events = [], eventBuilds = []
  for (const {_captureBuild, ...row} of journal) {
    events.push(row)
    eventBuilds.push(typeof _captureBuild === "string" && extensionBuildPattern.test(_captureBuild) ? _captureBuild : null)
  }
  const exporterBuild = currentExtensionBuild()
  return {version:11,stats:shiftStats(events),...daily,events,
    exporterBuild,eventBuilds}
}
