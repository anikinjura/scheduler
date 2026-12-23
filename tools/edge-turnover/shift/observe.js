(() => {
  const tabKey = chrome.runtime.sendMessage("tab-key").catch(() => null)
  // One handshake per document, not another marketplace request. If an old
  // worker is still running, writing a private marker would leak it through
  // an old exporter. Keep observations, but leave provenance unknown.
  const confirmedBuild = chrome.runtime.sendMessage("edge-export-build")
    .then(report=>compatibleRuntimeBuild(report) ? currentExtensionBuild() : null,()=>null)
  const page = crypto.randomUUID()
  let sequence = 0
  const box = document.createElement("div")
  box.setAttribute("role", "status")
  box.style.cssText = "all:initial;position:fixed;bottom:8px;right:8px;z-index:2147483647;" +
    "width:10px;height:10px;border-radius:50%;box-shadow:0 0 0 1px white,0 0 3px #0006;" +
    "pointer-events:none!important;user-select:none"
  function indicate(color, label) {
    box.style.backgroundColor = color
    box.setAttribute("aria-label", "ПВЗ · " + label)
    if (!box.isConnected && document.body) document.body.append(box)
  }

  let active = false, previous = "", timer
  function halt() {
    active = false
    window.dispatchEvent(new CustomEvent("pvz8-mode",{detail:false}))
    clearTimeout(timer)
    changes.disconnect()
    resources.disconnect()
    box.remove()
  }

  function area() {
    const path = location.pathname.toLowerCase()
    if (path.startsWith("/returns-from-customer")) return "приём возврата"
    if (path.startsWith("/reports/")) return "отчёт"
    if (path.startsWith("/search")) return "поиск"
    if (path === "/orders" || path.startsWith("/orders/")) return "выдача"
    if (/give[-_]?out|issuance|handout/.test(path)) return "выдача"
    return "другая страница"
  }

  function record(signal, kind = "control", metrics = {}) {
    if (!active) return
    const event = {at:new Date().toISOString(), area:area(), signal, kind, ...metrics, page, sequence:++sequence, visible:!document.hidden}
    tabKey.then(tab => {
      if (!tab) throw Error("Missing tab key")
      const id=crypto.randomUUID(), row={...event,tab}
      return Promise.all([confirmedBuild,chrome.storage.local.get("edge-native-test-enabled")]).then(([captureBuild,state])=>{
        if (state["edge-native-test-enabled"]!==true) return chrome.storage.local.set({["event-"+id]:tagJournalEvent(row,captureBuild)})
        return chrome.runtime.sendMessage({kind:"diagnostic-event",event:row,id,captureBuild}).then(result=>{
          if (!result?.ok) throw Error("local_write_failed")
        })
      })
    }).catch(() => {
      halt()
      indicate("#c62828", "Ошибка сохранения")
    })
  }

  chrome.runtime.onMessage.addListener((message, sender) => {
    if (sender.id !== chrome.runtime.id || message?.kind !== "http") return
    const {signal, method, status, completedAt} = message
    record(signal, "http", {method, status, completedAt})
  })

  // Page events are untrusted. Reconstruct only fixed labels, never copy payloads.
  window.addEventListener("pvz8-schema", event => {
    if (!active || typeof event.detail !== "string" || event.detail.length > 100000) return
    try {
      const {signal,result,fields,paths} = JSON.parse(event.detail)
      if (typeof signal !== "string" || !["ok","partial","skip","large","invalid"].includes(result)) return
      if (!["Entity/full-info","give_out/logV2"].includes(signal)) {
        const [family,...parts] = signal.split("/")
        if (!["отказ","приём возврата","возврат","выдача","отправление","другое"].includes(family)) return
        if (!parts.length || parts.length > 4 || !parts.every(part => part === "прочее" ||
          (/^[a-z]+$/.test(part) && operation("https://turbo-pvz.ozon.ru/api2/"+part)?.endsWith("/"+part)))) return
      }
      if (!Array.isArray(fields) || fields.length > knownFields.length || !fields.every(k=>knownFields.includes(k))) return
      if (!Array.isArray(paths) || paths.length > 200 || !paths.every(row => {
        if (typeof row !== "string" || row.length > 1500) return false
        const [path,type,...rest] = row.split(" ")
        if (rest.length || !["object","array","number","string","boolean","null"].includes(type)) return false
        if (!/^\$(?:\[\]|\.(?:[A-Za-z]+|\*)){1,17}$/.test(path)) return false
        return path.replace(/\[\]/g,"").split(".").slice(1).every(k=>k==="*" || knownFields.includes(k))
      })) return
      record(signal,"schema",{result,fields:[...new Set(fields)],paths:[...new Set(paths)]})
    } catch { /* malformed page event */ }
  })

  window.addEventListener("pvz10-snapshot", event => {
    if (!active || typeof event.detail !== "string" || event.detail.length > 100000) return
    try {
      const input = pvzValidateBatch(JSON.parse(event.detail))
      if (!Number.isInteger(input.status) || input.status < 200 || input.status >= 300) return
      if (input.source === "orders" && area() !== "выдача") return
      if (input.source === "full-info" && input.signal !== "Entity/full-info") return
      const message = {kind:"snapshots",source:input.source,rows:input.rows,
        detected:input.detected,rejected:input.rejected,reasons:input.reasons,
        batchId:crypto.randomUUID(),area:area(),page}
      confirmedBuild.then(captureBuild=>chrome.runtime.sendMessage({...message,captureBuild})).then(result => {
          if (!result?.ok) record("Ошибка сохранения снимков", "snapshot-error",{
            reason:pvzReasons.includes(result?.reason) ? result.reason : "processing-error"})
        }).catch(()=>record("Ошибка сохранения снимков", "snapshot-error",{reason:"processing-error"}))
    } catch { record("Неподдерживаемая структура цен", "snapshot-error",{reason:"processing-error"}) }
  })

  const resources = new PerformanceObserver(list => {
    for (const entry of list.getEntries()) {
      if (!["fetch","xmlhttprequest"].includes(entry.initiatorType)) continue
      const signal = operation(entry.name)
      if (signal) record(signal, "timing", {
        durationMs: Math.round(entry.duration),
        encodedBytes: entry.encodedBodySize,
        decodedBytes: entry.decodedBodySize,
        status: entry.responseStatus || null
      })
    }
  })

  function scan() {
    timer = null
    if (!active) return
    if (!document.body) return
    const found = new Set()
    const walker = document.createTreeWalker(document.body, NodeFilter.SHOW_TEXT)
    for (let node; (node = walker.nextNode());) {
      const match = label(node.data)
      if (!match) continue
      const el = node.parentElement
      if (el.closest("script,style,textarea,[contenteditable]") || !el.getClientRects().length ||
          getComputedStyle(el).visibility !== "visible") continue
      found.add(match)
    }
    const state = area() + "|" + [...found].sort().join("|")
    if (state !== previous) {
      record([...found].sort().join(" + ") || "нет известных подписей", "ui")
      previous = state
    }
  }
  const changes = new MutationObserver(() => {
    if (!timer) timer = setTimeout(scan, 500)
  })
  function update(paused) {
    if (paused) {
      if (active) record("Диагностика остановлена")
      halt()
      return indicate("#64748b", "Пауза")
    }
    if (active) return
    active = true
    window.dispatchEvent(new CustomEvent("pvz8-mode",{detail:true}))
    previous = ""
    record("Диагностика начата")
    indicate("#15803d", "Диагностика активна")
    changes.observe(document, {subtree:true,childList:true,characterData:true,attributes:true,attributeFilter:["hidden","class","style"]})
    resources.observe({type:"resource"})
    scan()
  }
  document.addEventListener("DOMContentLoaded", () => {
    if (!box.isConnected && box.hasAttribute("aria-label")) document.body?.append(box)
    scan()
  })
  chrome.storage.onChanged.addListener((changes, area) => {
    if (area === "local" && changes.paused) update(changes.paused.newValue)
  })
  chrome.storage.local.get("paused").then(data => update(data.paused))
  document.addEventListener("visibilitychange", () => {
    if (active && !document.hidden) scan()
  })
  window.addEventListener("pagehide", halt)
  window.addEventListener("pageshow", e => {
    if (e.persisted) chrome.storage.local.get("paused").then(data => update(data.paused))
  })
})()
