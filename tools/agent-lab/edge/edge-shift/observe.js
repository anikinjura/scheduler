(() => {
  const tabKey = chrome.runtime.sendMessage("tab-key").catch(() => null)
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
    if (!box.isConnected) document.body.append(box)
  }

  let active = false, previous = "", timer
  function halt() {
    active = false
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
    const eventId = crypto.randomUUID()
    const event = {eventId, at:new Date().toISOString(), area:area(), signal, kind, ...metrics, page, sequence:++sequence, visible:!document.hidden}
    tabKey.then(tab => {
      if (!tab) throw Error("Missing tab key")
      return chrome.storage.local.set({["event-"+eventId]:{...event, tab}})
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
    previous = ""
    record("Диагностика начата")
    indicate("#15803d", "Диагностика активна")
    changes.observe(document.body, {subtree:true,childList:true,characterData:true,attributes:true,attributeFilter:["hidden","class","style"]})
    resources.observe({type:"resource"})
    scan()
  }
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
