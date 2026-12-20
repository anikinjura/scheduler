import { category, schema, source, monetaryFields } from "./schema.mjs"

const ui = id => document.getElementById(id)
const network = chrome.devtools.network
const tab = chrome.devtools.inspectedWindow.tabId
const duration = 14 * 3600000
let db, timer, deadline, sequence = 0, pending = 0, count = 0, skipped = 0, error = ""
const preview = []
const stats = new Map()

function render() {
  ui("money").textContent = "Ответов с полем · " + ([...stats].map(([key,n]) => key + " × " + n).join(", ") || "пока нет")
  const busy = !!timer || pending > 0
  ui("start").disabled = busy || !db || !!error
  ui("stop").disabled = !timer
  ui("save").disabled = busy || !count
  ui("clear").disabled = busy || !db
  ui("state").textContent = [timer ? "Идёт запись" : "Остановлено",
    "Сохранено " + count, "Из них пропущено " + skipped, "Обрабатывается " + pending, error].join(" · ")
  ui("preview").textContent = JSON.stringify(preview, null, 2)
}

function stop() {
  network.onRequestFinished.removeListener(inspect)
  clearTimeout(timer)
  timer = null
  render()
}

function transaction(mode, action) {
  return new Promise((resolve, reject) => {
    const tx = db.transaction("events", mode)
    const request = action(tx.objectStore("events"))
    tx.oncomplete = () => resolve(request.result)
    tx.onabort = () => reject(tx.error)
  })
}

function show(event) {
  for (const key of monetaryFields(event.fields)) stats.set(key, (stats.get(key) || 0) + 1)
  count++
  if (event.skipped) skipped++
  preview.unshift(event)
  preview.length = Math.min(3, preview.length)
}

async function persist(event) {
  try {
    await transaction("readwrite", store => store.add(event))
    show(event)
  } catch {
    error = "Запись прервана. Проверьте свободное место и сохраните журнал."
    stop()
  } finally {
    pending--
    render()
  }
}

function inspect(entry) {
  if (!timer || Date.now() >= deadline) return stop()
  const raw = entry.request.url
  const group = category(raw)
  if (!group || !entry.response.content.mimeType?.toLowerCase().includes("json")) return
  const event = {tab, scenario: ui("scenario").value,
    method: ["GET","POST","PUT","PATCH","DELETE"].includes(entry.request.method) ? entry.request.method : "other", sequence: ++sequence, observedAt: new Date().toISOString(),
    group, source: source(raw), status: entry.response.status}
  pending++
  let finished = false
  function finish(data) {
    if (finished) return
    finished = true
    clearTimeout(timeout)
    persist({...event, ...data})
  }
  const timeout = setTimeout(() => finish({skipped:"timeout"}), 10000)
  if (entry.response.content.size > 1000000) return finish({skipped:"size"})
  try {
    entry.getContent((body, encoding) => {
      try {
        if (encoding || !body || body.length > 1000000) return finish({skipped:"content"})
        finish({fields:schema(JSON.parse(body))})
      } catch {
        finish({skipped:"invalid-or-limit"})
      }
    })
  } catch {
    finish({skipped:"unavailable"})
  }
}

ui("start").onclick = () => {
  deadline = Date.now() + duration
  timer = setTimeout(stop, duration)
  network.onRequestFinished.addListener(inspect)
  render()
}
ui("stop").onclick = stop
ui("save").onclick = async () => {
  const events = await transaction("readonly", store => store.getAll())
  const a = document.createElement("a")
  a.href = URL.createObjectURL(new Blob([JSON.stringify({version:3, events, skipped, fieldCounts:Object.fromEntries(stats)}, null, 2)], {type:"application/json"}))
  a.download = "pvz-schema-v3.json"
  a.click()
  setTimeout(() => URL.revokeObjectURL(a.href), 10000)
}
ui("clear").onclick = async () => {
  if (!confirm("Удалить сохранённые схемы из этого профиля Edge?")) return
  await transaction("readwrite", store => store.clear())
  stats.clear()
  sequence = count = skipped = preview.length = 0
  error = ""
  render()
}

render()
const open = indexedDB.open("pvz-schema", 1)
open.onupgradeneeded = () => open.result.createObjectStore("events", {keyPath:["observedAt","tab","sequence"]})
open.onerror = () => { error = "Локальное хранилище недоступно"; render() }
open.onsuccess = async () => {
  db = open.result
  const events = await transaction("readonly", store => store.getAll())
  events.forEach(show)
  sequence = count
  render()
}
