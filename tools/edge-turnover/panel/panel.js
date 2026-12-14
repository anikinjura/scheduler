import { category, schema } from "./schema.mjs"

const button = id => document.getElementById(id)
const network = chrome.devtools.network
let timer, session = 0, events = [], skipped = 0

function render() {
  button("state").textContent = (timer ? "Идёт запись" : "Остановлено") +
    " · Схем " + events.length + " · Пропущено подходящих ответов " + skipped
  button("preview").textContent = JSON.stringify(events, null, 2)
  button("save").disabled = !!timer || !events.length
}

function inspect(entry) {
  const group = category(entry.request.url)
  if (!group || !entry.response.content.mimeType?.includes("json")) return
  const current = session
  const size = entry.response.content.size
  if (size > 1000000 || events.length >= 100) {
    skipped++
    return render()
  }
  entry.getContent((body, encoding) => {
    if (session !== current || !timer) return
    try {
      if (encoding || !body || body.length > 1000000 || events.length >= 100) throw Error()
      const fields = schema(JSON.parse(body))
      events.push({group, fields})
    } catch {
      skipped++
    }
    render()
  })
}

function stop() {
  button("start").disabled = false
  button("stop").disabled = true
  network.onRequestFinished.removeListener(inspect)
  clearTimeout(timer)
  timer = null
  render()
}

button("start").onclick = () => {
  session++
  timer = setTimeout(stop, 300000)
  network.onRequestFinished.addListener(inspect)
  button("start").disabled = true
  button("stop").disabled = false
  events = []
  skipped = 0
  render()
}
button("stop").onclick = stop
button("save").onclick = () => {
  const a = document.createElement("a")
  a.href = URL.createObjectURL(new Blob([JSON.stringify({events, skipped}, null, 2)], {type:"application/json"}))
  a.download = "pvz-schema.json"
  a.click()
  setTimeout(() => URL.revokeObjectURL(a.href), 10000)
}
