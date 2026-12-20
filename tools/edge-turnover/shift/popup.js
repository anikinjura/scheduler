const ui = id => document.getElementById(id)
const storage = chrome.storage.local
async function refresh() {
  const data = await readShiftJournal()
  const keys = Object.keys(data).filter(key => key.startsWith("event-"))
  const today = new Date(Date.now()+10800000).toISOString().slice(0,10)
  const events = keys.map(k=>data[k]).filter(e=>new Date(Date.parse(e.at)+10800000).toISOString().startsWith(today))
  const count = kind => events.filter(e=>e.kind === kind).length
  ui("coverage").textContent = "0.10.1 · Сегодня МСК · HTTP " + count("http") + " · JSON " +
    events.filter(e=>e.kind==="schema" && e.result==="ok").length + " из " + count("schema") + " проверок · Снимков цен " + count("snapshot") + " · Ошибок снимков " + count("snapshot-error")
  const capture = shiftStats(events).capture
  ui("capture").textContent = "С 0.10.1: кандидатов " + capture.detected + " · Сохранено " + capture.saved +
    " · Повторов " + capture.duplicates + " · Отклонено " + capture.rejected + " · Сбоев " + capture.failed +
    " · Пауза " + capture.skipped + " · Неполных " + capture.partial
  ui("export").textContent = "Автоэкспорт · " + (data.exportStatus || "ожидается в 21:15 МСК")
  ui("info").textContent = (data.paused ? "Пауза" : "Сбор разрешён") + " · Событий " + keys.length + " · Вкладок " + new Set(keys.map(k => data[k].tab).filter(Boolean)).size
  ui("toggle").textContent = data.paused ? "Продолжить" : "Стоп во всех вкладках"
  ui("toggle").disabled = false
  ui("toggle").onclick = async () => {
    await storage.set({paused: !data.paused})
    await refresh()
  }
  ui("save").disabled = !keys.length
  ui("save").onclick = async () => {
    const current = await readShiftJournal()
    const events = Object.keys(current).filter(k => k.startsWith("event-"))
      .map(k => current[k]).sort((a,b) => a.at.localeCompare(b.at) || String(a.page).localeCompare(String(b.page)) || a.sequence - b.sequence)
    const a = document.createElement("a")
    a.href = URL.createObjectURL(new Blob([JSON.stringify({version:11,stats:shiftStats(events),events},null,2)],{type:"application/json"}))
    a.download = "pvz-shift-v11.json"
    a.click()
    setTimeout(() => URL.revokeObjectURL(a.href),10000)
  }
  ui("clear").disabled = !data.paused || !keys.length
  ui("clear").onclick = async () => {
    if (!confirm("Удалить события из профиля Edge?")) return
    await removeShiftEvents(keys)
    await refresh()
  }
}
refresh()
