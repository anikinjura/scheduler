const ui = id => document.getElementById(id)
const storage = chrome.storage.local
async function refresh() {
  const data = await storage.get(null)
  const keys = Object.keys(data).filter(key => key.startsWith("event-"))
  ui("info").textContent = (data.paused ? "Пауза" : "Сбор разрешён") + " · Событий " + keys.length
  ui("toggle").textContent = data.paused ? "Продолжить" : "Стоп"
  ui("toggle").disabled = false
  ui("toggle").onclick = async () => {
    await storage.set({paused: !data.paused})
    await refresh()
  }
  ui("save").disabled = !keys.length
  ui("save").onclick = async () => {
    const current = await storage.get(null)
    const events = Object.keys(current).filter(k => k.startsWith("event-"))
      .map(k => current[k]).sort((a,b) => a.at.localeCompare(b.at))
    const a = document.createElement("a")
    a.href = URL.createObjectURL(new Blob([JSON.stringify({version:4,events},null,2)],{type:"application/json"}))
    a.download = "pvz-shift-v4.json"
    a.click()
    setTimeout(() => URL.revokeObjectURL(a.href),10000)
  }
  ui("clear").disabled = !data.paused || !keys.length
  ui("clear").onclick = async () => {
    if (!confirm("Удалить события из профиля Edge?")) return
    await storage.remove(keys)
    await refresh()
  }
}
refresh()
