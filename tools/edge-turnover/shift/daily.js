const dailyExportProtocol = 2 // versioned serializer and same-day repair
const local = chrome.storage.local
const dayMs = 86400000
const moscow = time => new Date(time + 3 * 3600000).toISOString()
const dayOf = time => moscow(time).slice(0,10)

async function exportDays(now = Date.now()) {
  const snapshot = await readShiftJournal()
  const today = dayOf(now)
  const cutoff = dayOf(now - 7 * dayMs)
  const days = new Map()
  for (const [key,event] of Object.entries(snapshot)) {
    if (!key.startsWith("event-")) continue
    const day = dayOf(Date.parse(event.at))
    if (day > today || (day === today && moscow(now).slice(11,16) < "21:15")) continue
    if (!days.has(day)) days.set(day, [])
    days.get(day).push([key,event])
  }
  for (const day of [...days.keys()].sort()) {
    const rows = days.get(day).sort(([a,x],[b,y]) => x.at.localeCompare(y.at) ||
      String(x.page).localeCompare(String(y.page)) || x.sequence - y.sequence || a.localeCompare(b))
    const events = rows.map(([,event]) => event)
    const marker = "export-" + day
    const json = JSON.stringify(shiftExportDocument(events, {day,timezone:"Europe/Moscow"}))
    const hash = Array.from(new Uint8Array(await crypto.subtle.digest("SHA-256",
      new TextEncoder().encode(json)))).join("-")
    let state = snapshot[marker]
    if (state && !state.complete) {
      const [item] = await chrome.downloads.search({id:state.id})
      if (item?.state === "in_progress") continue
      if (item?.state === "complete" && item.exists) {
        state.complete = true
        await local.set({[marker]:state, exportStatus:day + " · сохранено " + state.count})
      }
    }
    // A previous exporter (including a pre-stamp marker) may have left an
    // invalid same-day file. Regenerate once with this loaded serializer.
    if (state?.complete && day === today && state.exporterBuild === currentExtensionBuild()) continue
    const superseded = state?.complete && state.exporterBuild !== currentExtensionBuild()
    if (superseded && Number.isInteger(state.count) && events.length < state.count) {
      // A manual cleanup may have removed journal rows. Preserve the earlier
      // complete file; recover it explicitly rather than export a smaller copy.
      await local.set({exportStatus:day + " · прежний файл сохранён: журнал неполный"})
      continue
    }
    if (state?.complete && state.hash === hash) {
      if (day <= cutoff) await removeShiftEvents([...rows.map(([key]) => key), marker])
      continue
    }
    const filename = "PVZ-Diagnostics/pvz-shift-" + day + ".json"
    const id = await chrome.downloads.download({
      filename, saveAs:false, conflictAction:superseded ? "uniquify" : "overwrite",
      url:"data:application/json;charset=utf-8," + encodeURIComponent(json)
    })
    await local.set({[marker]:{id,hash,count:events.length,exporterBuild:currentExtensionBuild()}, exportStatus:day + " · скачивание"})

  }
}

let queue = Promise.resolve()
function enqueue(action) {
  queue = queue.then(action).catch(() => local.set({exportStatus:"Ошибка экспорта. Проверьте загрузки Edge."}))
}
function schedule() {
  chrome.alarms.create("shift-export", {periodInMinutes:5,
    when:(Math.floor(Date.now()/300000)+1)*300000})
  enqueue(() => exportDays())
}
chrome.runtime.onInstalled.addListener(schedule)
chrome.runtime.onStartup.addListener(schedule)
chrome.alarms.onAlarm.addListener(alarm => {
  if (alarm.name === "shift-export") enqueue(() => exportDays())
})
