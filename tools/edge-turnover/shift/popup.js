const ui = id => document.getElementById(id)
const storage = chrome.storage.local
async function refresh() {
  const data = await readShiftJournal()
  const native=data["edge-native-index"] || { pending:[],overflow:0,lastReceipt:null }
  const enabled=data["edge-native-test-enabled"]===true
  const transient=await chrome.runtime.sendMessage("edge-native-transient").catch(()=>null)
  const pendingPrices=native.pending.filter(p=>p.version===2).length
  const deferred=native.deferred?.length || 0
  const deferredBlocked=native.deferred?.some(ref=>ref.blocked) || false
  const ackTime=Number.isFinite(native.lastAckAt) ? new Date(native.lastAckAt).toLocaleTimeString("ru-RU") : "нет"
  ui("edgeNativeStatus").textContent="Локальный тест: "+(enabled?"включен":"выключен")+
    " · очередь "+native.pending.length+" (цены "+pendingPrices+") · ждут места "+deferred+
    " · блок "+native.pending.filter(p=>p.blocked).length+" · только JSON "+(native.manualCount||0)+
    " · последняя локальная квитанция "+ackTime+
    (native.lastCode?" · повтор ожидается":"")+
    (transient?.code?" · временный статус: "+transient.code:"")+
    (native.lastDeferredCode?" · "+native.lastDeferredCode:"")
  const priceEnabled=data["edge-native-price-test-enabled"]===true
  ui("edgePriceToggle").disabled=!enabled
  ui("edgePriceToggle").textContent=priceEnabled?"Приостановить передачу цен":"Включить локальные цены (test/v5)"
  ui("edgePriceToggle").onclick=async()=>{
    if (priceEnabled || confirm("Хост и SQLite v5 уже настроены в тестовой копии? Цены остаются на этом устройстве."))
      await storage.set({"edge-native-price-test-enabled":!priceEnabled})
    await refresh()
  }
  ui("edgeNativeStatus").style.color=native.overflow || deferredBlocked || transient?.code || native.pending.some(p=>p.blocked) ? "#c62828" : ""
  ui("edgeNativeReplay").disabled=!enabled || (!deferredBlocked && !native.pending.some(p=>p.blocked))
  ui("edgeNativeReplay").onclick=async()=>{
    if (confirm("Повторить сохранённые пакеты без изменения ID и данных?")) {
      await chrome.runtime.sendMessage("retry-native-test")
      await refresh()
    }
  }
  ui("edgeNativeToggle").textContent=enabled?"Выключить локальный тест":"Разрешить локальный тест"
  ui("edgeNativeToggle").onclick=async()=>{
    if (enabled || await chrome.permissions.request({permissions:["nativeMessaging"]}))
      await storage.set({"edge-native-test-enabled":!enabled})
    await refresh()
  }
  const keys = Object.keys(data).filter(key => key.startsWith("event-"))
  const today = new Date(Date.now()+10800000).toISOString().slice(0,10)
  const events = keys.map(k=>data[k]).filter(e=>new Date(Date.parse(e.at)+10800000).toISOString().startsWith(today))
  const count = kind => events.filter(e=>e.kind === kind).length
  const workerBuild = await chrome.runtime.sendMessage("edge-export-build").catch(()=>null)
  const build = currentExtensionBuild()
  const aligned = compatibleRuntimeBuild(workerBuild)
  ui("build").textContent = "Сборка расширения: " + build + (aligned ? "" :
    " · разные версии/worker не подтверждён: перезагрузите расширение и вкладки")
  ui("build").style.color = aligned ? "" : "#c62828"
  ui("coverage").textContent = "Сегодня (МСК) · HTTP " + count("http") + " · JSON " +
    events.filter(e=>e.kind==="schema" && e.result==="ok").length + " из " + count("schema") + " проверок · Снимков цен " + count("snapshot") + " · Ошибок снимков " + count("snapshot-error")
  const capture = shiftStats(events).capture
  ui("capture").textContent = "За сегодня (МСК): кандидатов " + capture.detected + " · Сохранено " + capture.saved +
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
    a.href = URL.createObjectURL(new Blob([JSON.stringify(shiftExportDocument(events),null,2)],{type:"application/json"}))
    a.download = "pvz-shift-v11.json"
    a.click()
    setTimeout(() => URL.revokeObjectURL(a.href),10000)
  }
  ui("clear").disabled = !data.paused || !keys.length
  ui("clear").onclick = async () => {
    if (!confirm("Удалить события из профиля Edge?")) return
    let protectedCount=0, failed=false
    for (let at=0;at<keys.length;at+=1000) {
      const report=await chrome.runtime.sendMessage({kind:"prune-edge-journal",keys:keys.slice(at,at+1000)})
        .catch(()=>null)
      if (!report?.ok) { failed=true; break }
      protectedCount+=report.protectedCount || 0
    }
    await refresh()
    if (failed) ui("info").textContent+=" · Очистка не подтверждена полностью"
    if (protectedCount) ui("info").textContent+=" · Защищённые снимки оставлены: "+protectedCount
  }
}
refresh()
