const snapshotJournalProtocol = 2 // carries capture provenance to journal writer
// Bounded local-only queue. Retry identical keys so an uncertain write cannot duplicate data.
function createSnapshotStore({local,session,tabKey,publish=null,tag=row=>row,clock=()=>new Date(),wait=ms=>new Promise(r=>setTimeout(r,ms))}) {
  let queue = Promise.resolve(), pending = 0
  const uuid = value => typeof value === "string" && /^[0-9a-f-]{36}$/.test(value)
  const retry = async action => {
    for (let attempt=1; ; attempt++) {
      try { return await action(attempt) } catch (e) {
        if (attempt === 3) throw e
        await wait(attempt === 1 ? 150 : 600)
      }
    }
  }
  async function submit(raw, context) {
    let input
    try {
      input = pvzValidateBatch(raw)
      if (!uuid(input.batchId) || !uuid(context.page) ||
          !["выдача","поиск","другая страница","приём возврата","отчёт"].includes(context.area) ||
          (input.source === "orders" && context.area !== "выдача")) throw Error("Invalid context")
    } catch { return {ok:false,reason:"processing-error"} }
    const at = clock().toISOString(), day = new Date(Date.parse(at)+10800000).toISOString().slice(0,10)
    const key = "event-snapshot-batch-"+input.batchId
    const base = {kind:"snapshot-batch",at,day,page:context.page,area:context.area,
      source:input.source,signal:"Обработка цен",batchId:input.batchId,
      detected:input.detected,saved:0,duplicates:0,rejected:input.rejected,failed:0,skipped:0,
      partial:0,reasons:{...input.reasons},partialReasons:{},attempts:0}
    async function failure(reason, audit=base) {
      const failed = input.rows.length - audit.duplicates - audit.skipped
      const event = {...audit,saved:0,failed,reasons:{...audit.reasons}}
      const newFailures = failed - (audit.failed || 0)
      if (newFailures) event.reasons[reason] = (event.reasons[reason] || 0) + newFailures
      // Session survives worker suspension; if local storage is full this is visible in exports.
      try { await session.set({[key]:tag(event,context.captureBuild)}) } catch { /* caller shows a live storage error */ }
      return {ok:false,reason}
    }
    if (pending >= 20) return failure("queue-limit")
    pending++
    const job = queue.then(async () => {
      let all, tab
      try {
        all = await retry(()=>local.get(null))
        if (all[key]) return {ok:true}
        tab = await retry(()=>tabKey(context.tabId))
      } catch { return failure("storage-read") }
      const audit = {...base,tab,reasons:{...base.reasons},partialReasons:{}}
      const updates = {}
      if (all.paused) {
        audit.skipped = input.rows.length
        if (audit.skipped) audit.reasons.paused = audit.skipped
      } else {
        let count = Object.keys(all).filter(k=>k.startsWith("event-snapshot-"+day+"-")).length
        for (const snapshot of input.rows) {
          const bytes = new TextEncoder().encode(JSON.stringify({source:input.source,snapshot}))
          const digest = await crypto.subtle.digest("SHA-256",bytes)
          const hash = [...new Uint8Array(digest)].map(n=>n.toString(16).padStart(2,"0")).join("")
          const snapshotKey = "event-snapshot-"+day+"-"+hash
          if (snapshot.issues?.length) {
            audit.partial++
            for (const reason of snapshot.issues) audit.partialReasons[reason] = (audit.partialReasons[reason] || 0) + 1
          }
          if (all[snapshotKey] || updates[snapshotKey]) { audit.duplicates++; continue }
          if (count >= 2000) {
            audit.failed++; audit.reasons["daily-limit"] = (audit.reasons["daily-limit"] || 0) + 1
            continue
          }
          updates[snapshotKey] = {kind:"snapshot",at,day,area:context.area,source:input.source,
            signal:"Наблюдение цены",accounting:"unconfirmed",snapshot,page:context.page,tab,
            observationId:hash,completeness:snapshot.issues?.length ? "partial" : "complete"}
          audit.saved++; count++
        }
      }
      updates[key] = audit
      try {
        const sent=await retry(attempt=>{
          audit.attempts = attempt
          return publish ? publish(updates,input.batchId,Object.values(updates),context.captureBuild) : local.set(updates)
        })
        try { await session.remove(key) } catch { /* local receipt takes precedence */ }
        return {ok:!audit.failed,journalOk:true,nativeStatus:sent?.status || "disabled",reason:audit.failed ? "daily-limit" : undefined}
      } catch { return failure("storage-write",audit) }
    }).catch(()=>failure("processing-error"))
    queue = job.then(()=>{},()=>{}).finally(()=>{pending--})
    return job
  }
  return {submit}
}
