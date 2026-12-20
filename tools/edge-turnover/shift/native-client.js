// Test Native Messaging: only a matching durable receipt authorizes spool deletion.
function createNativeClient(send, {timeoutMs=5000, delay=(reject,ms)=>setTimeout(reject,ms), cancel=clearTimeout}={}) {
  return async batch => {
    let alarm
    try {
      const result = await Promise.race([
        Promise.resolve().then(()=>send({protocolVersion:1,kind:"sendBatch",batch})),
        new Promise((_,reject)=>{ alarm=delay(()=>reject(Error("native-timeout")),timeoutMs) }),
      ])
      if (result?.protocolVersion !== 1 || result.batchId !== batch.batchId) return {status:"retry"}
      if (["accepted","duplicate"].includes(result.status) && /^[a-f0-9]{32}$/.test(result.receiptId))
        return {status:"acked",receiptId:result.receiptId}
      if (result.status==="retry" && ["edge_storage_limit","edge_receipt_limit","edge_price_limit","edge_price_provenance_limit","edge_price_requires_v5","local_unavailable"].includes(result.code))
        return {status:"retry",code:result.code}
      if (result.status==="rejected") return {status:"blocked"}
      return {status:"retry"}
    } catch { return {status:"retry"} }
    finally { if (alarm !== undefined) cancel(alarm) }
  }
}
