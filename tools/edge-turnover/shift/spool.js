// Test-only durable publisher. No event-* keys are read to construct a packet.
const SPOOL_INDEX = "edge-native-index"
const SPOOL_PREFIX = "edge-native-packet-"
function createEdgeSpool({local,send,clock=()=>Date.now(),limit=4000,maxBytes=3*1024*1024,
                         ageMs=14*86400000,alarmMax=32,waitMs=60000}) {
  let chain=Promise.resolve()
  const serial = action => {
    const current=chain.then(action)
    chain=current.catch(()=>{})
    return current
  }
  async function index() {
    return (await local.get(SPOOL_INDEX))[SPOOL_INDEX] || {pending:[],bytes:0,overflow:0,lastReceipt:null}
  }
  function narrowedPrice(snapshot,level=0) {
    const out={}
    for (const name of level===0 ? ["postingId","orderId","price","currencyCode","statusGroup","issues"]
                                 : ["id","price","currencyCode"]) {
      if (Object.hasOwn(snapshot,name)) out[name]=snapshot[name]
    }
    const group=level===0 ? "items" : level===1 ? "exemplars" : null
    if (group && Array.isArray(snapshot[group])) out[group]=snapshot[group].map(row=>narrowedPrice(row,level+1))
    return out
  }
  function narrow(row, version) {
    if (row.kind==="snapshot") {
      const {kind,at,area,source,observationId,accounting,completeness}=row
      return {kind,at,area,source,observationId,accounting,completeness,
        ...(version===2 ? {snapshot:narrowedPrice(row.snapshot)} : {issues:row.snapshot.issues || []})}
    }
    return row
  }
  const bytesOf=packet=>new TextEncoder().encode(JSON.stringify(packet)).length
  async function partId(batchId,index) {
    const digest=new Uint8Array(await crypto.subtle.digest("SHA-256",new TextEncoder().encode(batchId+":"+index)))
    digest[6]=(digest[6]&15)|64
    digest[8]=(digest[8]&63)|128
    const h=[...digest.slice(0,16)].map(b=>b.toString(16).padStart(2,"0")).join("")
    return h.slice(0,8)+"-"+h.slice(8,12)+"-"+h.slice(12,16)+"-"+h.slice(16,20)+"-"+h.slice(20)
  }
  async function packets(batchId,rows,version) {
    const first={ingressVersion:version,batchId,events:rows.map(row=>narrow(row,version))}
    if (first.events.length<=101 && bytesOf(first)<=128*1024) return {parts:[first],overflow:0}
    if (version!==2) return {parts:[],overflow:1}
    const groups=[]
    let selected=[],overflow=0
    for (const row of first.events) {
      if (bytesOf({...first,events:[row]})>128*1024) { overflow++; continue }
      if (selected.length>=101 || bytesOf({...first,events:[...selected,row]})>128*1024) {
        groups.push(selected); selected=[]
      }
      selected.push(row)
    }
    if (selected.length) groups.push(selected)
    return {parts:await Promise.all(groups.map(async(events,i)=>({...first,batchId:await partId(batchId,i),events}))),overflow}
  }
  async function append(updates,batchId,rows,version=1) {
    return serial(async ()=>{
      const pending=await index()
      const {parts,overflow}=await packets(batchId,rows,version)
      const additions=parts.map(packet=>[SPOOL_PREFIX+packet.batchId,packet,bytesOf(packet)])
        .filter(([key])=>!pending.pending.some(p=>p.key===key))
      const size=additions.reduce((sum,row)=>sum+row[2],0)
      if (pending.bytes+size>maxBytes || pending.pending.length+additions.length>limit) {
        pending.overflow++
        await local.set({...updates,[SPOOL_INDEX]:pending})
        return {status:"overflow"}
      }
      pending.overflow+=overflow
      for (const [key,packet,bytes] of additions) {
        pending.pending.push({key,bytes,created:clock(),attemptAt:0,attempts:0,blocked:false})
        pending.bytes+=bytes
      }
      await local.set({...updates,[SPOOL_INDEX]:pending,...Object.fromEntries(additions.map(([key,p])=>[key,p]))})
      return {status:overflow ? "overflow" : "pending"}
    })
  }
  let draining=false
  async function drain() {
    if (draining) return
    draining=true
    try {
      for (let i=0;i<alarmMax;i++) {
        const job=await serial(async ()=>{
          const state=await index(), now=clock()
          for (const p of state.pending) if (now-(p.operatorRetryAt ?? p.created)>ageMs) p.blocked=true
          const next=state.pending.find(p=>!p.blocked && p.attemptAt<=now)
          if (!next) { await local.set({[SPOOL_INDEX]:state}); return }
          const packet=(await local.get(next.key))[next.key]
          next.attempts++
          next.attemptAt=now+Math.min(waitMs*2**Math.min(next.attempts-1,8),60*60000)
          if (!packet) next.blocked=true
          await local.set({[SPOOL_INDEX]:state})
          return packet ? {next,packet} : undefined
        })
        if (!job) break
        const result=await send(job.packet)
        await serial(async ()=>{
          const state=await index(), current=state.pending.find(p=>p.key===job.next.key)
          if (!current) return
          if (result.status==="acked") {
            state.lastReceipt=result.receiptId
            state.lastCode=null
            state.pending=state.pending.filter(p=>p.key!==current.key)
            state.bytes-=current.bytes
            // First advance durable metadata; a surviving unindexed payload is
            // harmless and retried cleanup is not needed to preserve identity.
            await local.set({[SPOOL_INDEX]:state,[current.key]:null})
            try { await local.remove(current.key) } catch { /* compact null tombstone */ }
          } else if (result.status==="blocked") {
            current.blocked=true
            await local.set({[SPOOL_INDEX]:state})
          } else {
            state.lastCode=result.code || "host_unavailable"
            await local.set({[SPOOL_INDEX]:state})
          }
        })
        if (result.status==="retry") break
      }
    } finally { draining=false }
  }
  function retryBlocked() {
    return serial(async ()=>{
      const state=await index()
      for (const p of state.pending) if (p.blocked) {
        p.blocked=false; p.attemptAt=0; p.attempts=0; p.operatorRetryAt=clock()
      }
      await local.set({[SPOOL_INDEX]:state})
    })
  }
  return {append,drain,retryBlocked}
}
