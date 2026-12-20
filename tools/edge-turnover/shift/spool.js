// Test-only durable publisher. No event-* keys are read to construct a packet.
const SPOOL_INDEX = "edge-native-index"
const SPOOL_PREFIX = "edge-native-packet-"
// Storage may reorder object keys at any depth, but not array elements.
// A missing top-level storage result is distinct from a JSON null.
function sameStorageJSON(left,right) {
  function jsonKeys(value,array) {
    if (!array) {
      const proto=Object.getPrototypeOf(value)
      const ctor=proto && Object.getOwnPropertyDescriptor(proto,"constructor")?.value
      if (proto!==null && (Object.getPrototypeOf(proto)!==null || typeof ctor!=="function" ||
          ctor.name!=="Object" || ctor.prototype!==proto)) return null
    }
    const keys=Object.keys(value)
    if (Reflect.ownKeys(value).length!==keys.length+(array?1:0) ||
        (array && (keys.length!==value.length || keys.some((key,i)=>key!==String(i))))) return null
    return keys
  }
  function visit(a,b,depth) {
    if (a===null || b===null) return a===b
    if (typeof a!==typeof b || depth>128) return false
    if (typeof a==="number") return Number.isFinite(a) && a===b
    if (typeof a==="string" || typeof a==="boolean") return a===b
    if (typeof a!=="object") return false
    const array=Array.isArray(a)
    if (array!==Array.isArray(b)) return false
    const ak=jsonKeys(a,array), bk=jsonKeys(b,array)
    if (!ak || !bk || ak.length!==bk.length) return false
    return ak.every(key=>{
      const av=Object.getOwnPropertyDescriptor(a,key), bv=Object.getOwnPropertyDescriptor(b,key)
      return !!bv?.enumerable && Object.hasOwn(av,"value") && Object.hasOwn(bv,"value") &&
        visit(av.value,bv.value,depth+1)
    })
  }
  return left===undefined || right===undefined ? left===right : visit(left,right,0)
}

function createEdgeSpool({local,send,clock=()=>Date.now(),limit=4000,maxBytes=3*1024*1024,
                         authorize=async()=>({general:true,prices:true}),
                         ageMs=14*86400000,alarmMax=32,waitMs=60000,deferredLimit=512,recoveryMax=16,scanMax=128,
                         capacityBytes=local.QUOTA_BYTES,reserveBytes=512*1024}) {
  let chain=Promise.resolve()
  const serial = action => {
    const current=chain.then(action)
    chain=current.catch(()=>{})
    return current
  }
  async function index() {
    const existing=(await local.get(SPOOL_INDEX))[SPOOL_INDEX]
    return {pending:[],bytes:0,overflow:0,lastReceipt:null,deferred:[],manualCount:0,...existing}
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
  let transientCode=null
  const quotaError=error=>/\bQUOTA_BYTES\b|\bquota exceeded\b/i.test(String(error?.message||""))
  const same=sameStorageJSON
  function measured(writes) {
    return Object.entries(writes).reduce((n,[k,v])=>n+bytesOf(k)-2+bytesOf(v),0)
  }
  async function fits(writes) {
    if (!Number.isFinite(capacityBytes) || typeof local.getBytesInUse!=="function") return true
    try {
      const current=await local.getBytesInUse(null)
      const replaced=await local.getBytesInUse(Object.keys(writes))
      return current-replaced+measured(writes)<=Math.max(0,capacityBytes-reserveBytes)
    } catch { return true } // Actual storage result remains authoritative.
  }
  async function persist(writes) {
    try { await local.set(writes); return true }
    catch (error) {
      if (!quotaError(error)) throw error
      const seen=await local.get(Object.keys(writes))
      if (Object.entries(writes).every(([key,value])=>same(seen[key],value))) return true
      return false
    }
  }
  async function storeOnlyJournal(updates,version) {
    const current=await index()
    current.overflow++
    current.lastDeferredCode="manual_json"
    if (version===2) current.manualCount+=Object.entries(updates)
      .filter(([key,row])=>key.startsWith("event-snapshot-") && row.kind==="snapshot").length
    if (await persist({...updates,[SPOOL_INDEX]:current})) {
      transientCode=null
      return {status:version===2?"manual_json":"overflow"}
    }
    if (!await persist(updates)) throw Error("QUOTA_BYTES journal write")
    transientCode="manual_json"
    return {status:version===2?"manual_json":"overflow",transient:true}
  }
  async function storeDeferred(updates,version) {
    const current=await index()
    const deferred=defer(current,updates,version)
    current.overflow++
    if (deferred && await persist({...updates,[SPOOL_INDEX]:current})) {
      transientCode=null
      return {status:"deferred"}
    }
    return storeOnlyJournal(updates,version)
  }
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
  function canAdd(state,pairs) {
    return state.pending.length+pairs.length<=limit && state.bytes+pairs.reduce((n,r)=>n+r[2],0)<=maxBytes
  }
  function stage(state,pairs) {
    for (const [key,packet,bytes] of pairs) {
      state.pending.push({key,bytes,created:clock(),attemptAt:0,attempts:0,blocked:false,version:packet.ingressVersion})
      state.bytes+=bytes
    }
    return Object.fromEntries(pairs.map(([key,p])=>[key,p]))
  }
  function defer(state,updates,version) {
    let count=0
    if (version===2) for (const [source,row] of Object.entries(updates)) {
      if (!source.startsWith("event-snapshot-") || row.kind!=="snapshot") continue
      if (state.deferred.some(ref=>ref.source===source)) { count++; continue }
      const probe={ingressVersion:2,batchId:"00000000-0000-4000-8000-000000000000",events:[narrow(row,2)]}
      if (state.deferred.length>=deferredLimit || bytesOf(probe)>128*1024) {
        state.manualCount++; state.lastDeferredCode="manual_json"; continue
      }
      state.deferred.push({source,created:clock()})
      count++
    }
    return count
  }
  async function writeRecovery(changes) {
    const keys=Object.keys(changes)
    let before
    try { before=await local.get(keys) } catch { return "uncertain" }
    // A previous incomplete attempt can leave the same deterministic packet.
    // Reuse it, but never replace a different payload occupying that key.
    if (keys.some(key=>key!==SPOOL_INDEX && before[key]!=null && !same(before[key],changes[key])))
      return "uncertain"
    let rejected=false
    try { await local.set(changes) }
    catch (error) {
      if (!quotaError(error)) throw error
      rejected=true
    }
    let after
    try { after=await local.get(keys) } catch { return "uncertain" }
    if (keys.every(key=>same(after[key],changes[key]))) return "saved"
    if (rejected && keys.every(key=>same(after[key],before[key]))) return "unchanged"
    return "uncertain"
  }

  async function confirmRecovery(original,state) {
    const tentative=state.pending.filter(p=>p.recoverySource)
    if (!tentative.length) return "saved"
    const wanted=tentative.flatMap(p=>[p.key,p.recoverySource])
    let actual
    try { actual=await local.get(wanted) } catch { return "uncertain" }
    const clean=structuredClone(state)
    for (const entry of clean.pending.filter(p=>p.recoverySource)) {
      const row=actual[entry.recoverySource], packet=actual[entry.key]
      if (!row || row.kind!=="snapshot" || !packet ||
          !same(packet,{ingressVersion:2,batchId:entry.key.slice(SPOOL_PREFIX.length),events:[narrow(row,2)]}))
        return "uncertain"
      delete entry.recoverySource
    }
    if (await writeRecovery({[SPOOL_INDEX]:clean})!=="saved") return "uncertain"
    Object.assign(original,clean)
    return "saved"
  }

  async function promote(original) {
    if (original.pending.some(p=>p.recoverySource)) {
      if (await confirmRecovery(original,original)!=="saved") {
        transientCode="deferred_uncertain"
        return "uncertain"
      }
      transientCode=null
    }
    if (!original.deferred.length) return
    const state=structuredClone(original)
    let gate
    try { gate=await authorize() } catch { return }
    if (!gate?.general || !gate.prices) return
    let changed=false
    const remove=new Set(), candidates=[]
    for (const ref of state.deferred.filter(ref=>!ref.blocked).slice(0,recoveryMax)) {
      if (clock()-(ref.operatorRetryAt ?? ref.created)>ageMs) {
        ref.blocked=true;state.lastDeferredCode="deferred_expired";changed=true
        continue
      }
      const row=(await local.get(ref.source))[ref.source]
      if (!row || row.kind!=="snapshot") {
        remove.add(ref.source);state.manualCount++;state.lastDeferredCode="deferred_missing";changed=true
        continue
      }
      const batchId=await partId("journal-recovery:"+ref.source,0)
      const key=SPOOL_PREFIX+batchId
      const packet={ingressVersion:2,batchId,events:[narrow(row,2)]}
      const size=bytesOf(packet)
      if (size>128*1024 || size>maxBytes) {
        ref.blocked=true;state.lastDeferredCode="manual_json";changed=true
        continue
      }
      if (state.pending.some(p=>p.key===key)) {
        let existing
        try { existing=(await local.get(key))[key] } catch { /* leave source protected */ }
        if (!same(existing,packet)) {
          transientCode="deferred_uncertain"
          return "uncertain"
        }
        remove.add(ref.source);changed=true
        continue
      }
      if (!canAdd(state,[...candidates.map(pair=>pair.row),[key,packet,size]])) break
      candidates.push({source:ref.source,row:[key,packet,size]})
    }
    function candidate(count) {
      const current=structuredClone(state)
      const selected=candidates.slice(0,count)
      const owned=new Set([...remove,...selected.map(pair=>pair.source)])
      current.deferred=current.deferred.filter(ref=>!owned.has(ref.source))
      const writes=stage(current,selected.map(pair=>pair.row))
      const sourceByKey=new Map(selected.map(pair=>[pair.row[0],pair.source]))
      for (const entry of current.pending) {
        const source=sourceByKey.get(entry.key)
        if (source) entry.recoverySource=source
      }
      return {current,changes:{...writes,[SPOOL_INDEX]:current}}
    }
    // Try the whole group first; choose a smaller coherent index+payload
    // bundle when the soft byte budget cannot accommodate all prices.
    for (let count=candidates.length;count>0 || changed;count=Math.floor(count/2)) {
      const {current,changes}=candidate(count)
      if (count && !await fits(changes)) {
        if (count===1 && !changed) break
        continue
      }
      const outcome=await writeRecovery(changes)
      if (outcome==="uncertain") {
        transientCode="deferred_uncertain"
        return "uncertain"
      }
      if (outcome==="unchanged") {
        if (count>1 || (count===1 && changed)) continue
        break
      }
      if (await confirmRecovery(current,current)!=="saved") {
        transientCode="deferred_uncertain"
        return "uncertain"
      }
      Object.assign(original,current)
      transientCode=null
      return
    }
    if (changed || candidates.length) transientCode="deferred_quota"
  }

  async function append(updates,batchId,rows,version=1) {
    return serial(async ()=>{
      let pending=await index()
      if (version===1 && pending.deferred.some(ref=>!ref.blocked)) {
        const result=await promote(pending)
        if (result==="uncertain") {
          if (!await persist(updates)) throw Error("QUOTA_BYTES journal write")
          return {status:"uncertain",transient:true}
        }
        pending=await index()
      }
      const {parts,overflow}=await packets(batchId,rows,version)
      const additions=parts.map(packet=>[SPOOL_PREFIX+packet.batchId,packet,bytesOf(packet)])
        .filter(([key])=>!pending.pending.some(p=>p.key===key))
      let prioritize=false
      if (version===1 && pending.deferred.some(ref=>!ref.blocked)) {
        try { const gate=await authorize(); prioritize=!!(gate.general && gate.prices) } catch { /* do not send */ }
      }
      if (!canAdd(pending,additions) || prioritize) return storeDeferred(updates,version)
      pending.overflow+=overflow
      pending.manualCount+=overflow
      if (overflow) pending.lastDeferredCode="manual_json"
      const queued=stage(pending,additions)
      const changes={...updates,...queued,[SPOOL_INDEX]:pending}
      if (await fits(changes) && await persist(changes)) {
        transientCode=null
        return {status:overflow ? "overflow" : "pending"}
      }
      // A quota response may have arrived after persistence. Never create a
      // second recovery ID for any packet whose index or bytes are visible.
      const current=await index()
      if (additions.some(([key])=>current.pending.some(p=>p.key===key))) {
        if (await persist(changes)) return {status:"pending"}
        transientCode="uncertain_storage"
        if (!await persist(updates)) throw Error("QUOTA_BYTES journal write")
        return {status:"uncertain",transient:true}
      }
      const keys=Object.keys(queued)
      const observed=keys.length ? await local.get(keys) : {}
      if (keys.some(key=>observed[key]!==undefined && observed[key]!==null)) {
        transientCode="uncertain_storage"
        if (!await persist(updates)) throw Error("QUOTA_BYTES journal write")
        return {status:"uncertain",transient:true}
      }
      return storeDeferred(updates,version)
    })
  }
  async function pruneJournal(keys) {
    return serial(async ()=>{
      const state=await index(), protectedKeys=new Set([...state.deferred.map(ref=>ref.source),...state.pending.map(p=>p.recoverySource).filter(Boolean)])
      const allowed=keys.filter(key=>typeof key==="string" && key.startsWith("event-") && !protectedKeys.has(key))
      const kept=keys.some(key=>protectedKeys.has(key))
      if (!kept) allowed.push(...keys.filter(key=>/^export-\d{4}-\d{2}-\d{2}$/.test(key)))
      if (allowed.length) await local.remove(allowed)
      return allowed
    })
  }
  let draining=false
  async function drain() {
    if (draining) return
    draining=true
    try {
      const skipped=new Set()
      let initial
      try { initial=await authorize() } catch { return }
      if (!initial?.general) return
      let pricesOff=!initial.prices, inspected=0
      for (let sends=0;sends<alarmMax && inspected<scanMax;) {
        const job=await serial(async ()=>{
          const state=await index(), now=clock()
          if (await promote(state)==="uncertain") return
          let changed=false
          for (const p of state.pending) if (!p.blocked && now-(p.operatorRetryAt ?? p.created)>ageMs) {
            p.blocked=true; changed=true
          }
          const next=state.pending.find(p=>!p.blocked && !p.recoverySource && p.attemptAt<=now && !skipped.has(p.key) && !(pricesOff && p.version===2))
          const packet=next ? (await local.get(next.key))[next.key] : null
          if (next && !packet) { next.blocked=true; changed=true }
          if (packet && next.version===undefined) { next.version=packet.ingressVersion; changed=true }
          if (changed) await local.set({[SPOOL_INDEX]:state})
          return packet ? {next,packet} : undefined
        })
        if (!job) break
        inspected++
        let gate
        try { gate=await authorize() } catch { break }
        if (!gate?.general) break
        if (job.packet.ingressVersion===2 && !gate.prices) {
          pricesOff=true; skipped.add(job.next.key); continue
        }
        sends++
        // The host operation begins here, before any asynchronous storage
        // write. No attempts/retry increment on a denied authorization.
        let invocation
        try { invocation=Promise.resolve(send(job.packet)).catch(()=>({status:"retry"})) }
        catch { invocation=Promise.resolve({status:"retry"}) }
        await serial(async ()=>{
          const state=await index(), current=state.pending.find(p=>p.key===job.next.key)
          if (current) {
            current.attempts++
            current.attemptAt=clock()+Math.min(waitMs*2**Math.min(current.attempts-1,8),60*60000)
            if (!await persist({[SPOOL_INDEX]:state})) transientCode="pending_quota"
          }
        })
        const result=await invocation
        await serial(async ()=>{
          const state=await index(), current=state.pending.find(p=>p.key===job.next.key)
          if (!current) return
          if (result.status==="acked") {
            state.lastReceipt=result.receiptId
            state.lastAckAt=clock()
            state.lastCode=null
            state.pending=state.pending.filter(p=>p.key!==current.key)
            state.bytes-=current.bytes
            // First advance durable metadata; a surviving unindexed payload is
            // harmless and retried cleanup is not needed to preserve identity.
            if (!await persist({[SPOOL_INDEX]:state,[current.key]:null})) { transientCode="pending_quota"; return }
            transientCode=null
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
      for (const ref of state.deferred) if (ref.blocked) {ref.blocked=false;ref.operatorRetryAt=clock()}
      await local.set({[SPOOL_INDEX]:state})
    })
  }
  return {append,drain,retryBlocked,pruneJournal,transient:()=>transientCode}
}
