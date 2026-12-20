'use strict'
const fs=require('node:fs'), cp=require('node:child_process'), assert=require('node:assert/strict')
const {S2_LOCAL_FRESH_LAB:work,S2_LOCAL_API:base,CORTEZA:ct,BUNDLE:folder,RESULTS:out}=process.env
assert(fs.existsSync(work+'/s2-synthetic-only')&&/^http:\/\/127\.0\.0\.1:[0-9]+$/.test(base))
const user='s2-independent-admin@example.invalid'
cp.execFileSync(ct,['users','add',user,'--no-password','--role','admin'],{stdio:'pipe'})
const auth=cp.spawnSync(ct,['auth','jwt',user],{encoding:'utf8'})
const token=(auth.stdout+auth.stderr).match(/\beyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+\b/)[0]
const slug='pvz-dot-lab-tz05'
const restore=require(folder+'/restore.cjs')
const job={slug}
let phase='import', cameraFlowId
let writes=0
async function http(path,{body,query,raw=false,permitFailure=false,method}={}){
 const post=body!==undefined
 method=method||(post?'POST':'GET')
 if(query){
  const u=new URLSearchParams()
  for(const [k,v] of Object.entries(query))if(v!==undefined) for(const x of Array.isArray(v)?v:[v])u.append(Array.isArray(v)?k+'[]':k,x)
  if(u.size)path+='?'+u
 }
 if(method!=='GET'){
   const allowed=phase==='import'&&method==='POST'&&(path==='/compose/namespace/import'&&body instanceof FormData||/^\/compose\/namespace\/import\/\d+$/.test(path)&&body.slug===slug)
     ||phase==='apply'&&restore.allowed({url:()=>base+'/api'+path,method:()=>method,postDataJSON:()=>body},job)
     ||phase==='pause-camera'&&method==='PUT'&&path==='/automation/workflows/'+cameraFlowId&&body.workflowID===cameraFlowId&&body.handle==='dotLab'+job.id+'CameraRestore'
     ||phase==='business'&&['POST','PATCH','DELETE'].includes(method)&&Object.values(job.modules).some(m=>new RegExp('^/compose/namespace/'+job.id+'/module/'+m+'/record/([0-9]+)?$').test(path))
   assert(allowed,'Denied '+method+' '+path)
   writes++
 }
 const headers={Authorization:'Bearer '+token}
 if(post&&!(body instanceof FormData)){headers['Content-Type']='application/json';body=JSON.stringify(body)}
 const r=await fetch(base+'/api'+path,{method,headers,body,redirect:'error',signal:AbortSignal.timeout(20000)})
 if(raw){assert(r.ok);return Buffer.from(await r.arrayBuffer())}
 const rawText=await r.text(); if(!rawText) {console.error("empty",method,path,r.status); if(r.ok)return {}; throw Error("HTTP "+r.status+" "+path)}; const a=JSON.parse(rawText)
 if(permitFailure)return a
 if(!r.ok||a.error)throw Error(a.error?.message||('HTTP '+r.status))
 if(a.response?.valueErrors?.set?.length)throw Error(JSON.stringify(a.response.valueErrors))
 return a.response
}
const ns=(p)=>'/compose/namespace/'+p.namespaceID
const mod=(p)=>ns(p)+'/module/'+p.moduleID
const rec=(p)=>mod(p)+'/record/'
const compose=Object.fromEntries(Object.entries({
 namespaceRead:[ns],
 moduleList:[p=>ns(p)+'/module/',true],
 pageList:[p=>ns(p)+'/page/',true],
 pageLayoutListNamespace:[p=>ns(p)+'/page-layout',true],
 moduleRead:[mod],moduleUpdate:[mod,false,true],
 recordList:[rec,true],recordCreate:[rec,false,true],recordRead:[p=>rec(p)+p.recordID]
}).map(([k,[fn,list,write]])=>[k,p=>http(fn(p),write?{body:p}:list?{query:Object.fromEntries(Object.entries(p).filter(([k])=>!['namespaceID','moduleID'].includes(k)))}:{})]))
const auto=Object.fromEntries(Object.entries({
 workflowList:[()=>'/automation/workflows/',true],
 workflowRead:[p=>'/automation/workflows/'+p.workflowID],
 workflowCreate:[()=>'/automation/workflows/',false,true],
 workflowUpdate:[p=>'/automation/workflows/'+p.workflowID,false,'PUT'],
 triggerList:[()=>'/automation/triggers/',true],
 triggerCreate:[()=>'/automation/triggers/',false,true],
}).map(([k,[fn,list,write]])=>[k,p=>http(fn(p),write?{body:p,method:typeof write==='string'?write:undefined}:list?{query:p}:{})]))
global.document={querySelector:()=>({__vue__:{$ComposeAPI:compose,$AutomationAPI:auto}}),querySelectorAll:()=>[]}
global.window={}
const page={exposeFunction:async(k,v)=>{window[k]=v},evaluate:(fn,input)=>fn(input)}
async function main(){
 async function doImport(dup=false){
  const f=new FormData()
  f.append('upload',new Blob([fs.readFileSync(folder+'/namespace.zip')],{type:'application/zip'}),'namespace.zip')
  const s=await http('/compose/namespace/import',{body:f})
  return http('/compose/namespace/import/'+s.sessionID,{body:{slug,name:'ПВЗ · '+slug},permitFailure:dup})
 }
 await doImport()
 const matches=await http('/compose/namespace/',{query:{slug}})
 const id=matches.set.find(n=>n.slug===slug).namespaceID
 const cx='/compose/namespace/'+id
 const rawBefore=await http(cx+'/export/namespace.zip',{raw:true})
 fs.writeFileSync(out+'/native-before.zip',rawBefore)
 phase='apply'; const w0=writes
 await restore.run(page,job,folder,slug,id)
  console.log('apply writes',writes-w0)
 phase='read'; const w1=writes
 await restore.run(page,job,folder,slug,id,true)
 assert.equal(writes,w1)
 phase='apply'; await restore.run(page,job,folder,slug,id)
 assert.equal(writes,w1)
 phase='import'; const duplicate=await doImport(true)
 assert(duplicate.error,JSON.stringify(duplicate))
 phase='read'
 fs.writeFileSync(out+"/access.json",JSON.stringify({origin:base,token,namespace_slug:slug,namespace_id:id,modules:job.modules}))
 assert.equal((await http('/compose/namespace/',{query:{slug}})).set.filter(x=>x.slug===slug).length,1)
 if(process.env.VISUAL_SCREEN === '1') await require('./screens.cjs')({base,ct,user,work,read: http, job})
 if(process.env.VISUAL_BUSINESS === '1') {
  phase='business'
  await require('./business.cjs')({http,job,compose})
 }
}
main().catch(e=>{console.error(e.stack);process.exitCode=1})
