'use strict'
const fs=require('node:fs'), assert=require('node:assert/strict')
const access=JSON.parse(fs.readFileSync('access.json'))
const {origin,token,namespace_slug,namespace_id,modules}=access
assert(/^http:\/\/127\.0\.0\.1:[0-9]+$/.test(origin))
assert(namespace_slug==='pvz-dot-lab-tz05')
async function api(path,body,method) {
 const r=await fetch(origin+'/api'+path,{method:method??(body?'POST':'GET'),headers:{Authorization:'Bearer '+token,'Content-Type':'application/json'},body:body?JSON.stringify(body):undefined,redirect:'error'})
 const a=await r.json()
 if(!r.ok||a.error||a.response?.valueErrors?.set?.length) throw Error(a.error?.message??'REST mapping failed')
 return a.response
}
const np='/compose/namespace/'+namespace_id
const mp=m=>np+'/module/'+modules[m]
const rec=m=>mp(m)+'/record/'
const rows=async m=>(await api(rec(m)+'?limit=100')).set
const values=r=>Object.fromEntries(r.values.map(v=>[v.name,v.value]))
const find=(set,code)=>set.find(r=>values(r).code===code)
const a=(target,expr,type='String')=>({target,expr,type})
const v=(target,value,type='String')=>({target,value,type})
const s=(stepID,kind,ref,args,label,x,y,results=null)=>({stepID:String(stepID),kind,ref,arguments:args,results,meta:{name:'',description:'',visual:{id:String(stepID),value:label,xywh:[x,y,222,84],parent:'1',defaultName:false}}})
let ei=100
const p=(parentID,childID,expr)=>({parentID:String(parentID),childID:String(childID),...(expr?{expr}:{}),meta:{name:'',description:'',visual:{id:String(ei++),value:'',parent:'1',points:[],style:'rounded=1;'}}})
const field=(name,kind='String')=>({name,label:name,kind,isRequired:true,isMulti:false,options:{}})
const writeValues=body=>({values:Object.entries(body).map(([name,value])=>({name,value}))})
async function main(){
 const first=find(await rows('Device'),'lab_camera_02')
 const agent=find(await rows('MonitoringAgent'),'agent_lab_02')
 const pp=find(await rows('PickupPoint'),'LAB-PVZ-02')
 const oldMetric=find(await rows('MetricType'),'cameraAvailable')
 assert(first&&agent&&pp&&oldMetric)
 const owner=first.createdBy
 const secondCode='lab_camera_02_b'
 await api(rec('Device'),writeValues({...values(first),code:secondCode,name:'Камера ПВЗ №2 · Б'}))
 await api(rec('MetricType'),writeValues({...values(oldMetric),code:'cameraRecordingFresh',name:'Актуальность записи камеры'}))
 const telemetry=await api(mp('Telemetry'))
 telemetry.fields.push(...['edgeDeliveryKey','edgePayload','quality','reason','edgeRevision','edgeObservedMS','edgeValidUntilMS','edgeReceivedMS'].map(f=>field(f)),field('validUntil','DateTime'))
 await api(mp('Telemetry'),telemetry)
 const handle='RecordingFreshState'
 const state=await api(np+'/module/',{namespaceID:namespace_id,name:'Техническое состояние записи · ТЗ05',handle,
 fields:[...['subjectKey','valueCode','quality','reason','edgeDeliveryKey','edgeRevision','edgeObservedMS','edgeValidUntilMS','agentRef'].map(f=>field(f)),...['lastKnownValueCode','lastKnownObservedMS','lastKnownValidUntilMS'].map(f=>({...field(f),isRequired:false})),field('observedAt','DateTime'),field('validUntil','DateTime')]})
 const namespace=a('namespace','namespace','ComposeNamespace'), stateModule=v('module',handle,'Handle')
 const rc=(t,create)=>[
  ...(create?[a(t+'.values.subjectKey','subjectKey')]:[]),
  ...['quality','reason','edgeDeliveryKey','edgeRevision','edgeObservedMS','edgeValidUntilMS','observedAt','validUntil'].map(f=>a(t+'.values.'+f,'record.values.'+f,f==='observedAt'||f==='validUntil'?'DateTime':'String')),
  a(t+'.values.agentRef','record.values.sourceAgent'),
  a(t+'.values.lastKnownValueCode',create?'record.values.quality == "unknown" ? "" : (record.values.valueBoolean ? "yes" : "no")':'record.values.quality == "unknown" ? '+t+'.values.lastKnownValueCode : (record.values.valueBoolean ? "yes" : "no")'),
  a(t+'.values.lastKnownObservedMS',create?'record.values.quality == "unknown" ? "" : record.values.edgeObservedMS':'record.values.quality == "unknown" ? '+t+'.values.lastKnownObservedMS : record.values.edgeObservedMS'),
  a(t+'.values.lastKnownValidUntilMS',create?'record.values.quality == "unknown" ? "" : record.values.edgeValidUntilMS':'record.values.quality == "unknown" ? '+t+'.values.lastKnownValidUntilMS : record.values.edgeValidUntilMS'),
  a(t+'.values.valueCode','record.values.quality == "unknown" ? "unknown" : (record.values.valueBoolean ? "yes" : "no")')]
 const steps=[
 s(1,'function','composeRecordsLookup',[namespace,v('module','MetricType','Handle'),a('record','record.values.metricType','ID')],'Прочитать метрику',340,40,[a('metric','record','ComposeRecord')]),
 s(2,'gateway','excl',null,'Это актуальность записи?',620,40),
 s(3,'expressions','',[a('subjectKey','format("%v:%v:%v:%v", record.values.pickupPoint, record.values.device, record.values.metricType, record.values.source)')],'Ключ ПВЗ/камера/метрика/источник',900,40),
 s(4,'function','composeRecordsSearch',[namespace,stateModule,a('query',`format("subjectKey = '%v'", subjectKey)`),v('limit',2,'UnsignedInteger'),v('incTotal',true,'Boolean')],'Найти текущее состояние',1180,40,[a('stateRecords','records','Array'),a('stateCount','total','UnsignedInteger')]),
 s(5,'gateway','excl',null,'Сколько карточек?',1460,40),
 s(6,'function','composeRecordsNew',[namespace,stateModule],'Подготовить карточку',1740,40,[a('newStateRecord','record','ComposeRecord')]),
 s(7,'expressions','',rc('newStateRecord',true),'Заполнить новую карточку',2020,40),
 s(8,'function','composeRecordsCreate',[a('record','newStateRecord','ComposeRecord')],'Создать карточку',2300,40),
 s(9,'expressions','',[a('existingStateRecord','stateRecords[0]','ComposeRecord')],'Получить найденную карточку',1740,240),
 s(10,'gateway','excl',null,'Новые наблюдение и версия?',2020,240),
 s(11,'expressions','',rc('existingStateRecord',false),'Подготовить изменения',2300,240),
 s(12,'function','composeRecordsUpdate',[a('record','existingStateRecord','ComposeRecord')],'Обновить ту же карточку',2580,240),
 s(13,'termination','',null,'Пропустить',900,440)]
 const paths=[p(1,2),p(2,3,'metric.values.code == "cameraRecordingFresh" && (record.values.source == "local_archive" || record.values.source == "cloud_archive") && int(record.values.edgeValidUntilMS) > int(record.values.edgeReceivedMS)'),p(2,13),p(3,4),p(4,5),p(5,6,'stateCount == 0'),p(5,9,'stateCount == 1'),p(5,13),p(6,7),p(7,8),p(9,10),p(10,11,'int(record.values.edgeObservedMS) > int(existingStateRecord.values.edgeObservedMS) && (record.values.sourceAgent != existingStateRecord.values.agentRef || int(record.values.edgeRevision) > int(existingStateRecord.values.edgeRevision))'),p(10,13),p(11,12)]
 const m={handle:'tz05RecordingFreshProjection',scope:{},meta:{name:'ТЗ05 · Проекция актуальности записи'},steps,paths,enabled:false,runAs:'0',ownedBy:owner,keepSessions:32}
 const workflow=await api('/automation/workflows/',m)
 if(workflow.issues?.length) throw Error(JSON.stringify(workflow.issues))
 const workflowID=workflow.workflowID
 const constraints=[{name:'namespace.slug',op:'=',values:[namespace_slug]},{name:'module.handle',op:'=',values:['Telemetry']}]
 await api('/automation/triggers/',{enabled:true,workflowID,workflowStepID:'1',ownedBy:owner,eventType:'afterCreate',resourceType:'compose:record',constraints,meta:{visual:{id:'98',value:'Trigger · После создания',xywh:[40,40,222,84],parent:'1',defaultName:false,edges:[p(98,1)]}}})
 const enabled=await api('/automation/workflows/'+workflowID,{...m,workflowID,enabled:true,updatedAt:workflow.updatedAt},'PUT')
 assert(enabled.enabled&&!enabled.issues?.length,JSON.stringify(enabled.issues))
 fs.writeFileSync('workflow.json',JSON.stringify({workflowID,stateModuleID:state.moduleID},null,2))
}
main().catch(e=>{console.error(e.message);process.exitCode=1})
