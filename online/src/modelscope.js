import {Buffer} from 'node:buffer';
import {store} from './store.js';
import {readBounded} from './io.js';
import {nextUtcDay} from './media-quota.js';
export const MODELSCOPE_ORIGIN='https://api-inference.modelscope.ai';
import {modelscopeEnabled} from './modelscope-flags.js';
export {modelscopeEnabled} from './modelscope-flags.js';
const safeAsset=value=>{
 try{const u=new URL(value);return u.protocol==='https:'&&!u.username&&!u.password&&!u.hash&&(!u.port||u.port==='443')&&(/(^|\.)modelscope\.(ai|cn)$/.test(u.hostname)||/^[a-z0-9-]+\.oss-[a-z0-9-]+\.aliyuncs\.com$/.test(u.hostname))?u.href:null;}catch{return null;}
};
export async function nextModelScope(env,kind,id,prompt,{fetcher=fetch,now=Date.now,onReady,portrait=true,duration=5}={}){
 if(!['image','video'].includes(kind)||!/^[a-f0-9]{32}(?:-[0-4])?$/.test(id))throw Error('modelscope-request');
 if(!modelscopeEnabled(env,kind))return{state:'disabled'};
 const db=store(env.DB),instant=now(),day=new Date(instant).toISOString().slice(0,10),key='modelscope_job:'+kind+':'+id,slotKey='modelscope_production_slot',owner=kind+':'+id;
 const saved=await db.first('SELECT value FROM runtime WHERE key=?',key);let job=saved?JSON.parse(saved.value):null;
 const headers={Authorization:'Bearer '+env.MODELSCOPE_TOKEN,'Content-Type':'application/json'};
 const json=async(path,options={})=>{
  const r=await fetcher(MODELSCOPE_ORIGIN+path,{...options,headers:{...headers,...options.headers},redirect:'manual',signal:AbortSignal.timeout(20000)});
  if(!r.ok){await r.body?.cancel();const error=Error('modelscope-http');error.status=r.status;throw error;}return JSON.parse(await readBounded(r,200000));
 };
 const release=()=>db.run("UPDATE runtime SET value=? WHERE key=? AND json_extract(value,'$.owner')=?",JSON.stringify({owner,until:0}),slotKey,owner);
 try{
  // Poll owned asynchronous work even while the provider has a quota circuit.
  if(!job?.taskId){
   if(job?.retryAt>instant)return{state:'waiting',retryAt:job.retryAt,reason:job.reason};
   const health=await db.first("SELECT value FROM runtime WHERE key='modelscope_health'");if(health&&JSON.parse(health.value).until>instant)return{state:'waiting',retryAt:JSON.parse(health.value).until,reason:'modelscope-cooldown'};
   if(!await db.first("INSERT INTO runtime(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE json_extract(runtime.value,'$.until')<=? OR json_extract(runtime.value,'$.owner')=? RETURNING key",slotKey,JSON.stringify({owner,until:instant+1200000}),instant,owner))return{state:'waiting',retryAt:instant+60000,reason:'modelscope-busy'};
   // Claim before submission. A lost task ID cannot trigger another generation.
   const claim={state:'submitting',at:instant,retryAt:nextUtcDay(instant),reason:'submission-unconfirmed'};
   if(!await db.first("INSERT INTO runtime(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE json_extract(runtime.value,'$.retryAt')<=? RETURNING key",key,JSON.stringify(claim),instant))return{state:'waiting',retryAt:nextUtcDay(instant),reason:'submission-unconfirmed'};
   job=claim;
   const counter='modelscope-'+kind,raw=env[kind==='image'?'DAILY_MODELSCOPE_IMAGE_LIMIT':'DAILY_MODELSCOPE_CLIP_LIMIT'],cap=/^\d{1,2}$/.test(String(raw))?Math.min(12,Number(raw)):kind==='image'?6:5;
   await db.run('INSERT OR IGNORE INTO image_provider_budget(day,provider,used) VALUES(?,?,0)',day,counter);
   if(!cap||!await db.first('UPDATE image_provider_budget SET used=used+1 WHERE day=? AND provider=? AND used<? RETURNING used',day,counter,cap)){await db.set(key,{...job,state:'waiting',reason:'internal-cap'});await release();return{state:'waiting',retryAt:nextUtcDay(instant),reason:'internal-cap'};}
   const model=env[kind==='image'?'MODELSCOPE_IMAGE_MODEL':'MODELSCOPE_VIDEO_MODEL'],body={model,prompt:prompt.slice(0,1999),size:portrait?(kind==='image'?'576x1024':'768x1280'):'768x768',...(kind==='video'?{duration:Math.max(1,Math.min(5,Math.round(duration)))}:{})};
   const data=await json('/v1/'+(kind==='image'?'images':'videos')+'/generations',{method:'POST',headers:kind==='image'?{'X-ModelScope-Async-Mode':'true'}:{},body:JSON.stringify(body)});
   if(data.status==='FAILED'){job={...job,state:'failed',reason:'confirmed-failure'};await db.set(key,job);await release();return{state:'failed',reason:'modelscope-generation-failed'};}
   if(!/^[a-zA-Z0-9_-]{12,100}$/.test(data.task_id||''))throw Error('modelscope-task-id');
   job={...job,state:'generating',taskId:data.task_id};await db.set(key,job);
   return{state:'pending',provider:'modelscope',taskId:job.taskId};
  }
  const data=await json('/v1/tasks/'+job.taskId,{headers:{'X-ModelScope-Task-Type':kind+'_generation'}});
  if(data.task_status==='FAILED'){await db.set(key,{...job,state:'failed',taskId:null,reason:'confirmed-failure'});await release();return{state:'failed',reason:'modelscope-generation-failed'};}
  if(data.task_status!=='SUCCEED')return{state:'pending',provider:'modelscope',taskId:job.taskId};
  const url=safeAsset(kind==='image'?data.output_images?.[0]:data.outputs?.url);if(!url)throw Error('modelscope-output-url');
  // Output downloads are fixed to the provider's asset domains, without keys.
  const response=await fetcher(url,{redirect:'manual',signal:AbortSignal.timeout(30000)});if(!response.ok||!response.body)throw Error('modelscope-output-download');
  const reader=response.body.getReader(),chunks=[];let size=0;const max=kind==='image'?1250000:8500000;
  try{while(true){const p=await reader.read();if(p.done)break;size+=p.value.length;if(size>max)throw Error('modelscope-output-size');chunks.push(p.value);}}finally{await reader.cancel().catch(()=>{});reader.releaseLock();}
  const bytes=Buffer.concat(chunks,size),png=[137,80,78,71,13,10,26,10].every((n,i)=>bytes[i]===n),jpg=bytes[0]===255&&bytes[1]===216&&bytes[2]===255;
  if(kind==='image'?(size<4096||!png&&!jpg):(size<100||bytes.subarray(4,8).toString()!=='ftyp'))throw Error('modelscope-output-format');
  await onReady?.(kind==='image'?bytes.toString('base64'):new Uint8Array(bytes));
  await db.set(key,{...job,state:'ready'});await db.set('modelscope_health',{state:'healthy',until:0,lastSuccess:now()});await release();
  return{state:'ready',provider:'modelscope',...(kind==='image'?{image:bytes.toString('base64')}:{bytes:new Uint8Array(bytes)})};
 }catch(error){
  const status=error.status||0,retryAt=[401,403].includes(status)?instant+3600000:instant+300000;
  // Preserve task ownership on poll/download failures. Never purchase credits,
  // switch billing providers, or silently replace an unconfirmed submission.
  if(!job?.taskId)await release().catch(()=>{});
  await db.set('modelscope_health',{state:'unavailable',until:retryAt,status});
  return{state:'waiting',retryAt,reason:status===429?'modelscope-rate-limit':'modelscope-unavailable',status};
 }
}
