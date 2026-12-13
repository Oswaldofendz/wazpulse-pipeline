import{browserRunStatus}from'./render-browser.js';
import{resourceFootage}from'../assets/resource-footage.js';
import {store} from './store.js';
import {azureSpeechStatus,azureSpeechEnabled} from './azure-speech.js';
import {edgeSpeechStatus,edgeSpeechEnabled,edgeVoicePreference} from './edge-speech.js';
import {modelscopeEnabled} from './modelscope-flags.js';
import{editorialTextState}from'./editorial-text.js';

export const UTC_DAY=86400000;
export const nextUtcDay=now=>Math.floor(now/UTC_DAY)*UTC_DAY+UTC_DAY;
export function cloudflareQuotaError(error){
 const message=String(error?.message||error?.reason||error||'');
 if(Number(error?.code)===3040||/\b3040\b|capacity temporarily exceeded|rate.limit|too many requests/i.test(message))return false;
 return Number(error?.code)===3036||/\b3036\b|quota|neurons|daily.{0,30}limit|exceed.{0,40}(?:allowance|allocation)/i.test(message);
}
// HTTP 429 alone means throttling, not an exhausted daily allowance.
export const exhausted=error=>/quota|neurons|daily.{0,30}limit|exceed.{0,40}(?:allowance|allocation|usage|limit)/i.test(String(error?.reason||error?.message||error||''));
export function retryInstant(reason,now=Date.now(),fallback=UTC_DAY){
 const text=String(reason||''),clock=/(?:try again|retry|reset)[^\d]{0,30}(\d{1,2}):(\d{2}):(\d{2})/i.exec(text);
 if(clock)return now+Math.max(60000,Math.min(UTC_DAY,(+clock[1]*3600 + +clock[2]*60 + +clock[3])*1000+1000));
 return now+fallback;
}
export async function hfPool(env,identity,now=Date.now(),model=''){
 const rows=await store(env.DB).all('SELECT value FROM runtime WHERE key IN (?,?)','hf_space_circuit:'+identity,'hf_space_circuit:'+identity+':'+model);
 return rows.map(r=>JSON.parse(r.value)).filter(r=>r.until>now).sort((a,b)=>b.until-a.until)[0]||null;
}
export async function hfFailure(env,identity,result,now=Date.now(),model){
 const quota=result.quota===true||exhausted(result.reason),until=retryInstant(result.reason,now,quota?UTC_DAY:300000);
 const key='hf_space_circuit:'+identity+(quota?'':':'+model);
 const state={until,reason:quota?'shared-gpu-quota':'model-unavailable',observedAt:now};
 await store(env.DB).set(key,state);return state;
}
// One cached pool read per Worker invocation. All CF models share Neurons:
// text, image, speech and transcription must stop probing a known daily limit.
export function quotaAwareEnv(env,{now=Date.now}={}){
 if(!env.AI||!env.DB)return env;
 const db=store(env.DB);let checked,checkedDay;
 return {...env,AI:{run:async(model,args)=>{
  const instant=now(),day=new Date(instant).toISOString().slice(0,10);
  if(checkedDay!==day){checked=undefined;checkedDay=day;}
  const blocked=await(checked??=db.first('SELECT value FROM runtime WHERE key=?','cloudflare_exhausted:'+day));
  if(blocked){const error=Error('cloudflare-shared-neuron-quota');error.retryAt=nextUtcDay(instant);throw error;}
  try{return await env.AI.run(model,args);}catch(error){
   if(cloudflareQuotaError(error)){await db.set('cloudflare_exhausted:'+day,true);checked=Promise.resolve({value:'true'});error.retryAt=nextUtcDay(instant);}
   throw error;
  }
 }}};
}
export async function mediaQuotaStatus(env,now=Date.now()){
 const db=store(env.DB),day=new Date(now).toISOString().slice(0,10);
 const rows=await db.all("SELECT key,value FROM runtime WHERE key=? OR key=? OR key=? OR key GLOB 'hf_space_circuit:*'",'cloudflare_exhausted:'+day,'narration_preview_budget:'+day,'narration_cache_hits:'+day);
 const budget=async (sql,args=[day])=>{try{return await db.all(sql,...args);}catch(error){if(/no such table/i.test(error.message))return[];throw error;}};
 const azureVoice=await azureSpeechStatus(env,now),edgeVoice=await edgeSpeechStatus(env,now),edgePreference=edgeVoicePreference(env),reference=env.VIDEO_REFERENCE_DELIVERY_ENABLED==='true'&&(edgeVoice.enabled||azureVoice.enabled),nativeFlow=edgeVoice.enabled&&edgePreference.rate==='+20%';
 const [images,cfImages,narration,motion,voiceCache]=await Promise.all([budget('SELECT provider,used AS reservedRequests FROM image_provider_budget WHERE day=?'),budget('SELECT used AS reservedRequests FROM visual_budget WHERE day=?'),budget('SELECT scripts,voice_calls,characters,alignments FROM narration_budget WHERE day=?'),budget('SELECT used AS startedVideos FROM motion_budget WHERE day=?'),budget('SELECT COUNT(*) AS entries,COALESCE(SUM(length(audio)),0) AS bytes,MIN(expires_at) AS nextExpiry FROM narration_cache WHERE expires_at>?',[now])]);
 return {observedAt:new Date(now).toISOString(),editorialText:await editorialTextState(env,now),costPolicy:env.IMAGE_COST_POLICY==='allow-paid'?'allow-paid':'free-only',videoProduction:{dailyVideoCeiling:null,control:'serialized-queue-and-provider-circuits',attemptsPerJobStagePerHour:3,licensedClipReuse:true,licensedFootageCatalogSize:Object.keys(resourceFootage).length,licensedClipCacheLimit:7,licensedFootageQuotaPool:env.VIDEO_STATIC_FOOTAGE_ENABLED==='true'?'static-assets-with-browser-fallback':'cloudflare-browser',licensedFootageUsesAiQuota:false},localBudgets:{day,images,cloudflareImages:cfImages,narration,motion,previewScripts:Number(rows.find(r=>r.key==='narration_preview_budget:'+day)?.value||0),previewScriptLimit:2},narrationReuse:{...(voiceCache[0]||{entries:0,bytes:0,nextExpiry:null}),reusedToday:Number(rows.find(r=>r.key==='narration_cache_hits:'+day)?.value||0)},
  pools:[await browserRunStatus(env,{now:()=>now}),{id:'cloudflare',unit:'neurons',sharedBy:['text','images','speech','transcription'],dailyFreeAllocation:10000,remaining:null,remainingStatus:'not-measured',resetAt:new Date(nextUtcDay(now)).toISOString(),blocked:rows.some(r=>r.key==='cloudflare_exhausted:'+day)},
   {id:'hf-zerogpu',unit:'GPU-seconds',sharedBy:['z-image','flux','qwen-voice-design','wan-video'],remaining:null,remainingStatus:'not-measured-with-current-token',circuits:rows.filter(r=>r.key.startsWith('hf_space_circuit:')).map(r=>({scope:r.key.replace('hf_space_circuit:',''),...JSON.parse(r.value)})).filter(r=>r.until>now)}],
  voicePreference:{name:edgeVoice.enabled?edgePreference.name:'Jorge',locale:edgeVoice.enabled?edgePreference.locale:'es-MX',tempo:nativeFlow?1:reference?null:1.25,...(nativeFlow?{nativeRatePercent:20,postStretch:false,pausePolicy:'news-flow-v3'}:reference?{targetWpm:195,tempoRange:[.9,1.25]}:{}),enabled:edgeVoice.enabled||azureVoice.enabled,connectionPending:!edgeVoice.enabled&&!azureVoice.enabled,provider:edgeVoice.enabled?'edge-consumer':azureVoice.enabled?'azure-speech-f0':null},
  independentResources:{images:[{id:'cloudflare',pool:'cloudflare-neurons'},...(modelscopeEnabled(env,'image')?[{id:'modelscope',pool:'modelscope-magicubes'}]:[]),...(env.POLLINATIONS_CLASSIC_ENABLED==='true'?[{id:'pollinations-classic',pool:'pollinations-classic-free',bestEffort:true,watermark:true}]:[]),{id:'hf-z-image',pool:'hf-zerogpu'},{id:'hf-flux',pool:'hf-zerogpu'},...(env.HORDE_ENABLED==='true'?[{id:'horde',pool:'horde-volunteers',cryptoEligible:false}]:[])],voice:[...(edgeSpeechEnabled(env)?[{id:edgePreference.routeId,speaker:edgePreference.shortName,locale:edgePreference.locale,pool:'edge-consumer',bestEffort:true,wordBoundaries:true}]:[]),...(azureSpeechEnabled(env)?[{id:'azure-speech-jorge',speaker:'es-MX-JorgeNeural',locale:'es-MX',pool:'azure-speech-f0'}]:[]),{id:'cloudflare-aura-es',speaker:'nestor',locale:'es-ES',pool:'cloudflare-neurons'},...(env.VIDEO_CPU_VOICE_ENABLED==='true'?[{id:'kokoro-spanish-cpu',speaker:'ef_dora',locale:'es',pool:'public-cpu-space'}]:[]),{id:'hf-qwen-voice-design',pool:'hf-zerogpu',legacyRequestsOnly:true}],video:[{id:'hf-wan',pool:'hf-zerogpu'},...(modelscopeEnabled(env,'video')?[{id:'modelscope',pool:'modelscope-magicubes'}]:[]),...(env.VIDEO_MOTION_BACKUP_ENABLED==='true'?[{id:'hf-wan-preview',pool:'hf-zerogpu',experimental:true}]:[])]},
  activation:{edgeSpeech:edgeVoice,azureSpeech:azureVoice,modelscope:{accountConfigured:Boolean(env.MODELSCOPE_TOKEN),freeAllowanceVerified:env.MODELSCOPE_FREE_VERIFIED==='true',imagesEnabled:modelscopeEnabled(env,'image'),videoEnabled:modelscopeEnabled(env,'video'),pool:'modelscope-magicubes',remaining:null,remainingStatus:'not-measured',requiresManualAccountVerification:true}},
  routes:{images:['cloudflare',...(modelscopeEnabled(env,'image')?['modelscope']:[]),...(env.POLLINATIONS_CLASSIC_ENABLED==='true'?['pollinations-classic']:[]),'hf-z-image','hf-flux',...(env.HORDE_ENABLED==='true'?['horde-non-crypto']:[])],voice:[...(edgeSpeechEnabled(env)?[edgePreference.routeId]:[]),...(azureSpeechEnabled(env)?['azure-speech-jorge']:[]),'cloudflare-aura-es',...(env.VIDEO_CPU_VOICE_ENABLED==='true'?['kokoro-spanish-cpu']:[])],video:['hf-wan',...(modelscopeEnabled(env,'video')?['modelscope']:[]),...(env.VIDEO_MOTION_BACKUP_ENABLED==='true'?['hf-wan-preview-same-quota']:[])]},
  note:'Video counts and narration counters are telemetry, not a daily video ceiling. Local image request caps are safeguards, not provider quota balances. HF models share one GPU allowance; switching models does not reset it.'};
}
