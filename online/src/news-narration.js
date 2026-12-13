import{scriptPolicy}from'./creator-prompt-v13.js';
import{cloudflareQuotaError}from'./media-quota.js';
import{synthesizeAzureSpeech,JORGE_SPEAKER}from'./azure-speech.js';
import{synthesizeEdgeSpeech,isEdgeSpeaker}from'./edge-speech.js';
import{reserveNarrationAttempt,narrationRetry}from'./video-work-policy.js';
import{Buffer}from'node:buffer';
import{store}from'./store.js';
import{generateNarrative,alignNarrative,validateNarrative}from'./news-narrative.js';
import{hfAccount}from'./hf-images.js';
import{withHfConnection}from'./hf-connection.js';
import{SPEECH_SPACE,CPU_SPEECH_SPACE,submitSpeech,pollSpeech,validSpeech,audioMime}from'./hf-speech.js';
import{hfPool,hfFailure,nextUtcDay}from'./media-quota.js';
import{digest}from'./domain.js';
import{narrationCache}from'./narration-cache.js';
import{videoSourceSnapshot}from'./video-source.js';
import{validateCreatorScript,CREATOR_WRITING_VERSION}from'./creator-script.js';
const DAY=86400000;
const audioRow=row=>{if(!row)return row;const{audio_hex,...rest}=row;return{...rest,mp3:audio_hex?Buffer.from(audio_hex,'hex'):null};};
const schemas=[`CREATE TABLE IF NOT EXISTS news_narration(story_id TEXT PRIMARY KEY REFERENCES stories(id),state TEXT NOT NULL DEFAULT 'script',script TEXT,mp3 BLOB,timing TEXT,speaker TEXT NOT NULL DEFAULT 'aquila',day TEXT,error TEXT,updated_at INTEGER NOT NULL)`,`CREATE TABLE IF NOT EXISTS narration_budget(day TEXT PRIMARY KEY,scripts INTEGER NOT NULL DEFAULT 0,voice_calls INTEGER NOT NULL DEFAULT 0,characters INTEGER NOT NULL DEFAULT 0,alignments INTEGER NOT NULL DEFAULT 0)`,`CREATE TABLE IF NOT EXISTS narration_requests(story_id TEXT PRIMARY KEY,request TEXT NOT NULL,state TEXT NOT NULL DEFAULT 'generating',updated_at INTEGER NOT NULL)`];
const initialized=new WeakMap();
export async function ensureNarrationSchema(binding){if(!initialized.has(binding))initialized.set(binding,binding.batch(schemas.map(s=>binding.prepare(s).bind())).catch(e=>{initialized.delete(binding);throw e;}));await initialized.get(binding);}
const timeout=async(task,ms)=>{let t;try{return await Promise.race([task,new Promise((_,reject)=>{t=setTimeout(()=>reject(Error('narration-timeout')),ms);})]);}finally{clearTimeout(t);}};
export async function synthesizeNarration(env,text,speaker='aquila',{request,onSubmit,onFallback,onProvider,onTranscript,attemptId,connection=withHfConnection,fetcher=fetch,age=0}={}){
 if(typeof text!=='string'||text.length>1100)throw Error('voice-input');
 const backup=async()=>{await onFallback?.();return synthesizeNarration(env,text,env.VIDEO_CPU_VOICE_ENABLED==='true'?'kokoro-alex-es':'estrella',{onSubmit,onFallback,onProvider,connection,fetcher});};
 if(isEdgeSpeaker(speaker)&&!request){
  try{return await synthesizeEdgeSpeech(env,text,{speaker,fetcher,onProvider,onTranscript,attemptId});}
  catch(error){if(error.provider!=='edge-speech'||!error.canFallback)throw error;await onFallback?.({provider:'edge-speech',reason:error.message,status:error.status||null,sent:Boolean(error.sent)});return synthesizeNarration(env,text,'native-es-es',{onSubmit,onFallback,onProvider,connection,fetcher});}
 }
 if(speaker===JORGE_SPEAKER&&!request){
  try{return await synthesizeAzureSpeech(env,text,{fetcher,onProvider});}
  catch(error){if(error.provider!=='azure-speech'||!error.canFallback)throw error;await onFallback?.();return synthesizeNarration(env,text,'native-es-es',{onSubmit,onFallback,onProvider,connection,fetcher});}
 }
 if(speaker==='native-es-es'&&!request){
  try{return await synthesizeNarration(env,text,'nestor',{onProvider,connection,fetcher});}catch(error){
   if(!cloudflareQuotaError(error)&&!Number(error.code)&&!Number(error.status)&&!/capacity|temporar|cloudflare-shared|voice-response|voice-format|voice-size/i.test(error.message||''))throw error;
   await onFallback?.();return synthesizeNarration(env,text,'kokoro-dora-es',{onSubmit,onFallback,onProvider,connection,fetcher});
  }
 }
 if(['kokoro-alex-es','kokoro-dora-es'].includes(speaker)||request?.provider==='kokoro-cpu'){
  const dora=speaker==='kokoro-dora-es'||request?.voice==='ef_dora';
  if(request&&age>180000){await onFallback?.();return synthesizeNarration(env,text,'estrella',{onProvider,connection,fetcher});}
  let result;
  try{result=await connection(env,async apiFetch=>{const task=request||await submitSpeech(text,{backend:'kokoro-cpu',voice:dora?'ef_dora':'em_alex',fetcher:apiFetch});if(!request)await onSubmit?.(task);return pollSpeech(task,{fetcher:apiFetch});},CPU_SPEECH_SPACE);}catch(e){if(e.service==='speech-submit'&&[403,429,503].includes(e.status)){await onFallback?.();return synthesizeNarration(env,text,'estrella',{onProvider,connection,fetcher});}throw e;}
  if(result.state==='ready'){await onProvider?.(dora?'kokoro-dora-es':'kokoro-alex-es');return result.bytes;}
  if(result.state==='failed'){await onFallback?.();return synthesizeNarration(env,text,'estrella',{onProvider,connection,fetcher});}
  const error=Error('speech-poll-deferred');error.pending=true;throw error;
 }
 if(speaker==='qwen-natural-es'){
  if(request&&age>180000)return backup();
  const account=await hfAccount(env,fetcher),token=account.usable?env.HF_SPACES_TOKEN:undefined;
  if(!request&&(account.configured&&!account.usable||await hfPool(env,account.identity,Date.now(),'qwen-voice-design')))return backup();
  let result;try{result=await connection(env,async apiFetch=>{const task=request||await submitSpeech(text,{fetcher:apiFetch,token});if(!request&&onSubmit)await onSubmit(task);return pollSpeech(task,{fetcher:apiFetch,token});},SPEECH_SPACE);}catch(e){if(e.service==='speech-submit'&&[403,429,503].includes(e.status)){await hfFailure(env,account.identity,{reason:e.message},Date.now(),'qwen-voice-design');return backup();}throw e;}
  if(result.state==='ready'){await onProvider?.('qwen-natural-es');return result.bytes;}
  if(result.state==='failed'){await hfFailure(env,account.identity,{...result,reason:result.detail||result.reason,quota:result.reason==='free-speech-quota'},Date.now(),'qwen-voice-design');return backup();}
  const error=Error('speech-poll-deferred');error.pending=true;throw error;
 }
 if(!['aquila','estrella','selena','javier','diana','sirio','nestor','alvaro','carina','celeste'].includes(speaker))throw Error('voice-input');
 await onProvider?.(speaker);const result=await env.AI.run('@cf/deepgram/aura-2-es',{text,speaker,encoding:'mp3'});let response;
 if(result?.getReader)response=new Response(result);else if(result instanceof Uint8Array||result instanceof ArrayBuffer)response=new Response(result);else if(typeof result?.audio==='string')response=new Response(Buffer.from(result.audio,'base64'));else throw Error('voice-response');
 const reader=response.body.getReader(),parts=[];let size=0;try{while(true){const x=await reader.read();if(x.done)break;size+=x.value.length;if(size>1000000){await reader.cancel();throw Error('voice-size');}parts.push(x.value);}}finally{reader.releaseLock();}
 const bytes=new Uint8Array(Buffer.concat(parts,size));if(bytes.length<100||!(Buffer.from(bytes.subarray(0,3)).toString()==='ID3'||bytes[0]===255&&(bytes[1]&224)===224))throw Error('voice-format');return bytes;
}
export function createNarration(env,{now=Date.now,script=generateNarrative,fetcher=fetch,speak=synthesizeNarration,transcribe}={}){
 const db=store(env.DB),cache=narrationCache(env,{now});
 const scriptKey=async(story,plan)=>'news_script_cache:'+await digest(JSON.stringify({title:story.title,excerpt:story.snippet,source:plan.source,version:plan.version||'legacy',edit:plan.edit,...(plan.edit==='creator-v1'?{writingPolicy:scriptPolicy(plan),...(plan.scriptGuards?{scriptGuards:plan.scriptGuards}:{}),...(plan.scriptPolicy?{scriptTemperature:plan.scriptTemperature}: {})}:{}),scenes:plan.scenes.map(s=>({title:s.title,detail:s.promptDetail||s.detail}))}));
 async function cachedScript(story,plan){
  const key=await scriptKey(story,plan),saved=await db.first('SELECT value FROM runtime WHERE key=?',key);
  // New requests follow the current writing policy. Audio/scripts already
  // accepted by a job are handled before this cache and remain untouched.
  const validateCached=value=>{if(plan.edit==='creator-v1'&&value.writingPolicy!==scriptPolicy(plan))throw Error('script-writing-policy');if(plan.scriptPolicy&&value.scriptTemperature!==plan.scriptTemperature)throw Error('script-writing-temperature');const checked=validateNarrative(story,plan,value);return plan.edit==='creator-v1'?{...checked,writingPolicy:scriptPolicy(plan),...(plan.scriptPolicy?{scriptTemperature:value.scriptTemperature,structuredMode:value.structuredMode}:{}),...(value.grounding?{grounding:value.grounding}:{}),...(value.provider?{provider:value.provider}:{}),model:value.model}:checked;};
  if(saved){try{return validateCached(JSON.parse(saved.value));}catch{await db.run('DELETE FROM runtime WHERE key=?',key);}}
  const parent=story.id||story.source_id;if(!parent)return null;
  let rows;
  try{rows=await db.all("SELECT n.script FROM news_narration n JOIN motion_sources m ON m.story_id=n.story_id JOIN video_jobs j ON j.story_id=n.story_id WHERE m.parent_id=? AND n.script IS NOT NULL AND json_extract(j.plan,'$.version')=? ORDER BY n.updated_at DESC LIMIT 3",parent,plan.version||'legacy');}catch(error){if(/no such table/i.test(error.message))return null;throw error;}
  for(const row of rows){try{const value=validateCached(JSON.parse(row.script));await db.set(key,value);return value;}catch{}}
  return null;
 }
 async function next(id,story,plan){
  await ensureNarrationSchema(env.DB);const instant=now(),day=new Date(instant).toISOString().slice(0,10);let speaker=plan.voice||'aquila';
  await db.run('INSERT OR IGNORE INTO news_narration(story_id,speaker,updated_at) VALUES(?,?,?)',id,speaker,instant);
  let row=audioRow(await db.first('SELECT story_id,state,script,timing,speaker,day,error,updated_at,hex(mp3) AS audio_hex FROM news_narration WHERE story_id=?',id));if(row.state==='ready')return{state:'ready',script:JSON.parse(row.script),timing:JSON.parse(row.timing),audio:Buffer.from(row.mp3).toString('base64'),speaker:row.speaker};
  const request=await db.first("SELECT * FROM narration_requests WHERE story_id=? AND state='generating'",id);
  // Do not reuse the criticized voice for new, unsubmitted speech. Preserve
  // audio already produced and poll any accepted external request by its ID.
  if(speaker==='qwen-natural-es'&&!row.mp3&&!request){speaker='native-es-es';await db.run('UPDATE news_narration SET speaker=? WHERE story_id=?',speaker,id);}
  const previous=!row.script&&!row.mp3?await db.first('SELECT value FROM runtime WHERE key=?','narration_script_feedback:'+id):null;
  // An upgrade may accept an already returned, factual response. Revalidate it
  // locally even after a text-budget wait; never reset or spend that budget.
  if(previous&&plan.edit==='creator-v1'&&['script','script-wait'].includes(row.state)){
   const feedback=JSON.parse(previous.value);let candidate;
   if(plan.scriptPolicy!=='conversational-news-v13'&&feedback.reason==='script-length'&&feedback.draft)try{candidate={...validateCreatorScript(story,plan,feedback.draft,{fresh:true}),writingPolicy:CREATOR_WRITING_VERSION};}catch{}
   if(candidate){await db.set(await scriptKey(story,plan),candidate);await env.DB.batch([env.DB.prepare("UPDATE news_narration SET state='voice',script=?,error=NULL WHERE story_id=?").bind(JSON.stringify(candidate),id),env.DB.prepare('DELETE FROM runtime WHERE key IN (?,?)').bind('narration_script_feedback:'+id,'narration_retry:'+id)]);return{state:'script-ready',reused:true,source:'revalidated-response'};}
  }
  if(!request&&row.script&&!row.mp3){const reused=await cache.get(JSON.parse(row.script),speaker).catch(()=>null);if(reused){await db.run("UPDATE news_narration SET state='ready',mp3=?,timing=?,speaker=?,error=NULL WHERE story_id=?",reused.bytes.buffer.slice(reused.bytes.byteOffset,reused.bytes.byteOffset+reused.bytes.byteLength),JSON.stringify(reused.timing),reused.speaker,id);await db.run('DELETE FROM runtime WHERE key=?','narration_retry:'+id);await db.run("INSERT INTO runtime(key,value) VALUES(?,'1') ON CONFLICT(key) DO UPDATE SET value=CAST(CAST(runtime.value AS INTEGER)+1 AS TEXT)",'narration_cache_hits:'+day).catch(()=>null);return{state:'alignment-ready',reused:true};}}
  if(/calling|wait/.test(row.state)&&!request&&!['script-budget','voice-budget','alignment-budget'].includes(row.error)){const saved=await db.first('SELECT value FROM runtime WHERE key=?','narration_retry:'+id),until=saved?JSON.parse(saved.value):row.updated_at+(row.state.startsWith('voice')?DAY:60000);if(instant<until)return{state:'wait',reason:row.error||'narration-unconfirmed',until};}
  await db.run('INSERT OR IGNORE INTO narration_budget(day) VALUES(?)',day);
  const stage=row.mp3?'align':row.script?'voice':'script';
  try{
   if(stage==='script'){
    const reused=await cachedScript(story,plan);
    if(reused){await db.run("UPDATE news_narration SET state='voice',script=?,error=NULL WHERE story_id=?",JSON.stringify(reused),id);return{state:'script-ready',reused:true};}
    const reservation=await reserveNarrationAttempt(env,id,'script',instant);if(!reservation.allowed)return{state:'wait',reason:reservation.reason,until:reservation.until};
    await db.run('UPDATE narration_budget SET scripts=scripts+1 WHERE day=?',day);
    await db.run("UPDATE news_narration SET state='script-calling',day=?,updated_at=? WHERE story_id=?",day,instant,id);
    const value=await timeout(script(env,story,plan,{feedback:previous?JSON.parse(previous.value):undefined,fetcher,now}),40000);await db.set(await scriptKey(story,plan),value);await env.DB.batch([env.DB.prepare("UPDATE news_narration SET state='voice',script=?,error=NULL WHERE story_id=?").bind(JSON.stringify(value),id),env.DB.prepare('DELETE FROM runtime WHERE key=?').bind('narration_script_feedback:'+id)]);return{state:'script-ready'};
   }
   const narration=JSON.parse(row.script);
   if(stage==='voice'){
    if(!request){const reservation=await reserveNarrationAttempt(env,id,'voice',instant);if(!reservation.allowed)return{state:'wait',reason:reservation.reason,until:reservation.until};await db.run('UPDATE narration_budget SET voice_calls=voice_calls+1,characters=characters+? WHERE day=?',narration.text.length,day);}
    await db.run("UPDATE news_narration SET state='voice-calling',day=?,updated_at=? WHERE story_id=?",day,instant,id);
    let suppliedTranscript;
    const bytes=await timeout(speak(env,narration.text,speaker,{attemptId:id,request:request?JSON.parse(request.request):undefined,age:request?instant-request.updated_at:0,onTranscript:raw=>{suppliedTranscript=raw;},onProvider:value=>db.run('UPDATE news_narration SET speaker=? WHERE story_id=?',value,id),onFallback:async detail=>{await db.run("UPDATE narration_requests SET state='fallback' WHERE story_id=?",id);if(detail)await db.set('narration_voice_fallback:'+id,{...detail,at:instant});},onSubmit:task=>db.run('INSERT OR REPLACE INTO narration_requests(story_id,request,updated_at) VALUES(?,?,?)',id,JSON.stringify(task),instant)}),isEdgeSpeaker(speaker)||['qwen-natural-es','native-es-es',JORGE_SPEAKER].includes(speaker)?145000:25000);
    if(!validSpeech(bytes))throw Error('voice-format');
    // Validate provider word boundaries against the exact saved script. Invalid
    // metadata falls back to ASR without losing or synthesizing the audio again.
    if(suppliedTranscript){try{if(JSON.stringify(suppliedTranscript).length>45000)throw Error('metadata-size');alignNarrative(narration,suppliedTranscript);}catch{suppliedTranscript=null;}}
    const writes=[env.DB.prepare("UPDATE news_narration SET state='align',mp3=?,error=NULL WHERE story_id=?").bind(bytes.buffer.slice(bytes.byteOffset,bytes.byteOffset+bytes.byteLength),id),env.DB.prepare("UPDATE narration_requests SET state='complete' WHERE story_id=?").bind(id)];
    if(suppliedTranscript){const audioHash=Buffer.from(await crypto.subtle.digest('SHA-256',bytes)).toString('hex');writes.push(env.DB.prepare('INSERT INTO runtime(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value').bind('narration_asr:'+id,JSON.stringify({at:instant,audioHash,raw:suppliedTranscript,source:'edge-word-boundaries'})));}
    await env.DB.batch(writes);return{state:'voice-ready'};
   }
   const audio=new Uint8Array(row.mp3),audioHash=Buffer.from(await crypto.subtle.digest('SHA-256',audio)).toString('hex'),asrKey='narration_asr:'+id,savedTranscript=await db.first('SELECT value FROM runtime WHERE key=?',asrKey),cachedTranscript=savedTranscript?JSON.parse(savedTranscript.value):null;
   let raw=cachedTranscript?.audioHash===audioHash&&instant-cachedTranscript.at<DAY?cachedTranscript.raw:null;
   if(!raw){
    const reservation=await reserveNarrationAttempt(env,id,'align',instant);if(!reservation.allowed)return{state:'wait',reason:reservation.reason,until:reservation.until};await db.run('UPDATE narration_budget SET alignments=alignments+1 WHERE day=?',day);
    await db.run("UPDATE news_narration SET state='align-calling',day=?,updated_at=? WHERE story_id=?",day,instant,id);
    raw=await timeout(transcribe?transcribe(audio):env.AI.run('@cf/deepgram/nova-3',{audio:{body:new Response(audio).body,contentType:audioMime(audio)},language:'es',punctuate:true,numerals:false}),25000);
    if(JSON.stringify(raw).length>45000)throw Error('alignment-response-large');await db.set(asrKey,{at:instant,audioHash,raw});
   }
   const timing=alignNarrative(narration,raw);
   if(cachedTranscript?.source==='edge-word-boundaries'&&cachedTranscript.audioHash===audioHash)timing.source='edge-word-boundaries';
   await db.run("UPDATE news_narration SET state='ready',timing=?,error=NULL WHERE story_id=?",JSON.stringify(timing),id);await db.run('DELETE FROM runtime WHERE key IN (?,?)','narration_retry:'+id,asrKey);
   // The original narration is already saved. Cache failure must not turn a
   // completed voice into an uncertain request or trigger another synthesis.
   await cache.put(narration,speaker,row.speaker,audio,timing).catch(()=>null);return{state:'alignment-ready'};
  }catch(error){const reason=String(error?.message||'unavailable').replace(/hf_[a-zA-Z0-9]+/g,'[redacted]').slice(0,180);
   // A confirmed invalid text response may be corrected within the same small
   // daily text budget. An uncertain voice request is never submitted twice.
   const repair=stage==='script'&&/^script-/.test(reason);
   if(repair&&plan.qualityMetrics)await db.run("INSERT INTO runtime(key,value) VALUES(?,'1') ON CONFLICT(key) DO UPDATE SET value=CAST(CAST(runtime.value AS INTEGER)+1 AS TEXT)",'narration_rejections:'+id);
   const active=stage==='voice'&&await db.first("SELECT 1 FROM narration_requests WHERE story_id=? AND state='generating'",id),until=narrationRetry(error,stage,instant,{active:Boolean(active)});
   if(!repair)await db.set('narration_retry:'+id,until);
   if(stage==='script'&&error.pendingCandidate&&JSON.stringify(error.pendingCandidate).length<8500)await db.set('narration_script_feedback:'+id,{reason:'script-grounding-pending',draft:error.pendingCandidate});
   if(repair&&error.draft&&JSON.stringify(error.draft).length<8500)await db.set('narration_script_feedback:'+id,{reason,beatIndex:error.beatIndex,reviewIssues:error.reviewIssues?.slice(0,3),draft:error.draft});
   await db.run("UPDATE news_narration SET state=?,error=?,day=?,updated_at=? WHERE story_id=?",repair?'script':stage+'-wait',reason,day,instant,id);return repair?{state:'script-retry',reason}:{state:'wait',reason,until};}
 }
 async function material(id){await ensureNarrationSchema(env.DB);const row=audioRow(await db.first("SELECT state,script,timing,speaker,error,hex(mp3) AS audio_hex,(SELECT value FROM runtime WHERE key='narration_script_feedback:'||news_narration.story_id) AS validation_feedback,(SELECT value FROM runtime WHERE key='narration_asr:'||news_narration.story_id) AS alignment_feedback FROM news_narration WHERE story_id=?",id));if(!row)return null;const{validation_feedback,alignment_feedback,...value}=row;return{...value,script:row.script?JSON.parse(row.script):null,timing:row.timing?JSON.parse(row.timing):null,...(validation_feedback?{validationFeedback:JSON.parse(validation_feedback)}:{}),...(alignment_feedback?{alignmentFeedback:JSON.parse(alignment_feedback)}:{})};}
 async function editScript(id,value){
  await ensureNarrationSchema(env.DB);const saved=await db.first("SELECT j.plan,j.kit,v.title,v.snippet,v.source_url,m.parent_id AS source_id FROM video_jobs j JOIN motion_sources m ON m.story_id=j.story_id JOIN stories s ON s.id=m.parent_id JOIN stories v ON v.id=j.story_id WHERE j.story_id=? AND s.state='approved' AND (?=1 OR (j.state IN ('motion-importing','motion-narration','motion-encoding') AND j.message_id IS NULL AND j.file_id IS NULL AND j.approved_at IS NULL))",id,value?.action==='draft'?1:0);if(!saved)return{state:'not-editable'};
  // Editing and generation must use the same frozen article, not a shorter
  // parent RSS excerpt that can no longer support the reviewed script.
  const job=videoSourceSnapshot(saved,JSON.parse(saved.kit));
  if(value?.action==='align'){const audio=await db.first("SELECT state,error FROM news_narration WHERE story_id=? AND mp3 IS NOT NULL AND (state IN ('align','ready') OR (state='align-wait' AND error IN ('alignment-time','alignment-empty','alignment-transcript-mismatch')))",id);if(!audio)return{state:'voice-required'};if(audio.state==='align-wait')await env.DB.batch([env.DB.prepare("UPDATE news_narration SET state='align',error=NULL WHERE story_id=?").bind(id),env.DB.prepare('DELETE FROM runtime WHERE key=?').bind('narration_retry:'+id)]);const result=await next(id,job,JSON.parse(job.plan));if(['alignment-ready','ready'].includes(result.state))await db.run("UPDATE video_jobs SET lease_until=0,error=NULL WHERE story_id=? AND state='motion-narration' AND file_id IS NULL AND message_id IS NULL AND approved_at IS NULL",id);return result;}
  if(value?.action==='draft'){
   if(!value.feedback){const cached=await cachedScript(job,JSON.parse(job.plan));if(cached)return{state:'candidate',script:cached,reused:true};}
   const day=new Date(now()).toISOString().slice(0,10);await db.run('INSERT OR IGNORE INTO narration_budget(day) VALUES(?)',day);
   const previewKey='narration_preview_budget:'+day;
   if(!await db.first("INSERT INTO runtime(key,value) VALUES(?, '1') ON CONFLICT(key) DO UPDATE SET value=CAST(CAST(runtime.value AS INTEGER)+1 AS TEXT) WHERE CAST(runtime.value AS INTEGER)<2 RETURNING value",previewKey))return{state:'script-preview-budget'};
   await db.run('UPDATE narration_budget SET scripts=scripts+1 WHERE day=?',day);
   const previous=await db.first('SELECT value FROM runtime WHERE key=?','narration_script_feedback:'+id);
   try{const candidate=await timeout(script(env,job,JSON.parse(job.plan),{feedback:value.feedback||(previous?JSON.parse(previous.value):undefined)}),20000);await db.set(await scriptKey(job,JSON.parse(job.plan)),candidate);await db.run('DELETE FROM runtime WHERE key=?','narration_script_feedback:'+id);return{state:'candidate',script:candidate};}catch(e){if(e.draft&&JSON.stringify(e.draft).length<8500)await db.set('narration_script_feedback:'+id,{reason:String(e.message).slice(0,180),beatIndex:e.beatIndex,draft:e.draft});return{state:'invalid-candidate',reason:String(e.message).slice(0,180),...(e.draft?{untrustedDraft:e.draft}:{})};}
  }
  const owner=crypto.randomUUID();if(!await db.lock('visual',owner,now(),30000))return{state:'busy'};
  try{
  await db.run('INSERT OR IGNORE INTO news_narration(story_id,speaker,updated_at) VALUES(?,?,?)',id,JSON.parse(job.plan).voice,now());
  const row=await db.first('SELECT state,script,mp3 IS NOT NULL AS mp3 FROM news_narration WHERE story_id=?',id);if(!/^(script|script-wait|voice|ready)$/.test(row.state)||await db.first("SELECT 1 FROM narration_requests WHERE story_id=? AND state='generating'",id))return{state:'not-editable'};
  let validated;try{validated=validateNarrative(job,JSON.parse(job.plan),value);}catch{return{state:'invalid-script'};}
  if(row.mp3){if(validated.text!==JSON.parse(row.script).text)return{state:'voice-already-generated'};await db.run('UPDATE news_narration SET script=? WHERE story_id=?',JSON.stringify(validated),id);return{state:'headlines-updated'};}
  await env.DB.batch([env.DB.prepare("UPDATE news_narration SET script=?,state='voice',error=NULL WHERE story_id=?").bind(JSON.stringify(validated),id),env.DB.prepare('UPDATE video_jobs SET lease_until=0,error=NULL WHERE story_id=?').bind(id)]);return{state:'script-ready'};
  }finally{await db.unlock('visual',owner);}
 }
 async function importVoice(id,bytes){await ensureNarrationSchema(env.DB);if(!validSpeech(bytes))return{state:'invalid-audio'};const job=await db.first("SELECT 1 FROM video_jobs WHERE story_id=? AND state IN ('motion-importing','motion-narration') AND file_id IS NULL AND message_id IS NULL AND approved_at IS NULL AND json_extract(plan,'$.reusedFrom') IS NOT NULL",id);if(!job)return{state:'not-editable'};const r=await db.run("UPDATE news_narration SET state='align',mp3=?,error=NULL WHERE story_id=? AND state='voice' AND mp3 IS NULL AND script IS NOT NULL",bytes.buffer.slice(bytes.byteOffset,bytes.byteOffset+bytes.byteLength),id);return{state:r.meta?.changes?'voice-ready':'not-editable'};}
 return{next,material,editScript,importVoice};
}
