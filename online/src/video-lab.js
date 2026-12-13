import{VIDEO_LAB_FIXTURE as solarFixture,VIDEO_LAB_VARIANTS}from'../assets/video-lab-fixture.js';import{creatorPlan}from'./creator-script.js';import{createMotionVideos,ensureMotionSchema}from'./motion-videos.js';import{store}from'./store.js';import{digest}from'./domain.js';
import{VIDEO_QUALITY_FIXTURE}from'../assets/video-quality-fixture.js';
import{synthesizeEdgeSpeech,EDGE_JORGE_FLOW_SPEAKER,EDGE_JORGE_BALANCED_SPEAKER}from'./edge-speech.js';
import{alignNarrative}from'./news-narrative.js';import{reserveNarrationAttempt}from'./video-work-policy.js';import{validSpeech}from'./hf-speech.js';
import{createFootageComparison}from'./video-lab-footage.js';
export async function videoLab(env,{variant='after',temperature='0.3',action='create'}={}, {voice=synthesizeEdgeSpeech}={}){
 if(env.VIDEO_LAB_ENABLED!=='true')return{state:'disabled'};
 if(!Object.hasOwn(VIDEO_LAB_VARIANTS,variant)||!['0.3','0.5'].includes(temperature)||!['create','step','status','voice-check','repair-render','preview-jorge','refresh-edit','browser-status'].includes(action))return{state:'invalid-lab-request'};
 const fixture=variant.startsWith('quality')?VIDEO_QUALITY_FIXTURE:solarFixture;
 if(action==='browser-status'){const{limits}=await import('@cloudflare/playwright');return{state:'browser-limits',limits:await limits(env.BROWSER)};}
 if(action==='voice-check'){
  const speaker=variant==='before'?EDGE_JORGE_FLOW_SPEAKER:EDGE_JORGE_BALANCED_SPEAKER,db=store(env.DB),key='lab_voice_check:'+new Date().toISOString().slice(0,10)+':'+speaker,saved=await db.first('SELECT value FROM runtime WHERE key=?',key);if(saved)return JSON.parse(saved.value);
  await db.set(key,{state:'voice-check-unconfirmed',speaker});let transcript,result;
  try{const bytes=await voice(env,'Esta es una prueba breve de una narración continua en español.',{speaker,attemptId:(await digest(key)).slice(0,32),onTranscript:raw=>{transcript=raw;}});result={state:'voice-confirmed',speaker,bytes:bytes.length,wordBoundaries:Boolean(transcript),sent:true};}catch(e){result={state:'voice-unavailable',speaker,reason:e.provider==='edge-speech'?e.message:'voice-runtime-error',status:e.status||null,sent:Boolean(e.sent)};}
  await db.set(key,result);return result;
 }
 const flags=Object.fromEntries(['VIDEO_SCRIPT_GUARDS_ENABLED','VIDEO_STATIC_FOOTAGE_ENABLED','VIDEO_SCRIPT_V13_ENABLED','GROQ_STRUCTURED_OUTPUT_ENABLED','VIDEO_VOICE_BALANCED_ENABLED','VIDEO_RELEVANT_FOOTAGE_ENABLED','VIDEO_CLEAN_EDIT_ENABLED','VIDEO_AUDIO_POLISH_ENABLED','VIDEO_QUALITY_METRICS_ENABLED','VIDEO_SHORT_SHOTS_ENABLED','VIDEO_ORIGINAL_BED_ENABLED'].map(k=>[k,'false'])),settings={...env,...flags,...VIDEO_LAB_VARIANTS[variant],VIDEO_SCRIPT_TEMPERATURE:temperature,EDGE_VOICE_SPEAKER:'edge-jorge-flow-es-mx'},id=(await digest('video-lab-v1|'+fixture.version+'|'+variant+'|'+temperature)).slice(0,32),db=store(env.DB);
 await ensureMotionSchema(env.DB);
 let row=await db.first('SELECT state,delivery,error,lease_until,duration,plan,file_id,message_id,approved_at FROM video_jobs WHERE story_id=?',id);
 if(!row&&action==='create'){
  if(variant==='footage')return createFootageComparison(env,id,temperature);
  if(variant==='quality-footage')return createFootageComparison(env,id,temperature,{fixture,sourceVariant:'quality',variant});
  const source={name:fixture.source,url:fixture.source_url,publishedAt:new Date(fixture.published_at).toISOString()},kit={title:fixture.title,source,quality:{ready:true},slides:[{title:fixture.title,body:fixture.title},{title:'La instalación de prueba',body:fixture.snippet}]},plan=creatorPlan(fixture,kit,settings),instant=Date.now();plan.reelArt.demo=true;plan.lab={fixture:fixture.version,variant,temperature};
  await env.DB.batch([
   env.DB.prepare("INSERT OR IGNORE INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,notification,created_at,approved_at) VALUES(?,?,?,?,?,?,0,?,'approved','sent',?,?)").bind(id,'lab:'+id,fixture.title,fixture.source,fixture.source_url,fixture.published_at,fixture.snippet,instant,instant),
   env.DB.prepare("INSERT OR IGNORE INTO video_jobs(story_id,state,delivery,kit,plan,created_at,updated_at) VALUES(?,'motion-narration','sample',?,?,?,?)").bind(id,JSON.stringify(kit),JSON.stringify(plan),instant,instant),
   env.DB.prepare('INSERT OR IGNORE INTO motion_sources(story_id,parent_id) VALUES(?,?)').bind(id,id)
  ]);return{id,state:'motion-narration',variant,synthetic:true,automaticDelivery:false};
 }
 if(!row)return{id,state:'not-created'};
 if(action==='refresh-edit'){
  const plan=JSON.parse(row.plan);if(variant!=='after'||row.delivery!=='sample'||row.state!=='ready'||row.file_id||row.message_id||row.approved_at||plan.labEditRefresh)return{id,state:'edit-refresh-not-applicable'};
  plan.labEditRefresh='captions-v2';await db.run("UPDATE video_jobs SET state='motion-encoding',plan=?,error=NULL,lease_until=0 WHERE story_id=? AND delivery='sample' AND state='ready'",JSON.stringify(plan),id);return{id,state:'motion-encoding',audioPreserved:true,attemptsPreserved:true};
 }
 if(action==='preview-jorge'){
  const plan=JSON.parse(row.plan),n=await db.first('SELECT state,script,speaker FROM news_narration WHERE story_id=?',id);
  if(row.delivery!=='sample'||row.state!=='motion-encoding'||row.file_id||row.message_id||row.approved_at||plan.labVoicePreview||n?.state!=='ready'||n.speaker===plan.voice)return{id,state:'voice-preview-not-applicable'};
  const instant=Date.now(),reservation=await reserveNarrationAttempt(env,id,'voice',instant);if(!reservation.allowed)return{id,state:'voice-preview-wait',retryAt:reservation.until};
  plan.labVoicePreview={state:'calling',requested:plan.voice,previous:n.speaker};await db.run('UPDATE video_jobs SET plan=? WHERE story_id=?',JSON.stringify(plan),id);
  const script=JSON.parse(n.script);let raw;
  await db.run('UPDATE narration_budget SET voice_calls=voice_calls+1,characters=characters+? WHERE day=?',script.text.length,new Date(instant).toISOString().slice(0,10));
  try{
   const bytes=await voice(settings,script.text,{speaker:plan.voice,attemptId:(await digest('lab-voice-preview-v1|'+id)).slice(0,32),onTranscript:value=>{raw=value;}});
   if(!validSpeech(bytes)||!raw)throw Error('voice-preview-metadata');const timing=alignNarrative(script,raw);timing.source='edge-word-boundaries';plan.labVoicePreview.state='ready';
   await env.DB.batch([env.DB.prepare("UPDATE news_narration SET mp3=?,timing=?,speaker=?,error=NULL WHERE story_id=? AND state='ready'").bind(bytes.buffer.slice(bytes.byteOffset,bytes.byteOffset+bytes.byteLength),JSON.stringify(timing),plan.voice,id),env.DB.prepare('UPDATE video_jobs SET plan=? WHERE story_id=?').bind(JSON.stringify(plan),id)]);
   return{id,state:'voice-preview-ready',speaker:plan.voice,bytes:bytes.length};
  }catch(e){plan.labVoicePreview.state='failed';plan.labVoicePreview.reason=e.provider==='edge-speech'?e.message:'voice-preview-invalid';plan.labVoicePreview.sent=Boolean(e.sent);await db.run('UPDATE video_jobs SET plan=? WHERE story_id=?',JSON.stringify(plan),id);return{id,...plan.labVoicePreview,state:'voice-preview-unavailable',originalAudioPreserved:true};}
 }
 if(action==='repair-render'){
  const plan=JSON.parse(row.plan);
  if(row.delivery!=='sample'||row.state!=='blocked'||row.file_id||row.message_id||row.approved_at||plan.labRenderRepair||!/Cannot read properties of null \(reading 'dispose'\)/.test(row.error||''))return{id,state:'repair-not-applicable'};
  plan.labRenderRepair='nullable-clips-v1';
  await db.run("UPDATE video_jobs SET state='motion-encoding',plan=?,error=NULL,lease_until=0 WHERE story_id=? AND delivery='sample' AND state='blocked'",JSON.stringify(plan),id);
  return{id,state:'motion-encoding',repair:plan.labRenderRepair,attemptsPreserved:true};
 }
 if(action==='step')return{id,...await createMotionVideos(settings).step({sampleId:id})};
 const plan=JSON.parse(row.plan),keys=Array.from({length:5},(_,i)=>'resource_error:'+id+':'+i),errors=await db.all('SELECT key,value FROM runtime WHERE key IN (?,?,?,?,?)',...keys);return{id,state:row.state,error:row.error,retryAt:row.lease_until,duration:row.duration,variant,report:plan.productionReport||null,resourceDiagnostics:errors.map(r=>{try{return JSON.parse(r.value);}catch{return{detail:'invalid-diagnostic'};}}),synthetic:true,automaticDelivery:false};
}
