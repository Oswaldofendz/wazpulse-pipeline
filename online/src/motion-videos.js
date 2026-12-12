import{resumeLegacyBrowserWait}from'./render-browser.js';
import{persistVideoChunks,persistMotionChunks,readMotionChunks}from'./video-chunks.js';
import{EDGE_JORGE_FLOW_SPEAKER}from'./edge-speech.js';
import{guardRelevantFootage}from'./footage-relevance.js';
import{NEWS_VOICE_DELIVERY}from'./voice-delivery.js';
import{resourceClipCache}from'./resource-clip-cache.js';
import{browserWait}from'./browser-wait.js';
import{compiledFootage}from'./compiled-footage.js';
import{Buffer}from'node:buffer';
import{prepareSpanishStory}from'./story-language.js';
import{store}from'./store.js';
import{digest}from'./domain.js';
import{telegram,network,ServiceError}from'./io.js';
import{socialKitV2}from'./social.js';
import{createCarouselImages}from'./carousel-images.js';
import{ensureVideoSchema,validMp4}from'./videos.js';
import{resumeIndependentScripts}from'./editorial-text.js';
import{createStorage}from'./storage.js';
import{hfAccount}from'./hf-images.js';
import{hfPool,hfFailure}from'./media-quota.js';
import{motionPrompt,submitMotion,pollMotion,motionOrigin}from'./hf-motion.js';
import{renderMotionVideo}from'./motion-render.js';
import{withHfConnection}from'./hf-connection.js';
import{createNarration,ensureNarrationSchema}from'./news-narration.js';
import{videoProgress,videoPhase}from'./video-progress.js';
import{validateNarrative}from'./news-narrative.js';
import{creatorPlan}from'./creator-script.js';
import{videoStoryboard,VIDEO_STORYBOARD_VERSION}from'./video-storyboard.js';
import{resourceFootage,resourceCredit,selectResourceFootage,RESOURCE_FOOTAGE_VERSION}from'../assets/resource-footage.js';
import{videoProductionReport}from'./video-production-report.js';
import{renderResourceClip}from'./resource-clips.js';
import{nextModelScope,modelscopeEnabled}from'./modelscope.js';
import{creatorSourceKit,createVideoSource,videoSourceSnapshot}from'./video-source.js';
const DAY=86400000;
const imageQueryFailure=error=>/^motion-preparation:D1_ERROR: LIKE or GLOB pattern too complex/.test(error||'');
const schemas=[
 `CREATE TABLE IF NOT EXISTS motion_sources(story_id TEXT PRIMARY KEY REFERENCES video_jobs(story_id),parent_id TEXT NOT NULL REFERENCES stories(id))`,
 `CREATE TABLE IF NOT EXISTS motion_clips(story_id TEXT REFERENCES video_jobs(story_id),position INTEGER,state TEXT NOT NULL DEFAULT 'new',request TEXT,identity TEXT,error TEXT,updated_at INTEGER NOT NULL,PRIMARY KEY(story_id,position))`,
 `CREATE TABLE IF NOT EXISTS motion_clip_chunks(story_id TEXT,clip INTEGER,position INTEGER,bytes BLOB NOT NULL,PRIMARY KEY(story_id,clip,position))`,
 `CREATE TABLE IF NOT EXISTS motion_budget(day TEXT PRIMARY KEY,used INTEGER NOT NULL DEFAULT 0)`,
 `CREATE INDEX IF NOT EXISTS motion_sources_parent ON motion_sources(parent_id,story_id)`
];
const initialized=new WeakMap();
export async function ensureMotionSchema(binding){await ensureVideoSchema(binding);if(!initialized.has(binding))initialized.set(binding,binding.batch(schemas.map(sql=>binding.prepare(sql).bind())).catch(e=>{initialized.delete(binding);throw e;}));await initialized.get(binding);}
const clean=s=>String(s||'').replace(/<[^>]*>/g,' ').replace(/[\u0000-\u001f]/g,' ').replace(/\s+/g,' ').trim();
export function motionPlan(kit){
 if(kit.quality?.ready===false||!Array.isArray(kit.slides)||kit.slides.length<2)throw Error('motion-source-detail');
 const selected=kit.slides.length>3?[0,1,kit.slides.length-1]:kit.slides.map((_,i)=>i);
 const scenes=selected.map(index=>{
  const slide=kit.slides[index],title=clean(slide.title),body=clean(slide.body);
  if(!title||/#|https?:\/\//.test(title+' '+body))throw Error('motion-copy');
  const firstSentence=body.match(/^.*?[.!?](?:\s|$)/)?.[0]?.trim()||body;
  const detail=firstSentence.length<=150?firstSentence:'';
  if(title.length>110)throw Error('motion-title-long');
  return{index,title,detail,duration:4,promptDetail:body};
 });
 return{version:'news-motion-v1',mode:'generative-motion',title:scenes[0].title,scenes,source:kit.source,width:1080,height:1920,fps:30,voice:null,caption:kit.tiktok?.caption||kit.title};
}
export function createMotionVideos(env,{fetcher=fetch,now=Date.now,images,submit=submitMotion,poll=pollMotion,render=renderMotionVideo,resourceRender=renderResourceClip,connection=withHfConnection,continuous=true,narration}={}){
 const db=store(env.DB),bot=telegram(env,network(fetcher)),pictures=images||createCarouselImages(env,{fetcher,now}),storage=createStorage(env,{fetcher,now});
 const enabled=()=>env.VIDEO_ENABLED==='true'&&env.MEDIA_ENABLED==='true'&&env.PIPELINE_ENABLED==='true';
 const narrator=narration||createNarration(env,{now}),progress=videoProgress(env,bot),clipCache=resourceClipCache(env,{now});
 const narrated=()=>env.VIDEO_NARRATION_ENABLED==='true';
 const creator=()=>narrated()&&env.VIDEO_CREATOR_ENABLED==='true';
 const sourceReader=createVideoSource(env,{fetcher,now});
 async function switchToResources(parent,id,{locked=false}={}){
  const row=await db.first("SELECT * FROM video_jobs WHERE story_id=? AND state IN ('motion-images','motion-clips','motion-wait') AND delivery='sent' AND file_id IS NULL AND message_id IS NULL AND approved_at IS NULL",id);if(!row)return null;
  const old=JSON.parse(row.plan);if(!['news-motion-v5','news-motion-v6','news-motion-v7','news-motion-v8','news-motion-v9','news-motion-v10'].includes(old.version)||old.mediaPlan===RESOURCE_FOOTAGE_VERSION)return null;
  if(await db.first("SELECT 1 FROM motion_clips WHERE story_id=? AND state IN ('calling','generating') LIMIT 1",id))return null;
  const owner=locked?null:crypto.randomUUID();if(owner&&!await db.lock('visual',owner,now(),180000))return null;
  try{
   const narration=await db.first("SELECT script FROM news_narration WHERE story_id=? AND state='ready'",id);if(!narration?.script)return null;
   const kit=JSON.parse(row.kit),source=videoSourceSnapshot(parent,kit),plan=selectResourceFootage(source,videoStoryboard(source,old,JSON.parse(narration.script))),ready=await db.all("SELECT position FROM motion_clips WHERE story_id=? AND state='ready'",id),done=new Set(ready.map(r=>r.position));
   if(!plan.scenes.every((s,i)=>done.has(i)||s.resourceKey))return null;
   for(const i of done)plan.scenes[i]=old.scenes[i];plan.resourceCredits=[...new Set(plan.scenes.map(s=>s.resourceKey).filter(Boolean))].map(resourceCredit);kit.videoStoryboard={version:VIDEO_STORYBOARD_VERSION,scenes:plan.scenes};const state=row.image_plan?'motion-clips':'motion-images';
   const result=await db.run("UPDATE video_jobs SET state=?,plan=?,kit=?,error=NULL,lease_until=0 WHERE story_id=? AND state=? AND file_id IS NULL AND message_id IS NULL AND approved_at IS NULL",state,JSON.stringify(plan),JSON.stringify(kit),id,row.state);return result.meta?.changes?{state}:null;
  }finally{if(owner)await db.unlock('visual',owner);}
 }
 async function enqueue(parentId,messageId){
  if(!enabled())return{state:'disabled'};
  await ensureMotionSchema(env.DB);
  let parent;
  if(messageId!==undefined){
   parent=await db.review(parentId,messageId,true,now());
   if(!parent){
    const allowed=await db.first("SELECT 1 AS ok FROM stories s WHERE s.id=? AND s.state='approved' AND (s.message_id=? OR EXISTS(SELECT 1 FROM channel_jobs j WHERE j.story_id=s.id AND j.draft_message=?))",parentId,String(messageId),String(messageId));
    const control=await db.first('SELECT value FROM runtime WHERE key=?','channel_review_control:'+parentId+':tiktok');
    if(!allowed&&(!control||JSON.parse(control.value).state!=='sent'||String(JSON.parse(control.value).messageId)!==String(messageId)))return{state:'approval-required'};
   }
  }
  parent=parent||await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",parentId);if(!parent)return{state:'approval-required'};
  const language=await prepareSpanishStory(env,parent,{fetcher,now,persist:false});if(language.state!=='ready'){await db.set('video_source_pending:'+parentId,{parentId,startedAt:now(),retryAt:language.until,reason:'translation-pending'});return{state:'source-fetch-pending',reason:'translation-pending'};}parent=language.story;
  const id=(await digest(parentId+(creator()?'|news-motion-v10':narrated()?'|news-motion-v3':'|news-motion-v1'))).slice(0,32),existing=await db.first("SELECT state,delivery,error,lease_until,json_array_length(plan,'$.scenes') AS clips_total,(SELECT COUNT(*) FROM motion_clips c WHERE c.story_id=video_jobs.story_id AND c.state='ready') AS clips_ready FROM video_jobs WHERE story_id=?",id);
  if(existing){if(creator()){const switched=await switchToResources(parent,id);if(switched)return{id,...existing,...switched,error:null,resumed:true};}if(existing.state==='blocked'&&imageQueryFailure(existing.error)){const recovered=await retry(id);if(recovered.state!=='not-recoverable')return{id,...existing,...recovered,error:null,resumed:true};}return{id,...existing};}
  const saved=await db.first('SELECT value FROM runtime WHERE key IN (?,?) ORDER BY CASE WHEN key=? THEN 0 ELSE 1 END LIMIT 1','channel_social_kit:'+parentId+':tiktok','channel_social_kit:'+parentId,'channel_social_kit:'+parentId+':tiktok');
  let kit=saved?JSON.parse(saved.value):socialKitV2(parent,{platform:'tiktok'}),plan;
  try{if(creator()){
   const prepared=await sourceReader.prepare(parent,kit);
   if(prepared.state!=='ready'){
    if(prepared.state==='unavailable')return{state:'source-detail-required',reason:prepared.reason};
    const key='video_source_pending:'+parentId,old=await db.first('SELECT value FROM runtime WHERE key=?',key),startedAt=old?JSON.parse(old.value).startedAt:now();
    if(now()-startedAt>DAY){await db.run('DELETE FROM runtime WHERE key=?',key);return{state:'source-detail-required',reason:prepared.reason};}
    await db.set(key,{parentId,startedAt,retryAt:Math.max(now()+60000,prepared.until||0),reason:prepared.reason});return{state:'source-fetch-pending',reason:prepared.reason};
   }
   parent=prepared.story;kit=prepared.kit;plan={...creatorPlan(parent,kit,env),title:kit.title};
  }else{plan=motionPlan(kit);if(narrated())Object.assign(plan,{version:'news-motion-v3',voice:'aquila'});}}catch(error){return{state:'source-detail-required',reason:error.message};}
  if(!await storage.allow(30000000))return{state:'storage-paused'};
  const instant=now();
  const results=await env.DB.batch([
   env.DB.prepare("INSERT OR IGNORE INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,assets,state,notification,editorial,created_at,approved_at) SELECT ?,?,?,source,source_url,published_at,priority,?,assets,'approved','sent',editorial,?,approved_at FROM stories WHERE id=? AND state='approved'").bind(id,parent.event_key+':motion:'+id,parent.title,parent.snippet,instant,parentId),
   env.DB.prepare("INSERT OR IGNORE INTO video_jobs(story_id,state,delivery,kit,plan,created_at,updated_at) VALUES(?,'motion-drafting','sending',?,?,?,?)").bind(id,JSON.stringify(kit),JSON.stringify(plan),instant,instant),
   env.DB.prepare('INSERT OR IGNORE INTO motion_sources(story_id,parent_id) VALUES(?,?)').bind(id,parentId)
  ]);
  if(!results[1].meta?.changes)return{id,state:'existing'};
  await db.run('DELETE FROM runtime WHERE key=?','video_source_pending:'+parentId);
  try{
   const m=await bot.send('🎬 Vídeo · Preparando el guion\n\nFuente: '+parent.source+'.\n\nSe preparan el guion en español, la narración y el montaje. Recibirás un MP4 para revisar.');
   if(!Number.isSafeInteger(m?.message_id))throw Error('unconfirmed');
   const nextState=creator()?'motion-narration':'motion-images';await db.run("UPDATE video_jobs SET state=?,delivery='sent',draft_message=? WHERE story_id=?",nextState,String(m.message_id),id);await db.set('video_request:'+parentId,{at:now(),state:nextState,id,reason:null});return{id,state:nextState,scenes:plan.scenes.length};
  }catch{await db.run("UPDATE video_jobs SET state='blocked',delivery='uncertain',error='motion-draft-unconfirmed' WHERE story_id=?",id);return{id,state:'blocked'};}
 }
 async function markStarted(job,day){
  if(job.audio_day)return;
  await env.DB.batch([
   env.DB.prepare("INSERT INTO motion_budget(day,used) SELECT ?,1 WHERE EXISTS(SELECT 1 FROM video_jobs WHERE story_id=? AND audio_day IS NULL) ON CONFLICT(day) DO UPDATE SET used=used+1").bind(day,job.story_id),
   env.DB.prepare('UPDATE video_jobs SET audio_day=? WHERE story_id=? AND audio_day IS NULL').bind(day,job.story_id)
  ]);job.audio_day=day;
 }
 async function saveClip(id,index,bytes){
  if(!validMp4(bytes))throw new ServiceError('motion-clip-format');
  await persistMotionChunks(env.DB,id,index,bytes);
  await db.run("UPDATE motion_clips SET state='ready',request=NULL,error=NULL,updated_at=? WHERE story_id=? AND position=?",now(),id,index);
 }
 async function resumeCompiledResources(job){
  if(!job||env.VIDEO_STATIC_FOOTAGE_ENABLED!=='true'||job.error!=='browser-provider-quota'||!['motion-clips','motion-wait'].includes(job.state)||job.file_id||job.message_id||job.approved_at)return false;
  const clip=await db.first("SELECT position FROM motion_clips WHERE story_id=? AND state NOT IN ('ready','calling','generating') AND request IS NULL ORDER BY position LIMIT 1",job.story_id),plan=JSON.parse(job.plan),key=clip&&plan.scenes[clip.position]?.resourceKey;
  if(!key||!await compiledFootage(env,key))return false;
  await db.run("UPDATE video_jobs SET lease_until=0,error=NULL WHERE story_id=? AND error='browser-provider-quota'",job.story_id);job.lease_until=0;job.error=null;return true;
 }
 async function step({sampleId}={}){
  if(!enabled())return{state:'disabled'};
  await ensureMotionSchema(env.DB);await ensureNarrationSchema(env.DB);const instant=now(),owner=crypto.randomUUID(),day=new Date(instant).toISOString().slice(0,10);
  if(!await db.lock('visual',owner,instant,180000))return{state:'busy'};
  let job;
  try{
   if(sampleId){if(env.VIDEO_LAB_ENABLED!=='true'||!/^([a-f0-9]{32})$/.test(sampleId))return{state:'invalid-sample'};job=await db.first("SELECT * FROM video_jobs WHERE story_id=? AND delivery='sample'",sampleId);if(!job)return{state:'not-created'};if(job.state==='ready'||job.state==='blocked')return{state:job.state,reason:job.error};if(job.lease_until>instant)await resumeCompiledResources(job);if(job.lease_until>instant)await resumeLegacyBrowserWait(env,job);if(job.lease_until>instant)return{state:'sample-wait',retryAt:job.lease_until,reason:job.error};}
   else{
   if(env.VIDEO_STATIC_FOOTAGE_ENABLED==='true')await resumeCompiledResources(await db.first("SELECT * FROM video_jobs WHERE delivery='sent' AND state IN ('motion-clips','motion-wait') AND error='browser-provider-quota' AND lease_until>? AND file_id IS NULL AND message_id IS NULL AND approved_at IS NULL ORDER BY created_at LIMIT 1",instant));
   await resumeLegacyBrowserWait(env,await db.first("SELECT * FROM video_jobs WHERE delivery='sent' AND state IN ('motion-clips','motion-wait','motion-encoding') AND error='browser-provider-quota' AND lease_until>? AND file_id IS NULL AND message_id IS NULL AND approved_at IS NULL AND json_extract(plan,'$.browserWaitPolicy') IS NULL ORDER BY created_at LIMIT 1",instant));
   await resumeIndependentScripts(env,instant);
   // A new licensed catalogue can finish waiting work without another click.
   // Check once per catalogue version; never replace an accepted GPU request,
   // finished clip, delivered file, audio or a provider's actual quota state.
   const upgrade=await db.first("SELECT j.story_id,m.parent_id FROM video_jobs j JOIN motion_sources m ON m.story_id=j.story_id JOIN news_narration n ON n.story_id=j.story_id LEFT JOIN runtime r ON r.key='resource_plan_upgrade:'||j.story_id WHERE j.state IN ('motion-images','motion-clips','motion-wait') AND j.delivery='sent' AND j.file_id IS NULL AND j.message_id IS NULL AND j.approved_at IS NULL AND n.state='ready' AND json_extract(j.plan,'$.mediaPlan') IS NOT ? AND (r.value IS NULL OR json_extract(r.value,'$.version') IS NOT ?) AND NOT EXISTS(SELECT 1 FROM motion_clips c WHERE c.story_id=j.story_id AND c.state IN ('calling','generating')) ORDER BY j.created_at LIMIT 1",RESOURCE_FOOTAGE_VERSION,RESOURCE_FOOTAGE_VERSION);
   if(upgrade){const original=await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",upgrade.parent_id),changed=original?await switchToResources(original,upgrade.story_id,{locked:true}):null;await db.set('resource_plan_upgrade:'+upgrade.story_id,{version:RESOURCE_FOOTAGE_VERSION,at:instant});if(changed)return{state:'motion-resources-resumed',id:upgrade.story_id};}
   // Retired local ceilings are not provider quotas. Release only unfinished
   // jobs; real provider cooldowns and uncertain deliveries remain untouched.
   await db.run("UPDATE video_jobs SET lease_until=0,error=NULL WHERE state IN ('motion-narration','motion-images','motion-wait') AND error IN ('script-budget','voice-budget','alignment-budget','motion-daily-cap') AND delivery='sent' AND file_id IS NULL AND message_id IS NULL AND approved_at IS NULL");
   // Alternate a ready-material turn with the ordinary aging queue. A stream
   // of failing GPU jobs must not hold up an edition whose clips are complete;
   // a stream of fresh editions must not starve older work either. The visual
   // lock serializes this flag, and provider leases/uncertain speech still hold.
   const completedTurn=await db.first('SELECT value FROM runtime WHERE key=?','video_ready_material_turn');
   if(completedTurn?.value!=='true')job=await db.first("SELECT j.* FROM video_jobs j JOIN news_narration n ON n.story_id=j.story_id WHERE j.state IN ('motion-narration','motion-encoding','motion-rendering') AND j.delivery='sent' AND j.file_id IS NULL AND j.message_id IS NULL AND j.approved_at IS NULL AND j.lease_until<=? AND n.state IN ('voice','align','ready') AND n.script IS NOT NULL AND json_array_length(j.plan,'$.scenes')>=3 AND (SELECT COUNT(*) FROM motion_clips c WHERE c.story_id=j.story_id AND c.state='ready')=json_array_length(j.plan,'$.scenes') AND NOT EXISTS(SELECT 1 FROM narration_requests r WHERE r.story_id=j.story_id AND r.state='generating') ORDER BY j.created_at LIMIT 1",instant);
   // Native clips must get a turn before all scenes are finished. Otherwise a
   // large aging GPU backlog can repeatedly delay every single resource shot.
   if(!job){const resourceTurn=await db.first('SELECT value FROM runtime WHERE key=?','video_resource_turn');if(resourceTurn?.value!=='true')job=await db.first("SELECT j.* FROM video_jobs j JOIN news_narration n ON n.story_id=j.story_id WHERE j.state IN ('motion-images','motion-clips','motion-wait') AND j.delivery='sent' AND j.file_id IS NULL AND j.message_id IS NULL AND j.approved_at IS NULL AND j.lease_until<=? AND n.state='ready' AND json_extract(j.plan,'$.mediaPlan')=? AND NOT EXISTS(SELECT 1 FROM json_each(j.plan,'$.scenes') s WHERE json_extract(s.value,'$.resourceKey') IS NULL) AND NOT EXISTS(SELECT 1 FROM motion_clips c WHERE c.story_id=j.story_id AND c.state IN ('calling','generating')) ORDER BY j.updated_at,j.created_at LIMIT 1",instant,RESOURCE_FOOTAGE_VERSION);if(job)await db.set('video_resource_turn',true);else if(resourceTurn)await db.run('DELETE FROM runtime WHERE key=?','video_resource_turn');}
   if(job)await db.set('video_ready_material_turn',true);
   else{
    if(completedTurn)await db.run('DELETE FROM runtime WHERE key=?','video_ready_material_turn');
    job=await db.first("SELECT * FROM video_jobs WHERE state IN ('motion-images','motion-clips','motion-wait','motion-narration','motion-encoding','motion-rendering') AND delivery!='sample' AND lease_until<=? ORDER BY CASE WHEN updated_at<? THEN 0 ELSE 1 END,CASE WHEN state IN ('motion-encoding','motion-rendering') THEN 0 WHEN EXISTS(SELECT 1 FROM narration_requests n WHERE n.story_id=video_jobs.story_id AND n.state='generating') THEN 1 WHEN EXISTS(SELECT 1 FROM news_narration n WHERE n.story_id=video_jobs.story_id AND n.mp3 IS NOT NULL) THEN 2 WHEN state IN ('motion-clips','motion-wait') THEN 3 WHEN EXISTS(SELECT 1 FROM news_narration n WHERE n.story_id=video_jobs.story_id AND n.script IS NOT NULL) THEN 4 ELSE 5 END,lease_until,created_at LIMIT 1",instant,instant-300000);
   }
   if(!job){
    const pending=await db.first("SELECT key,value FROM runtime WHERE key GLOB 'video_source_pending:*' AND json_extract(value,'$.retryAt')<=? ORDER BY json_extract(value,'$.retryAt') LIMIT 1",instant);
    if(pending){const claimed=await db.run("UPDATE runtime SET value=json_set(value,'$.retryAt',?) WHERE key=? AND value=?",instant+90000,pending.key,pending.value);if(claimed.meta?.changes){const result=await enqueue(JSON.parse(pending.value).parentId);if(!['source-fetch-pending','storage-paused'].includes(result.state))await db.run('DELETE FROM runtime WHERE key=?',pending.key);return{state:'motion-source-retry',outcome:result.state,id:result.id};}}
    const waiting=await db.first("SELECT j.* FROM video_jobs j JOIN motion_sources m ON m.story_id=j.story_id JOIN stories s ON s.id=m.parent_id WHERE j.state IN ('motion-narration','motion-images','motion-wait') AND j.lease_until>? AND j.delivery='sent' AND s.state='approved' AND NOT EXISTS(SELECT 1 FROM runtime r WHERE r.key='video_progress:'||j.story_id AND json_extract(r.value,'$.reason')=COALESCE(j.error,'generation-pending') AND json_extract(r.value,'$.until')=j.lease_until) ORDER BY j.created_at LIMIT 1",instant);
    if(waiting){await progress.report(waiting,{phase:videoPhase(waiting.error,waiting.state),reason:waiting.error||'generation-pending',until:waiting.lease_until});return{state:'motion-wait-notice'};}
    return{state:'idle'};
   }
   }
   // Age a waiting job into service, then return it to normal stage priority.
   // Slow clip work cannot indefinitely postpone a newly requested script.
   await db.run('UPDATE video_jobs SET updated_at=? WHERE story_id=?',instant,job.story_id);
   const mapping=await db.first('SELECT parent_id FROM motion_sources WHERE story_id=?',job.story_id),original=await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",mapping?.parent_id||'');if(!original)throw new ServiceError('motion-source');
   const kit=JSON.parse(job.kit),plan=JSON.parse(job.plan),parent=videoSourceSnapshot(original,kit);
   if(job.state==='motion-images'){
    if(['news-motion-v5','news-motion-v6','news-motion-v7','news-motion-v8','news-motion-v9','news-motion-v10'].includes(plan.version)&&!plan.mediaPlan){
     if(plan.storyboardVersion!==VIDEO_STORYBOARD_VERSION){const spoken=await narrator.next(job.story_id,parent,plan);if(spoken.state!=='ready')throw Error('storyboard-narration-required');Object.assign(plan,videoStoryboard(parent,plan,spoken.script));}
     Object.assign(plan,selectResourceFootage(parent,plan));kit.videoStoryboard={version:VIDEO_STORYBOARD_VERSION,scenes:plan.scenes};await db.run('UPDATE video_jobs SET plan=?,kit=? WHERE story_id=?',JSON.stringify(plan),JSON.stringify(kit),job.story_id);
    }
    const needed=plan.scenes.filter(s=>!s.resourceKey&&s.renderMode!=='data-card'),imageKit=['news-motion-v5','news-motion-v6','news-motion-v7','news-motion-v8','news-motion-v9','news-motion-v10'].includes(plan.version)?{...kit,videoStyle:'creator-v1',videoStoryboard:{version:VIDEO_STORYBOARD_VERSION,scenes:needed}}:plan.edit==='creator-v1'?{...kit,videoStyle:'creator-v1'}:kit;
    const result=needed.length?await pictures.next(parent,imageKit):{state:'ready',plan:{id:(await digest('resources:'+job.story_id)).slice(0,32)}};if(result.state!=='ready'){await db.run('UPDATE video_jobs SET lease_until=?,error=? WHERE story_id=?',Math.max(instant+60000,result.retryAt||0),'motion-images-'+(result.waitKind||result.state),job.story_id);await progress.report(job,{phase:'images',reason:result.state==='daily-limit'?result.waitKind:undefined,until:result.retryAt});return{state:'motion-images',provider:result.provider};}
    await env.DB.batch([
     env.DB.prepare("UPDATE video_jobs SET state='motion-clips',image_plan=?,error=NULL,lease_until=0 WHERE story_id=?").bind(result.plan.id,job.story_id),
     ...plan.scenes.map((scene,i)=>env.DB.prepare('INSERT OR IGNORE INTO motion_clips(story_id,position,updated_at) VALUES(?,?,?)').bind(job.story_id,i,instant))
    ]);await progress.report(job,{phase:'clips',ready:0,total:plan.scenes.length});return{state:'motion-keyframes-ready'};
   }
   if(['motion-clips','motion-wait'].includes(job.state)){
    const clip=await db.first("SELECT * FROM motion_clips WHERE story_id=? AND state!='ready' ORDER BY CASE WHEN state='generating' AND updated_at<? THEN 1 ELSE 0 END,position LIMIT 1",job.story_id,instant-120000);
    const completed=await db.first("SELECT COUNT(*) AS n FROM motion_clips WHERE story_id=? AND state='ready'",job.story_id);
    await progress.report(job,{phase:'clips',ready:completed.n,total:plan.scenes.length});
    if(!clip){await db.run('UPDATE video_jobs SET state=?,lease_until=0,error=NULL WHERE story_id=?',plan.voice?'motion-narration':'motion-encoding',job.story_id);return{state:'motion-clips-ready'};}
    if(plan.scenes[clip.position]?.renderMode==='data-card'){await db.run("UPDATE motion_clips SET state='ready',request=NULL,error=NULL,updated_at=? WHERE story_id=? AND position=?",instant,job.story_id,clip.position);return{state:'motion-graphic-ready',position:clip.position};}
    const resource=plan.scenes[clip.position]?.resourceKey;if(resource&&resourceFootage[resource]){
     const compiled=await compiledFootage(env,resource);if(compiled){if(!await storage.allow(2500000))return{state:'storage-paused'};await markStarted(job,day);await saveClip(job.story_id,clip.position,compiled.bytes);plan.scenes[clip.position].resourcePreparation='compiled-static';await db.run("UPDATE video_jobs SET state='motion-clips',plan=?,error=NULL,lease_until=0 WHERE story_id=?",JSON.stringify(plan),job.story_id);return{state:'motion-clip-ready',provider:compiled.provider,position:clip.position};}
     const switchSource=async()=>{const used=new Set(plan.scenes.filter((s,i)=>i!==clip.position).map(s=>s.resourceKey&&resourceFootage[s.resourceKey]?.url)),alternative=plan.scenes[clip.position].resourceFallbacks?.find(key=>resourceFootage[key]&&!used.has(resourceFootage[key].url));if(!alternative)return false;plan.scenes[clip.position].resourceKey=alternative;plan.scenes[clip.position].resourceFallbacks=plan.scenes[clip.position].resourceFallbacks.filter(k=>k!==alternative);plan.resourceCredits=[...(plan.resourceCredits||[]).filter(c=>c.key!==alternative),resourceCredit(alternative)];await db.run("UPDATE video_jobs SET state='motion-clips',plan=?,error=NULL,lease_until=0 WHERE story_id=?",JSON.stringify(plan),job.story_id);return true;};
     const cached=await clipCache.get(resource).catch(()=>null);if(cached){await markStarted(job,day);await saveClip(job.story_id,clip.position,cached);await db.run("UPDATE video_jobs SET state='motion-clips',error=NULL,lease_until=0 WHERE story_id=?",job.story_id);return{state:'motion-clip-ready',provider:'licensed-resource-cache',position:clip.position};}
     const blocked=await db.first('SELECT value FROM runtime WHERE key=?','resource_source:'+resource);if(blocked&&JSON.parse(blocked.value).until>instant&&await switchSource())return{state:'motion-resource-alternative'};
     const last=await db.first("SELECT value FROM runtime WHERE key='visual_last_browser'");if(last&&instant-JSON.parse(last.value)<25000)return{state:'browser-cooldown'};
     await markStarted(job,day);
     if(!await storage.allow(5000000))return{state:'storage-paused'};
     const key='resource_attempt:'+job.story_id+':'+clip.position,row=await db.first('SELECT value FROM runtime WHERE key=?',key),attempts=row?JSON.parse(row.value).attempts:0;await db.set(key,{attempts:attempts+1});await db.set('visual_last_browser',instant);
     try{const result=await resourceRender(env,resource);await clipCache.put(resource,result.bytes).catch(()=>null);await saveClip(job.story_id,clip.position,result.bytes);await db.run("UPDATE video_jobs SET state='motion-clips',error=NULL,lease_until=0 WHERE story_id=?",job.story_id);return{state:'motion-clip-ready',provider:'licensed-resource',position:clip.position};}
     catch(e){const detail=String(e?.message||e).split('\n')[0].replace(/https?:\/\/\S+/g,'[source]').slice(0,240);await db.set('resource_error:'+job.story_id+':'+clip.position,{key:resource,at:now(),detail});const browserHold=browserWait(detail,now(),attempts);if(browserHold){await db.run('UPDATE video_jobs SET lease_until=?,error=? WHERE story_id=?',browserHold.until,browserHold.reason,job.story_id);return{state:browserHold.reason,retryAt:browserHold.until};}const limited=/resource-transfer:429:/.test(detail);if(limited)await db.set('resource_source:'+resource,{until:now()+DAY,reason:'source-rate-limit'});if((limited||attempts>=1)&&await switchSource())return{state:'motion-resource-alternative'};if(attempts>=1){delete plan.scenes[clip.position].resourceKey;if(['phrase-match-v1','phrase-match-v2'].includes(plan.visualSelection))plan.scenes[clip.position].renderMode='data-card';await db.run("UPDATE video_jobs SET state='motion-images',plan=?,image_plan=NULL,lease_until=0,error='resource-fallback-to-generation' WHERE story_id=?",JSON.stringify(plan),job.story_id);return{state:'motion-resource-fallback'};}await db.run('UPDATE video_jobs SET lease_until=?,error=? WHERE story_id=?',instant+60000,'resource-retry',job.story_id);return{state:'motion-resource-retry'};}
    }
    const oldRequest=clip.request?JSON.parse(clip.request):null;
    if(oldRequest?.provider==='modelscope')return await independentClip(job,clip,parent,plan);
    const account=await hfAccount(env,fetcher,instant),token=account.usable?env.HF_SPACES_TOKEN:undefined;
    if(account.configured&&!account.usable){if(modelscopeEnabled(env,'video'))return await independentClip(job,clip,parent,plan);await wait(job,'hf-account-verification',instant+300000);return{state:'motion-wait'};}
    if(oldRequest&&clip.identity===account.identity){
     const result=continuous?await connection(env,apiFetch=>poll(oldRequest,{fetcher:apiFetch,token}),motionOrigin(oldRequest.provider)):await poll(oldRequest,{fetcher,token});
     if(result.state==='pending'&&instant-clip.updated_at<1200000){await db.run('UPDATE video_jobs SET lease_until=? WHERE story_id=?',instant+30000,job.story_id);return{state:'motion-generating',position:clip.position};}
     if(result.state==='ready'){await saveClip(job.story_id,clip.position,result.bytes);await db.run("UPDATE video_jobs SET state='motion-clips',lease_until=0,error=NULL WHERE story_id=?",job.story_id);return{state:'motion-clip-ready',position:clip.position};}
     await db.run("UPDATE motion_clips SET state='failed',request=NULL,error=? WHERE story_id=? AND position=?",(result.state==='failed'?'confirmed:':'')+(result.reason||'generation-unconfirmed'),job.story_id,clip.position);
     const failure=await hfFailure(env,account.identity,result,instant,oldRequest.provider==='wan-preview'?'wan-preview':'wan-video');
     await wait(job,failure.reason==='shared-gpu-quota'?'shared-gpu-quota':'motion-provider-unavailable',result.state==='failed'?(modelscopeEnabled(env,'video')||env.VIDEO_MOTION_BACKUP_ENABLED==='true'&&failure.reason!=='shared-gpu-quota'?instant+1000:failure.until):instant+DAY);return{state:'motion-provider-unavailable'};
    }
    if(['calling','failed'].includes(clip.state)&&!clip.error?.startsWith('confirmed:')&&instant-clip.updated_at<DAY&&clip.identity===account.identity){await wait(job,'motion-submission-unconfirmed',clip.updated_at+DAY);return{state:'motion-wait'};}
    const globalPool=await hfPool(env,account.identity,instant);
    if(globalPool){if(modelscopeEnabled(env,'video'))return await independentClip(job,clip,parent,plan);await wait(job,globalPool.reason,globalPool.until);return{state:'motion-wait',until:globalPool.until};}
    const primary=await hfPool(env,account.identity,instant,'wan-video');let provider;
    if(primary){const backup=env.VIDEO_MOTION_BACKUP_ENABLED==='true'?await hfPool(env,account.identity,instant,'wan-preview'):primary;if(backup){if(modelscopeEnabled(env,'video'))return await independentClip(job,clip,parent,plan);await wait(job,primary.reason,Math.min(primary.until,backup.until));return{state:'motion-wait'};}provider='wan-preview';}
    await markStarted(job,day);
    if(!await storage.allow(30000000))return{state:'storage-paused'};
    const scene=plan.scenes[clip.position],frame=await db.first('SELECT image FROM carousel_images WHERE parent_id=? AND plan_id=? AND position=?',parent.id,job.image_plan,scene.index);if(!frame?.image)throw new ServiceError('motion-reference');
    await db.run("UPDATE motion_clips SET state='calling',request=NULL,identity=?,updated_at=? WHERE story_id=? AND position=?",account.identity,instant,job.story_id,clip.position);
    const begin=async apiFetch=>{
     const request=await submit(frame.image,motionPrompt(parent,{...scene,body:scene.promptDetail}),{fetcher:apiFetch,token,duration:scene.duration||4,steps:plan.version==='news-motion-v5'?6:4,provider});
     await env.DB.batch([
      env.DB.prepare("UPDATE motion_clips SET state='generating',request=?,error=NULL WHERE story_id=? AND position=?").bind(JSON.stringify(request),job.story_id,clip.position),
      env.DB.prepare("UPDATE video_jobs SET state='motion-clips',lease_until=?,error=NULL WHERE story_id=?").bind(instant+30000,job.story_id)
     ]);
     return continuous?poll(request,{fetcher:apiFetch,token,timeout:90000}):{state:'pending'};
    };
    const generated=continuous?await connection(env,begin,motionOrigin(provider)):await begin(fetcher);
    if(generated.state==='ready'){await saveClip(job.story_id,clip.position,generated.bytes);await db.run("UPDATE video_jobs SET state='motion-clips',lease_until=0,error=NULL WHERE story_id=?",job.story_id);return{state:'motion-clip-ready',position:clip.position};}
    if(generated.state==='failed'){await db.run("UPDATE motion_clips SET state='failed',request=NULL,error=? WHERE story_id=? AND position=?",'confirmed:'+(generated.reason||'generation-unavailable'),job.story_id,clip.position);const failure=await hfFailure(env,account.identity,generated,now(),provider==='wan-preview'?'wan-preview':'wan-video');await wait(job,failure.reason==='shared-gpu-quota'?failure.reason:'motion-provider-unavailable',modelscopeEnabled(env,'video')||env.VIDEO_MOTION_BACKUP_ENABLED==='true'&&failure.reason!=='shared-gpu-quota'?instant+1000:failure.until);return{state:'motion-provider-unavailable'};}
    return{state:'motion-submitted',position:clip.position};
   }
   let spoken;
   if(plan.voice){
    spoken=await narrator.next(job.story_id,parent,plan);
    if(spoken.state!=='ready'){
     await db.run("UPDATE video_jobs SET state='motion-narration',lease_until=?,error=? WHERE story_id=?",spoken.state==='wait'?spoken.until:spoken.state==='script-retry'?instant+60000:0,spoken.reason||null,job.story_id);
     const phase=spoken.state==='wait'?videoPhase(spoken.reason):spoken.state==='script-ready'?'voice':spoken.state==='voice-ready'?'alignment':spoken.state==='alignment-ready'?'narration-ready':'script';
     await progress.report(job,{phase,reason:spoken.state==='wait'?spoken.reason:undefined,until:spoken.until});
     return{state:'motion-narration',stage:spoken.state,reason:spoken.reason};
    }
    // Revalidate saved scripts after upgrades too; shortening a headline must
    // never turn a report about an old hack into a breaking attack claim.
    if(spoken.script?.beats){spoken.script={...spoken.script,...validateNarrative(parent,plan,spoken.script),...(spoken.script.model?{model:spoken.script.model}:{})};await db.run('UPDATE news_narration SET script=? WHERE story_id=?',JSON.stringify(spoken.script),job.story_id);}
    if(job.state==='motion-narration'){
     if(['news-motion-v5','news-motion-v6','news-motion-v7','news-motion-v8','news-motion-v9','news-motion-v10'].includes(plan.version)&&!plan.storyboardVersion){
      const board=videoStoryboard(parent,plan,spoken.script);Object.assign(plan,board);kit.videoStoryboard={version:VIDEO_STORYBOARD_VERSION,scenes:board.scenes};
      plan.title=spoken.script.beats[0].headline;plan.caption=spoken.script.text+'\n\nFuente: '+plan.source.url;
      await db.run('UPDATE video_jobs SET plan=?,kit=? WHERE story_id=?',JSON.stringify(plan),JSON.stringify(kit),job.story_id);
     }
     const pending=await db.first("SELECT 1 FROM motion_clips WHERE story_id=? AND state!='ready'",job.story_id);const state=plan.edit==='creator-v1'&&!job.image_plan&&!plan.reusedFrom?'motion-images':pending?'motion-clips':'motion-encoding';await db.run('UPDATE video_jobs SET state=?,lease_until=0,error=NULL WHERE story_id=?',state,job.story_id);return{state:'motion-narration-ready'};
    }
   }
   const relevant=spoken?.script?guardRelevantFootage(plan,spoken.script):null;if(relevant){Object.assign(plan,relevant);await db.run('UPDATE video_jobs SET plan=? WHERE story_id=?',JSON.stringify(plan),job.story_id);}
   if(job.state==='motion-rendering'&&job.attempts>=2)throw new ServiceError('motion-render-unconfirmed');
   if(job.state==='motion-encoding'&&!job.file_id&&!job.message_id&&!job.approved_at&&!plan.voiceDelivery&&plan.presentation==='editorial-story-reel-v1'){
    plan.voiceDelivery={...NEWS_VOICE_DELIVERY};plan.minSeconds=(plan.minSeconds||14)/NEWS_VOICE_DELIVERY.tempo;plan.targetSeconds=(plan.targetSeconds||35)/NEWS_VOICE_DELIVERY.tempo;
    await db.run('UPDATE video_jobs SET plan=? WHERE story_id=?',JSON.stringify(plan),job.story_id);
   }
   const last=await db.first("SELECT value FROM runtime WHERE key='visual_last_browser'");if(last&&instant-JSON.parse(last.value)<25000)return{state:'browser-cooldown'};
   const clips=[];for(let i=0;i<plan.scenes.length;i++){if(plan.scenes[i].renderMode==='data-card'){clips.push(null);continue;}const bytes=await readMotionChunks(env.DB,job.story_id,plan.scenes[i].clipPosition??i);if(!validMp4(bytes))throw new ServiceError('motion-material');clips.push(bytes);}
   await db.run("UPDATE video_jobs SET state='motion-rendering',attempts=attempts+1,updated_at=? WHERE story_id=?",instant,job.story_id);await db.set('visual_last_browser',instant);
   await progress.report(job,{phase:'encoding'});
   const result=await render(env,plan,clips,spoken);if(!validMp4(result.bytes)||result.duration<(plan.minSeconds||4)||result.duration>(plan.maxSeconds||18)||result.fps!==30||result.width!==1080||result.height!==1920||result.originalFrames<30&&!plan.scenes.every(s=>s.renderMode==='data-card')||plan.voice&&result.audioCodec!=='aac')throw new ServiceError('motion-output');
   if(result.thumbnail){const thumb=Buffer.from(result.thumbnail,'base64');if(thumb.length<100||thumb.length>200000||thumb[0]!==255||thumb[1]!==216)throw new ServiceError('motion-thumbnail');plan.videoThumbnail=result.thumbnail;plan.coverTimestampMs=0;}if(result.coverImage){const cover=Buffer.from(result.coverImage,'base64');if(cover.length<100||cover.length>400000||cover[0]!==255||cover[1]!==216)throw new ServiceError('motion-cover');plan.videoCover=result.coverImage;}
   if(plan.qualityMetrics){const keys=['script','voice','align'].map(stage=>'narration_attempt:'+job.story_id+':'+stage),rows=await db.all('SELECT key,value FROM runtime WHERE key IN (?,?,?,?)',...keys,'narration_rejections:'+job.story_id);plan.observedReservations={scope:'last-hour-stage-reservations-not-provider-balance',...Object.fromEntries(keys.map((key,i)=>{const row=rows.find(r=>r.key===key);return[['script','voice','alignment'][i],row?JSON.parse(row.value).attempts:0];})),scriptRejections:Number(rows.find(r=>r.key==='narration_rejections:'+job.story_id)?.value||0)};}
   plan.productionReport=videoProductionReport(plan,result,spoken);
   const chunkCount=await persistVideoChunks(env.DB,job.story_id,result.bytes);
   await env.DB.batch([
    env.DB.prepare('DELETE FROM video_chunks WHERE story_id=? AND position>=?').bind(job.story_id,chunkCount),
    env.DB.prepare("UPDATE video_jobs SET state='ready',duration=?,plan=?,error=NULL,lease_until=0 WHERE story_id=?").bind(result.duration,JSON.stringify(plan),job.story_id)
   ]);return{state:'motion-rendered',duration:result.duration,bytes:result.bytes.length};
  }catch(error){
   if(job){
    const state=await db.first('SELECT state,attempts FROM video_jobs WHERE story_id=?',job.story_id);
    if(['motion-clips','motion-wait'].includes(state?.state)){
     const active=await db.first("SELECT position,request FROM motion_clips WHERE story_id=? AND state='generating' AND request IS NOT NULL ORDER BY position LIMIT 1",job.story_id);
     if(active){await db.run("UPDATE video_jobs SET state='motion-clips',lease_until=?,error='motion-poll-deferred' WHERE story_id=?",now()+30000,job.story_id);return{state:'motion-poll-deferred'};}
     await wait(job,'motion-submission-unconfirmed',instant+DAY);return{state:'motion-wait'};
    }
    const detail=String(error?.message||'unavailable').replace(/hf_[a-zA-Z0-9]+/g,'[redacted]').replace(/[\u0000-\u001f<>]/g,' ').slice(0,260);
    let browserHold=state?.state==='motion-rendering'?browserWait(detail,now()):null;if(browserHold){const previous=await db.first('SELECT value FROM runtime WHERE key=?','browser_error:'+job.story_id),deferrals=previous?Number(JSON.parse(previous.value).deferrals||0):0;browserHold=browserWait(detail,now(),deferrals);await db.set('browser_error:'+job.story_id,{at:now(),detail,kind:browserHold.kind,deferrals:deferrals+1});await db.run("UPDATE video_jobs SET state='motion-encoding',attempts=MAX(0,attempts-1),lease_until=?,error=? WHERE story_id=?",browserHold.until,browserHold.reason,job.story_id);return{state:browserHold.reason,retryAt:browserHold.until};}
    if(state?.state==='motion-rendering'&&state.attempts<2){await db.run("UPDATE video_jobs SET state='motion-encoding',lease_until=?,error=? WHERE story_id=?",instant+60000,'motion-render-retry:'+detail,job.story_id);return{state:'motion-render-deferred'};}
    await db.run("UPDATE video_jobs SET state='blocked',error=? WHERE story_id=?",error instanceof ServiceError?error.service:'motion-preparation:'+detail,job.story_id);
   }
   return{state:'blocked'};
  }finally{await db.unlock('visual',owner);}
 }
 async function independentClip(job,clip,parent,plan){
  const instant=now(),day=new Date(instant).toISOString().slice(0,10);
  await markStarted(job,day);
  if(!await storage.allow(10000000))return{state:'storage-paused'};
  const scene=plan.scenes[clip.position],id=job.story_id+'-'+clip.position;
  const result=await nextModelScope(env,'video',id,motionPrompt(parent,{...scene,body:scene.promptDetail}),{fetcher,now,duration:scene.duration||5,onReady:bytes=>saveClip(job.story_id,clip.position,bytes)});
  if(result.state==='ready'){await db.run("UPDATE video_jobs SET state='motion-clips',lease_until=0,error=NULL WHERE story_id=?",job.story_id);return{state:'motion-clip-ready',provider:'modelscope',position:clip.position};}
  if(result.state==='pending')await db.run("UPDATE motion_clips SET state='generating',identity='modelscope',request=?,updated_at=? WHERE story_id=? AND position=?",JSON.stringify({provider:'modelscope',id}),instant,job.story_id,clip.position);
  if(result.state==='failed')await db.run("UPDATE motion_clips SET state='failed',request=NULL,error='confirmed:modelscope-generation-failed' WHERE story_id=? AND position=?",job.story_id,clip.position);
  await wait(job,'modelscope-'+(result.reason||result.state),result.retryAt||instant+30000);return{state:'motion-wait',provider:'modelscope',position:clip.position};
 }
 async function wait(job,reason,until){await db.run("UPDATE video_jobs SET state='motion-wait',lease_until=?,error=? WHERE story_id=?",until,reason,job.story_id);const ready=await db.first("SELECT COUNT(*) AS n FROM motion_clips WHERE story_id=? AND state='ready'",job.story_id);await progress.report(job,{phase:'clips',reason,until,ready:ready.n,total:JSON.parse(job.plan).scenes.length});}
 async function retry(id){
  await ensureMotionSchema(env.DB);
  const row=await db.first("SELECT story_id,state,draft_message,error,image_plan,plan FROM video_jobs WHERE story_id=? AND state IN ('blocked','motion-wait') AND delivery='sent' AND file_id IS NULL AND message_id IS NULL AND approved_at IS NULL AND json_extract(plan,'$.mode')='generative-motion'",id);if(!row)return{state:'not-recoverable'};
  if(row.state==='blocked'&&/D1_ERROR: Serialized RPC arguments or return values are limited to 32MiB/.test(row.error||'')){
   const plan=JSON.parse(row.plan),clips=await db.first("SELECT COUNT(*) AS n FROM motion_clips WHERE story_id=? AND state='ready'",id),audio=plan.voice?await db.first("SELECT 1 AS ok FROM news_narration WHERE story_id=? AND state='ready' AND mp3 IS NOT NULL",id):{ok:1};
   if(clips.n!==plan.scenes.length||!audio)return{state:'not-recoverable'};
   const claim=await db.run('INSERT OR IGNORE INTO runtime(key,value) VALUES(?,?)','motion-blob-recovery:bounded-rpc-v1:'+id,JSON.stringify({at:now(),previousError:row.error}));if(!claim.meta?.changes)return{state:'not-recoverable'};
   await db.run("UPDATE video_jobs SET state='motion-encoding',attempts=0,error=NULL,lease_until=0 WHERE story_id=? AND state='blocked' AND file_id IS NULL AND message_id IS NULL AND approved_at IS NULL",id);return{state:'motion-encoding',recovered:'bounded-video-persistence'};
  }
  if(row.state==='blocked'&&imageQueryFailure(row.error)&&!row.image_plan){await db.run("UPDATE video_jobs SET state='motion-images',error=NULL,lease_until=0 WHERE story_id=?",id);return{state:'motion-images'};}
  if(row.state==='motion-wait'){
   const active=await db.first("SELECT position FROM motion_clips WHERE story_id=? AND state='generating' AND request IS NOT NULL",id);
   if(active){await db.run("UPDATE video_jobs SET state='motion-clips',lease_until=0,error=NULL WHERE story_id=?",id);return{state:'motion-clips'};}
   const failed=await db.first("SELECT position FROM motion_clips WHERE story_id=? AND state='failed' AND error LIKE '%404: Not Found%'",id);if(!failed)return{state:'not-recoverable'};
   const claim=await db.run('INSERT OR IGNORE INTO runtime(key,value) VALUES(?,?)','motion-file-recovery:connection-v1:'+id,JSON.stringify(now()));if(!claim.meta?.changes)return{state:'not-recoverable'};
   await env.DB.batch([
    env.DB.prepare("UPDATE motion_clips SET state='new',identity=NULL,request=NULL,error=NULL,updated_at=? WHERE story_id=? AND position=?").bind(now(),id,failed.position),
    env.DB.prepare("UPDATE video_jobs SET state='motion-clips',lease_until=0,error=NULL WHERE story_id=?").bind(id)
   ]);
   await bot.edit(row.draft_message,'🎬 Reanudando el vídeo con la conexión corregida\n\nSe conservan los planos terminados. La versión final llegará para revisión, sin narración ni publicación automática.').catch(()=>{});
   return{state:'motion-clips'};
  }
  await db.run("UPDATE video_jobs SET state='motion-encoding',attempts=0,error=NULL,lease_until=0 WHERE story_id=?",id);return{state:'motion-encoding'};
 }
 async function compact(id){
  await ensureMotionSchema(env.DB);
  const row=await db.first("SELECT * FROM video_jobs WHERE story_id=? AND state IN ('motion-clips','motion-wait','blocked') AND delivery='sent' AND file_id IS NULL AND message_id IS NULL AND approved_at IS NULL",id);
  if(!row)return{state:'not-recoverable'};const plan=JSON.parse(row.plan);if(plan.edit==='creator-v1')return{state:'full-story-required'};if(plan.mode!=='generative-motion'||plan.scenes.length<3||plan.compacted)return{state:'not-recoverable'};
  const ready=await db.all("SELECT position FROM motion_clips WHERE story_id=? AND state='ready' ORDER BY position",id);if(ready.length!==2)return{state:'two-complete-clips-required'};
  const scenes=ready.map(({position})=>({...plan.scenes[position],clipPosition:position}));scenes[0].title=plan.title;
  await env.DB.batch([
   env.DB.prepare("UPDATE video_jobs SET state='motion-encoding',plan=?,lease_until=0,error=NULL WHERE story_id=?").bind(JSON.stringify({...plan,scenes,compacted:true}),id),
   env.DB.prepare("UPDATE motion_clips SET state='omitted',error='operator-short-edition' WHERE story_id=? AND state!='ready'").bind(id)
  ]);return{state:'motion-encoding',scenes:2};
 }
 async function clip(id,position){await ensureMotionSchema(env.DB);if(!Number.isInteger(position)||position<0||position>4)return null;const bytes=await readMotionChunks(env.DB,id,position);return validMp4(bytes)?bytes:null;}
 // Operator-only new edition: reuse actual generated footage, never alter a
 // delivered file or its review decision and never spend GPU quota again.
 async function narratedEdition(sourceId){
  if(!enabled()||!narrated())return{state:'disabled'};await ensureMotionSchema(env.DB);
  const source=await db.first("SELECT j.*,m.parent_id FROM video_jobs j JOIN motion_sources m ON m.story_id=j.story_id JOIN stories s ON s.id=m.parent_id WHERE j.story_id=? AND j.delivery='sent' AND j.state IN ('review','approved') AND s.state='approved'",sourceId);
  if(!source)return{state:'source-review-required'};const old=JSON.parse(source.plan);if(old.mode!=='generative-motion'||old.voice&&!creator())return{state:'not-recoverable'};
  const parent=await db.first('SELECT * FROM stories WHERE id=?',source.parent_id),preferred=creator()?creatorPlan(parent,JSON.parse(source.kit),env):{...old,version:'news-motion-v3',voice:'aquila'};
  if(old.voice===preferred.voice&&JSON.stringify(old.voiceDelivery)===JSON.stringify(preferred.voiceDelivery)&&old.visualPace===preferred.visualPace&&old.speechPauses===preferred.speechPauses)return{state:'not-recoverable'};
  // A voice revision keeps the reviewed writing and shot selection. Only a
  // different voice/profile creates an edition; repeat clicks return its ID.
  const ratio=(old.voiceDelivery?.nativeRate||old.voiceDelivery?.tempo||old.voiceDelivery?.maxTempo||1)/(preferred.voiceDelivery?.nativeRate||preferred.voiceDelivery?.tempo||preferred.voiceDelivery?.maxTempo||1),base=old.voice?{...old,voice:preferred.voice,voiceDelivery:preferred.voiceDelivery,...(preferred.visualPace?{visualPace:preferred.visualPace}:{}),...(preferred.speechPauses?{speechPauses:preferred.speechPauses}:{}),...(old.minSeconds?{minSeconds:old.minSeconds*ratio}:{}),...(old.targetSeconds?{targetSeconds:old.targetSeconds*ratio}:{})}:preferred;
  // A requested continuous Jorge edition also brings legacy layouts up to the
  // current renderer. Preserve the reviewed shot selection/source unchanged.
  if(preferred.voice===EDGE_JORGE_FLOW_SPEAKER&&old.presentation!==preferred.presentation)Object.assign(base,{version:preferred.version,presentation:preferred.presentation,format:preferred.format,reelArt:preferred.reelArt,evidenceScenes:old.evidenceScenes||old.scenes});
  const identity=JSON.stringify({voice:base.voice,delivery:base.voiceDelivery||null,...(base.visualPace?{visualPace:base.visualPace}:{}),...(base.speechPauses?{speechPauses:base.speechPauses}:{})});
  const id=(await digest(sourceId+'|narrated-edition-v2|'+identity)).slice(0,32),existing=await db.first('SELECT state FROM video_jobs WHERE story_id=?',id);if(existing)return{id,...existing};
  const plan={...base,reusedFrom:sourceId,scenes:base.scenes.map((s,i)=>({...s,clipPosition:i}))},instant=now();
  await env.DB.batch([
   env.DB.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,assets,state,notification,editorial,created_at,approved_at) SELECT ?,event_key||?,title,source,source_url,published_at,priority,snippet,assets,'approved','sent',editorial,?,approved_at FROM stories WHERE id=?").bind(id,':narrated:'+id,instant,sourceId),
   env.DB.prepare("INSERT INTO video_jobs(story_id,state,delivery,kit,plan,created_at,updated_at) VALUES(?,'motion-importing','sent',?,?,?,?)").bind(id,source.kit,JSON.stringify(plan),instant,instant),
   env.DB.prepare('INSERT INTO motion_sources(story_id,parent_id) VALUES(?,?)').bind(id,source.parent_id),
   ...plan.scenes.map((s,i)=>env.DB.prepare('INSERT INTO motion_clips(story_id,position,updated_at) VALUES(?,?,?)').bind(id,i,instant))
  ]);return{id,state:'motion-importing',scenes:plan.scenes.length};
 }
 async function importClip(id,position,bytes,framing){
  await ensureMotionSchema(env.DB);
  const job=await db.first("SELECT plan FROM video_jobs WHERE story_id=? AND state='motion-importing' AND approved_at IS NULL AND file_id IS NULL AND message_id IS NULL",id);
  if(!job||!JSON.parse(job.plan).reusedFrom||!Number.isInteger(position)||position<0||position>=JSON.parse(job.plan).scenes.length||bytes.length>3000000||!validMp4(bytes))return{state:'invalid-import'};
  if(framing){const c=framing.sourceCrop;if(!c||[c.x,c.y,c.width,c.height].some(v=>!Number.isFinite(v)||v<0||v>1)||c.width<.3||c.height<.3||c.x+c.width>1.001||c.y+c.height>1.001||!Number.isFinite(framing.focalX)||framing.focalX<0||framing.focalX>1)return{state:'invalid-framing'};}
  const claimed=await db.run("UPDATE motion_clips SET state='importing' WHERE story_id=? AND position=? AND state='new'",id,position);if(!claimed.meta?.changes)return{state:'already-imported'};
  if(framing){const plan=JSON.parse(job.plan);Object.assign(plan.scenes[position],{sourceCrop:framing.sourceCrop,focalX:framing.focalX});await db.run('UPDATE video_jobs SET plan=? WHERE story_id=?',JSON.stringify(plan),id);}
  await saveClip(id,position,bytes);const remaining=await db.first("SELECT 1 FROM motion_clips WHERE story_id=? AND state!='ready'",id);
  if(!remaining)await db.run("UPDATE video_jobs SET state='motion-narration',lease_until=0 WHERE story_id=?",id);return{state:remaining?'motion-importing':'motion-narration'};
 }
 async function status(){
  await ensureMotionSchema(env.DB);await ensureNarrationSchema(env.DB);
  const jobs=await db.all("SELECT j.story_id,m.parent_id,j.state,j.delivery,j.error,j.lease_until,n.state AS narration_state,n.speaker,(SELECT json_extract(r.value,'$.state') FROM runtime r WHERE r.key='video_access_notice:'||j.story_id) AS access_notice_state,(SELECT COUNT(*) FROM motion_clips c WHERE c.story_id=j.story_id AND c.state='ready') AS clips_ready,json_array_length(j.plan,'$.scenes') AS clips_total FROM video_jobs j JOIN motion_sources m ON m.story_id=j.story_id LEFT JOIN news_narration n ON n.story_id=j.story_id ORDER BY j.created_at DESC LIMIT 10");
  const recent=await db.all("SELECT i.update_id,i.created_at,s.id,s.state,s.title,s.snippet,s.editorial,s.source,s.source_url,s.published_at,(SELECT value FROM runtime WHERE key='channel_social_kit:'||s.id||':tiktok') AS saved_kit,(SELECT j.kit FROM video_jobs j JOIN motion_sources m ON m.story_id=j.story_id WHERE m.parent_id=s.id ORDER BY j.created_at DESC LIMIT 1) AS video_kit,(SELECT value FROM runtime WHERE key='video_request:'||s.id) AS outcome FROM (SELECT * FROM inbox ORDER BY update_id DESC LIMIT 50) i JOIN stories s ON s.id=substr(json_extract(i.payload,'$.callback_query.data'),5) WHERE json_extract(i.payload,'$.callback_query.data') LIKE 'vid:%' ORDER BY i.update_id DESC LIMIT 8");
  const requests=recent.map(row=>{const current=row.video_kit?JSON.parse(row.video_kit):null,kit=current?.videoSource?current:row.saved_kit?JSON.parse(row.saved_kit):socialKitV2(row,{platform:'tiktok'}),evidence=videoSourceSnapshot(row,kit);let reason=null,videoBasis=kit.videoSource?.basis||'carousel';try{if(creator()){const source=creatorSourceKit(evidence,kit);creatorPlan(evidence,source,env);videoBasis=source.videoEvidence?.basis||videoBasis;}else motionPlan(kit);}catch(e){reason=e.message;}return{updateId:row.update_id,at:row.created_at,parentId:row.id,parentState:row.state,sourceTitle:evidence.title,sourceExtract:evidence.snippet,carouselQuality:kit.quality||null,carouselTitles:kit.slides?.map(s=>s.title),videoBasis,reason,outcome:row.outcome?JSON.parse(row.outcome):null};});
  return{at:new Date(now()).toISOString(),jobs:jobs.map(j=>({...j,phase:j.state==='ready'?'ready-for-delivery':videoPhase(j.error,j.state==='motion-narration'?(j.narration_state||j.state):j.state)})),requests};
 }
 return{enqueue,step,retry,compact,clip,narratedEdition,importClip,status};
}
