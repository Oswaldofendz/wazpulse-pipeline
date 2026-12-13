import{store}from'./store.js';
import{digest}from'./domain.js';
import{ensureNarrationSchema}from'./news-narration.js';
import{selectResourceFootage}from'../assets/resource-footage.js';
import{VIDEO_LAB_FIXTURE as solarFixture}from'../assets/video-lab-fixture.js';

// Reuse a completed, private comparison. Audio and script are copied inside
// D1, without sending a BLOB as an array of numbers through the Worker.
export async function createFootageComparison(env,id,temperature,{fixture=solarFixture,sourceVariant='after',variant='footage'}={}){
 if(env.VIDEO_LAB_ENABLED!=='true')return{state:'disabled'};
 await ensureNarrationSchema(env.DB);const db=store(env.DB);
 const base=(await digest('video-lab-v1|'+fixture.version+'|'+sourceVariant+'|'+temperature)).slice(0,32);
 const saved=await db.first("SELECT j.plan,j.kit FROM video_jobs j JOIN news_narration n ON n.story_id=j.story_id WHERE j.story_id=? AND j.delivery='sample' AND j.state='ready' AND j.file_id IS NULL AND j.message_id IS NULL AND j.approved_at IS NULL AND n.state='ready' AND n.mp3 IS NOT NULL AND n.timing IS NOT NULL",base);
 if(!saved)return{id,state:'source-sample-required',source:base};
 const {videoCover,videoThumbnail,productionReport,labEditRefresh,labRenderRepair,labVoicePreview,...original}=JSON.parse(saved.plan);
 const plan=selectResourceFootage(fixture,{...original,visualSelection:'phrase-match-v2'}),instant=Date.now();
 plan.lab={fixture:fixture.version,variant,temperature,source:base,reusedNarration:true};
 await env.DB.batch([
  env.DB.prepare("INSERT OR IGNORE INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,notification,created_at,approved_at) SELECT ?,?,title,source,source_url,published_at,0,snippet,'approved','sent',?,? FROM stories WHERE id=?").bind(id,'lab:'+id,instant,instant,base),
  env.DB.prepare("INSERT OR IGNORE INTO video_jobs(story_id,state,delivery,kit,plan,created_at,updated_at) VALUES(?,'motion-images','sample',?,?,?,?)").bind(id,saved.kit,JSON.stringify(plan),instant,instant),
  env.DB.prepare('INSERT OR IGNORE INTO motion_sources(story_id,parent_id) VALUES(?,?)').bind(id,id),
  env.DB.prepare('INSERT OR IGNORE INTO news_narration(story_id,state,script,mp3,timing,speaker,day,error,updated_at) SELECT ?,state,script,mp3,timing,speaker,day,NULL,? FROM news_narration WHERE story_id=?').bind(id,instant,base)
 ]);
 return{id,state:'motion-images',variant,synthetic:true,reusedNarration:true,automaticDelivery:false};
}
