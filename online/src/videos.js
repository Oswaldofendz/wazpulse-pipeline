import {Buffer} from 'node:buffer';
import {store} from './store.js';
import {telegram,network,ServiceError} from './io.js';
import {socialKitV2} from './social.js';
import {videoPlan} from './video-plan.js';
import {createCarouselImages} from './carousel-images.js';
import {createStorage} from './storage.js';
import {renderNewsVideo} from './video-render.js';
import {notifyVideoAccess} from './video-review.js';
import{resourceAttribution}from'../assets/resource-footage.js';
const DAY=86400000,MAX_BYTES=8500000,CHUNK=1400000;
const schemas=[
  `CREATE TABLE IF NOT EXISTS video_jobs(story_id TEXT PRIMARY KEY REFERENCES stories(id),state TEXT NOT NULL DEFAULT 'queued',delivery TEXT NOT NULL DEFAULT 'new',kit TEXT NOT NULL,plan TEXT NOT NULL,image_plan TEXT,audio_day TEXT,draft_message TEXT,message_id TEXT,file_id TEXT,duration REAL,approved_at INTEGER,error TEXT,attempts INTEGER NOT NULL DEFAULT 0,send_attempts INTEGER NOT NULL DEFAULT 0,lease_until INTEGER NOT NULL DEFAULT 0,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL)`,
  `CREATE TABLE IF NOT EXISTS video_audio(story_id TEXT REFERENCES stories(id),position INTEGER,state TEXT NOT NULL DEFAULT 'new',mp3 BLOB,PRIMARY KEY(story_id,position))`,
  `CREATE TABLE IF NOT EXISTS video_chunks(story_id TEXT REFERENCES stories(id),position INTEGER,bytes BLOB NOT NULL,PRIMARY KEY(story_id,position))`,
  `CREATE TABLE IF NOT EXISTS video_budget(day TEXT PRIMARY KEY,used INTEGER NOT NULL DEFAULT 0,characters INTEGER NOT NULL DEFAULT 0)`
];
const initialized=new WeakMap();
export async function ensureVideoSchema(binding){
  if(!initialized.has(binding))initialized.set(binding,binding.batch(schemas.map(sql=>binding.prepare(sql).bind())).catch(error=>{initialized.delete(binding);throw error;}));
  await initialized.get(binding);
}
export const validMp4=bytes=>bytes instanceof Uint8Array&&bytes.length>32&&bytes.length<=MAX_BYTES&&Buffer.from(bytes.subarray(4,8)).toString()==='ftyp';
async function speech(env,text){
  const value=await env.AI.run('@cf/deepgram/aura-2-es',{text,speaker:'javier',encoding:'mp3'});
  let response;
  if(value?.getReader)response=new Response(value);
  else if(value instanceof ArrayBuffer||value instanceof Uint8Array)response=new Response(value);
  else if(typeof value?.audio==='string')response=new Response(Buffer.from(value.audio,'base64'));
  else throw new ServiceError('voice-output');
  const reader=response.body.getReader(),chunks=[];let size=0;
  try{while(true){const part=await reader.read();if(part.done)break;size+=part.value.length;if(size>600000){await reader.cancel();throw new ServiceError('voice-size');}chunks.push(part.value);}}
  finally{reader.releaseLock();}
  const bytes=new Uint8Array(Buffer.concat(chunks,size));
  if(bytes.length<100||!(Buffer.from(bytes.subarray(0,3)).toString()==='ID3'||bytes[0]===255&&(bytes[1]&224)===224))throw new ServiceError('voice-format');
  return bytes;
}
export function createVideos(env,{fetcher=fetch,now=Date.now,generateVoice,render=renderNewsVideo,images}={}){
  const db=store(env.DB),bot=telegram(env,network(fetcher)),storage=createStorage(env,{fetcher,now});
  const pictures=images||createCarouselImages(env,{fetcher,now});
  const enabled=()=>env.VIDEO_ENABLED==='true'&&env.MEDIA_ENABLED==='true'&&env.PIPELINE_ENABLED==='true';
  const edit=async(job,text)=>bot.edit(job.draft_message,text).catch(()=>{});
  async function enqueue(id,messageId){
    if(env.VIDEO_SLIDESHOW_ENABLED!=='true')return {state:'retired-format'};
    if(!enabled())return {state:'disabled'};
    await ensureVideoSchema(env.DB);
    let story;
    if(messageId!==undefined){
      story=await db.review(id,messageId,true,now());
      if(!story){
        const allowed=await db.first("SELECT 1 AS ok FROM stories s WHERE s.id=? AND s.state='approved' AND (s.message_id=? OR EXISTS(SELECT 1 FROM channel_jobs j WHERE j.story_id=s.id AND j.draft_message=?))",id,String(messageId),String(messageId));
        const control=await db.first('SELECT value FROM runtime WHERE key=?','channel_review_control:'+id+':tiktok');
        if(!allowed&&(!control||JSON.parse(control.value).state!=='sent'||String(JSON.parse(control.value).messageId)!==String(messageId)))return {state:'approval-required'};
      }
    }
    story=story||await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",id);
    if(!story)return {state:'approval-required'};
    const existing=await db.first('SELECT state,delivery FROM video_jobs WHERE story_id=?',id);if(existing)return existing;
    const saved=await db.first("SELECT value FROM runtime WHERE key IN (?,?) ORDER BY CASE WHEN key=? THEN 0 ELSE 1 END LIMIT 1",'channel_social_kit:'+id+':tiktok','channel_social_kit:'+id,'channel_social_kit:'+id+':tiktok');
    const kit=saved?JSON.parse(saved.value):socialKitV2(story,{platform:'tiktok'});
    let plan;try{plan=videoPlan(kit);}catch{return {state:'source-detail-required'};}
    if(!await storage.allow(10000000))return {state:'storage-paused'};
    const inserted=await db.run("INSERT OR IGNORE INTO video_jobs(story_id,state,delivery,kit,plan,created_at,updated_at) VALUES(?,'drafting','sending',?,?,?,?)",id,JSON.stringify(kit),JSON.stringify(plan),now(),now());
    if(!inserted.meta?.changes)return {state:'existing'};
    try{
      const message=await bot.send('🎬 Preparando vídeo de la noticia\n\n'+plan.title+'\n\nVoz en español, imágenes con movimiento y subtítulos. Recibirás un MP4 para revisarlo. No publica en redes.');
      if(!Number.isSafeInteger(message?.message_id))throw Error('Missing message');
      await db.run("UPDATE video_jobs SET state='queued',delivery='sent',draft_message=? WHERE story_id=?",String(message.message_id),id);
      return {state:'queued',scenes:plan.scenes.length};
    }catch{await db.run("UPDATE video_jobs SET state='blocked',delivery='uncertain',error='video-draft-unconfirmed' WHERE story_id=?",id);return {state:'blocked'};}
  }
  async function step(){
    if(!enabled())return {state:'disabled'};
    await ensureVideoSchema(env.DB);
    const instant=now(),day=new Date(instant).toISOString().slice(0,10),owner=crypto.randomUUID();
    if(!await db.lock('visual',owner,instant,180000))return {state:'busy'};
    let job;
    try{
      job=await db.first("SELECT * FROM video_jobs WHERE state IN ('queued','audio','audio-wait','voicing','encoding','rendering','ready','sending') AND lease_until<=? AND (json_extract(plan,'$.mode')='generative-motion' OR ?='true') ORDER BY created_at LIMIT 1",instant,env.VIDEO_SLIDESHOW_ENABLED||'false');
      if(!job)return {state:'idle'};
      const story=await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",job.story_id);if(!story)throw new ServiceError('video-source');
      const kit=JSON.parse(job.kit),plan=JSON.parse(job.plan);
      if(job.state==='sending'){
        await db.run("UPDATE video_jobs SET state='blocked',delivery='uncertain',error='video-delivery-unconfirmed' WHERE story_id=?",job.story_id);
        await notifyVideoAccess(env,job.story_id,{fetcher,now}).catch(()=>{});
        return {state:'blocked'};
      }
      if(job.state==='queued'){
        if(!await storage.allow(10000000))return {state:'storage-paused'};
        const result=await pictures.next(story,kit);
        if(result.state!=='ready'){
          await db.run('UPDATE video_jobs SET lease_until=?,error=? WHERE story_id=?',instant+60000,'video-images-'+result.state,job.story_id);
          return {state:'video-images',provider:result.provider};
        }
        await db.run("UPDATE video_jobs SET state='audio',image_plan=?,error=NULL,lease_until=0,updated_at=? WHERE story_id=?",result.plan.id,instant,job.story_id);
        return {state:'video-images-ready'};
      }
      if(['audio','audio-wait','voicing'].includes(job.state)){
        if(job.state==='voicing'&&job.audio_day===day){
          await db.run("UPDATE video_jobs SET state='audio-wait',lease_until=?,error='voice-unconfirmed' WHERE story_id=?",Date.parse(day+'T00:00:00Z')+DAY,job.story_id);return {state:'voice-unconfirmed'};
        }
        if(job.audio_day!==day){
          const limit=/^[0-2]$/.test(String(env.DAILY_VIDEO_LIMIT))?Number(env.DAILY_VIDEO_LIMIT):2;
          if(!limit)return {state:'video-limit'};
          const reserved=await db.first('INSERT INTO video_budget(day,used,characters) VALUES(?,1,?) ON CONFLICT(day) DO UPDATE SET used=used+1,characters=characters+excluded.characters WHERE used<? AND characters+excluded.characters<=1280 RETURNING used',day,plan.characters,limit);
          if(!reserved){await db.run('UPDATE video_jobs SET lease_until=? WHERE story_id=?',Date.parse(day+'T00:00:00Z')+DAY,job.story_id);return {state:'video-limit'};}
        }
        const cached=await db.all('SELECT position,state,mp3 FROM video_audio WHERE story_id=? ORDER BY position',job.story_id);
        const missing=plan.scenes.map((s,i)=>i).filter(i=>!cached.some(row=>row.position===i&&row.mp3));
        await env.DB.batch([
          env.DB.prepare("UPDATE video_jobs SET state='voicing',audio_day=?,error=NULL,updated_at=? WHERE story_id=?").bind(day,instant,job.story_id),
          ...missing.map(i=>env.DB.prepare("INSERT INTO video_audio(story_id,position,state) VALUES(?,?,'calling') ON CONFLICT(story_id,position) DO UPDATE SET state='calling'").bind(job.story_id,i))
        ]);
        const audio=await Promise.all(missing.map(async i=>{try{return {i,mp3:generateVoice?await generateVoice(plan.scenes[i].text):await speech(env,plan.scenes[i].text)};}catch{return {i,mp3:null};}}));
        await env.DB.batch(audio.map(row=>env.DB.prepare('UPDATE video_audio SET state=?,mp3=? WHERE story_id=? AND position=?').bind(row.mp3?'ready':'failed',row.mp3?row.mp3.buffer.slice(row.mp3.byteOffset,row.mp3.byteOffset+row.mp3.byteLength):null,job.story_id,row.i)));
        const failed=audio.some(row=>!row.mp3);
        await db.run('UPDATE video_jobs SET state=?,lease_until=?,error=?,updated_at=? WHERE story_id=?',failed?'audio-wait':'encoding',failed?Date.parse(day+'T00:00:00Z')+DAY:0,failed?'voice-unavailable':null,instant,job.story_id);
        return {state:failed?'voice-unavailable':'video-audio-ready'};
      }
      if(job.state==='rendering'){
        if(job.attempts>=2)throw new ServiceError('video-render-unconfirmed');
        await db.run("UPDATE video_jobs SET state='encoding',lease_until=? WHERE story_id=?",instant+30000,job.story_id);return {state:'video-render-deferred'};
      }
      if(job.state==='encoding'){
        const last=await db.first("SELECT value FROM runtime WHERE key='visual_last_browser'");
        if(last&&instant-JSON.parse(last.value)<25000)return {state:'browser-cooldown'};
        if(!await storage.allow(10000000))return {state:'storage-paused'};
        const rows=await db.all('SELECT image FROM carousel_images WHERE parent_id=? AND plan_id=? ORDER BY position',job.story_id,job.image_plan);
        const audio=await db.all('SELECT mp3 FROM video_audio WHERE story_id=? ORDER BY position',job.story_id);
        if(rows.length!==kit.slides.length||rows.some(r=>!r.image)||audio.length!==plan.scenes.length||audio.some(r=>!r.mp3))throw new ServiceError('video-material');
        await db.run("UPDATE video_jobs SET state='rendering',attempts=attempts+1,updated_at=? WHERE story_id=?",instant,job.story_id);await db.set('visual_last_browser',instant);
        const result=await render(env,plan,rows.map(r=>r.image),audio.map(r=>Buffer.from(r.mp3).toString('base64')));
        if(!validMp4(result.bytes)||!Number.isFinite(result.duration)||result.duration<5||result.duration>45||result.width!==1080||result.height!==1920||result.fps!==30||result.audioCodec!=='aac')throw new ServiceError('video-output');
        const statements=[];
        for(let offset=0,position=0;offset<result.bytes.length;offset+=CHUNK,position++){
          const part=result.bytes.slice(offset,offset+CHUNK);statements.push(env.DB.prepare('INSERT OR REPLACE INTO video_chunks(story_id,position,bytes) VALUES(?,?,?)').bind(job.story_id,position,part.buffer));
        }
        statements.push(env.DB.prepare("UPDATE video_jobs SET state='ready',duration=?,error=NULL,updated_at=? WHERE story_id=?").bind(result.duration,instant,job.story_id));await env.DB.batch(statements);
        return {state:'video-rendered',duration:result.duration,bytes:result.bytes.length};
      }
      const chunks=await db.all('SELECT bytes FROM video_chunks WHERE story_id=? ORDER BY position',job.story_id),bytes=new Uint8Array(Buffer.concat(chunks.map(r=>Buffer.from(r.bytes))));
      if(!validMp4(bytes))throw new ServiceError('video-file');
      await db.run("UPDATE video_jobs SET state='sending',delivery='sending',send_attempts=send_attempts+1 WHERE story_id=?",job.story_id);
      const motion=plan.mode==='generative-motion';
      const message=await bot.video(bytes,'WaCapital-'+job.story_id.slice(0,8)+'.mp4','🎬 Vídeo · Listo para revisar\n\n'+plan.title+'\n\n'+(plan.presentation==='editorial-story-reel-v1'?'Portada, gráficos animados, metraje ilustrativo y voz con IA.':plan.resourceCredits?.length?'Metraje de recurso, guion, voz con IA y subtítulos.':motion?(plan.voice?'Escenas en movimiento, guion breve, voz y subtítulos sincronizados. Generado con IA.':'Escenas en movimiento generadas con IA, sin narración. Puedes añadir música al subirlo.'):'Voz e imágenes generadas con IA.')+' Fuente: '+plan.source.name+' · '+plan.source.publishedAt.slice(0,10)+'\nNo se ha publicado en redes.'+resourceAttribution(plan),{duration:job.duration,cover:plan.videoCover?new Uint8Array(Buffer.from(plan.videoCover,'base64')):undefined,thumbnail:plan.videoThumbnail?new Uint8Array(Buffer.from(plan.videoThumbnail,'base64')):undefined,keyboard:{inline_keyboard:[[{text:'Aprobar vídeo',callback_data:'vidok:'+job.story_id},{text:'Descartar',callback_data:'vidno:'+job.story_id}]]}});
      if(!message?.video?.file_id||!Number.isSafeInteger(message.message_id))throw new ServiceError('video-delivery-unconfirmed');
      await env.DB.batch([
        env.DB.prepare("UPDATE video_jobs SET state='review',delivery='sent',message_id=?,file_id=?,error=NULL,updated_at=? WHERE story_id=?").bind(String(message.message_id),message.video.file_id,instant,job.story_id),
        env.DB.prepare('DELETE FROM video_chunks WHERE story_id=?').bind(job.story_id),
        env.DB.prepare('UPDATE video_audio SET mp3=NULL WHERE story_id=?').bind(job.story_id)
      ]);
      if(motion){await db.run('DELETE FROM motion_clip_chunks WHERE story_id=?',job.story_id);if(plan.voice)await db.run('UPDATE news_narration SET mp3=NULL WHERE story_id=?',job.story_id);}
      await edit(job,'✅ Vídeo entregado para revisión\n\n'+plan.title+'\n\nEl MP4 está en el mensaje siguiente. Puedes guardarlo, revisarlo y aprobarlo. No se ha publicado en redes.');
      return {state:'video-review'};
    }catch(error){
      if(job){
        const current=await db.first('SELECT state,attempts,send_attempts FROM video_jobs WHERE story_id=?',job.story_id);
        const detail=String(error?.message||'unavailable').replace(/[\u0000-\u001f<>]/g,' ').slice(0,280);
        if(current?.state==='rendering'&&current.attempts<2){await db.run("UPDATE video_jobs SET state='encoding',error=?,lease_until=? WHERE story_id=?",'video-render-retry:'+detail,instant+60000,job.story_id);return {state:'video-render-deferred',reason:detail};}
        const uncertain=current?.state==='sending'&&!error.rejected;
        if(current?.state==='sending'&&error.rejected&&error.status===429&&current.send_attempts<=2){await db.run("UPDATE video_jobs SET state='ready',delivery='sent',lease_until=?,error='video-delivery-deferred' WHERE story_id=?",instant+error.retryAfter*1000,job.story_id);return {state:'video-delivery-deferred'};}
        await db.run('UPDATE video_jobs SET state=?,delivery=?,error=? WHERE story_id=?','blocked',uncertain?'uncertain':'sent',error instanceof ServiceError?error.service:'video-preparation:'+detail,job.story_id);
        if(uncertain)await notifyVideoAccess(env,job.story_id,{fetcher,now}).catch(()=>{});
        await edit(job,uncertain?'⚠️ No se confirmó la entrega del vídeo. El archivo sigue guardado; comprueba Telegram antes de reintentarlo.':'⚠️ El vídeo necesita revisión. El texto, las imágenes y el audio guardados se conservan.');
      }
      return {state:'blocked'};
    }finally{await db.unlock('visual',owner);}
  }
  async function review(id,messageId,approve){
    await ensureVideoSchema(env.DB);
    const row=await db.first("SELECT * FROM video_jobs WHERE story_id=? AND message_id=? AND delivery='sent' AND state IN ('review','approved')",id,String(messageId));
    if(!row)return false;
    await db.run('UPDATE video_jobs SET state=?,approved_at=? WHERE story_id=?',approve?'approved':'rejected',approve?now():null,id);
    const plan=JSON.parse(row.plan);
    await bot.caption(messageId,(approve?'✅ Vídeo aprobado':'Vídeo descartado')+'\n\n'+plan.title+(approve?'\n\nGuarda el MP4 y cárgalo en TikTok, Reels o Shorts. Marca el contenido como generado con IA. No se ha publicado automáticamente.':'')+resourceAttribution(plan),approve?{inline_keyboard:[[{text:'Abrir TikTok',url:'https://www.tiktok.com/tiktokstudio/upload'}]]}:{inline_keyboard:[]}).catch(()=>{});
    return true;
  }
  async function status(id){await ensureVideoSchema(env.DB);const row=await db.first('SELECT story_id,state,delivery,plan,draft_message,message_id,duration,approved_at,error,attempts,lease_until FROM video_jobs WHERE story_id=?',id);if(row&&JSON.parse(row.plan).mode==='generative-motion')row.clips=await db.all("SELECT position,state,error,updated_at,json_extract(request,'$.eventId') AS event_id,json_extract(request,'$.replica') AS replica FROM motion_clips WHERE story_id=? ORDER BY position",id);return row;}
  async function retry(id){
    await ensureVideoSchema(env.DB);
    const row=await db.first("SELECT * FROM video_jobs WHERE story_id=? AND state='blocked' AND delivery='sent' AND file_id IS NULL AND message_id IS NULL",id);
    if(!row||!row.image_plan||!row.audio_day)return {state:'not-recoverable'};
    await db.run("UPDATE video_jobs SET state='encoding',attempts=0,error=NULL,lease_until=0 WHERE story_id=?",id);return {state:'encoding'};
  }
  async function file(id){
    await ensureVideoSchema(env.DB);const job=await db.first('SELECT file_id FROM video_jobs WHERE story_id=?',id);if(!job)return null;
    const rows=await db.all('SELECT bytes FROM video_chunks WHERE story_id=? ORDER BY position',id);
    if(rows.length)return new Uint8Array(Buffer.concat(rows.map(r=>Buffer.from(r.bytes))));
    if(job.file_id){const url=await bot.download(job.file_id),response=await fetcher(url,{redirect:'manual',signal:AbortSignal.timeout(30000)});if(!response.ok)throw new ServiceError('video-download');const bytes=new Uint8Array(await response.arrayBuffer());if(!validMp4(bytes))throw new ServiceError('video-download');return bytes;}
    return null;
  }
  return {enqueue,step,review,status,file,retry};
}
