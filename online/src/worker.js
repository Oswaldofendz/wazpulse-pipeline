import{withVideoExperiments}from'./video-experiments.js';
import{videoLab}from'./video-lab.js';
import{contextEditorial,NEWS_CONTEXT_VERSION}from'./news-context.js';
import {isOwner, minimalUpdate, digest} from './domain.js';
import {readBounded, network, telegram} from './io.js';
import {store} from './store.js';
import {createPipeline} from './pipeline.js';
import {createMedia} from './media.js';
import {createStorage} from './storage.js';
import {createChannels} from './channels.js';
import {shareXRequest} from './share-x.js';
import {shareTikTokRequest} from './share-tiktok.js';
import {tiktokAccount, tiktokAuthRequest, tiktokConfigured} from './tiktok-auth.js';
import {tiktokMediaRequest} from './tiktok-drafts.js';
import {auditRequest} from './audit.js';
import {createFast} from './fast.js';
import {socialRevisions} from './social-revision.js';
import {imageCascadeStatus} from './image-backups.js';
import {Buffer} from 'node:buffer';
import {createVideos} from './videos.js';
import {createMotionVideos} from './motion-videos.js';
import {uploadMotionReference} from './hf-motion.js';
import {withHfConnection} from './hf-connection.js';
import {hfAccount} from './hf-images.js';
import {createNarration} from './news-narration.js';
import {audioMime,MAX_SPEECH_BYTES} from './hf-speech.js';
import {quotaAwareEnv,mediaQuotaStatus} from './media-quota.js';
import {operationsStatus} from './operations-status.js';
import {videoReviewRequest,notifyVideoAccess,videoReviewUrl} from './video-review.js';
import {newsCandidates,rankNews,audienceFit,CONTENT_POLICY_VERSION} from './content-selection.js';
import{createXPairImages}from'./x-pair.js';
import{renderResourceClip}from'./resource-clips.js';
import{runVideoStages}from'./video-runner.js';
import{ensureQueryIndexes}from'./query-indexes.js';

const json = (data, status = 200) => Response.json(data, {status, headers: {'Cache-Control': 'no-store'}});
const active = env => env.PIPELINE_ENABLED === 'true';
async function secretMatches(actual, expected) {
  // Compare fixed-length digests; never log either secret or a Telegram URL.
  if (!actual || !expected) return false;
  const [a, b] = await Promise.all([digest(actual), digest(expected)]);
  let mismatch = 0;
  for (let i = 0; i < a.length; i++) mismatch |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return mismatch === 0;
}

export default {
  async fetch(request, env, ctx) {
    env=quotaAwareEnv(withVideoExperiments(env));
    const path = new URL(request.url).pathname;
    if((/^\/portraits\/(?:saylor|buffett)\.jpg$/.test(path)||path==='/media-credits.json')&&env.ASSETS)return env.ASSETS.fetch(request);
    if(path==='/review/video'||path.startsWith('/review/video/'))return videoReviewRequest(request,env);
    if(path==='/share/x'||path.startsWith('/share/x/'))return shareXRequest(request,env);
    if(path==='/share/tiktok'||path.startsWith('/share/tiktok/'))return shareTikTokRequest(request,env);
    if(path.startsWith('/tiktok/media/'))return tiktokMediaRequest(request,env);
    if(['/tiktok/connect','/tiktok/connect.js','/tiktok/start','/tiktok/callback'].includes(path))return tiktokAuthRequest(request,env);
    if(path==='/auditoria'||path==='/auditoria/app.js')return auditRequest(request);
    if (path === '/health' && request.method === 'GET') {
      return json({service: 'wacapital-online', version: '0.47.6', enabled: active(env), databaseBound: Boolean(env.DB), mediaEnabled: env.MEDIA_ENABLED === 'true',videoEnabled:env.VIDEO_ENABLED==='true',videoMode:'generative-motion',narration:env.VIDEO_NARRATION_ENABLED==='true',creatorEditing:env.VIDEO_CREATOR_ENABLED==='true',videoPresentation:env.VIDEO_NARRATION_ENABLED==='true'&&env.VIDEO_CREATOR_ENABLED==='true'?'editorial-story-reel-v1':'full-frame'});
    }
    if (path === '/telegram/webhook' && request.method === 'POST') {
      if (!await secretMatches(request.headers.get('X-Telegram-Bot-Api-Secret-Token'), env.TELEGRAM_WEBHOOK_SECRET)) return json({error: 'Unauthorized'}, 401);
      if (!env.DB || !active(env)) return json({error: 'Pipeline paused'}, 503);
      let update;
      try { update = minimalUpdate(JSON.parse(await readBounded(request, 16_000))); }
      catch { return json({error: 'Invalid update'}, 400); }
      if (!update || !isOwner(update, env)) return json({ok: true});
      try {
        const db = store(env.DB);
        const queued = await db.first("SELECT COUNT(*) AS count FROM inbox WHERE state IN ('new','processing')");
        if (queued.count >= 100) return json({error: 'Inbox full'}, 503);
        await db.queueUpdate(update, Date.now());
        ctx.waitUntil(createPipeline(env).drainInbox(1));
        return json({ok: true});
      } catch { return json({error: 'Queue unavailable'}, 503); }
    }
    if (path.startsWith('/admin/')) {
      if (!await secretMatches(request.headers.get('Authorization'), env.ADMIN_TOKEN ? 'Bearer ' + env.ADMIN_TOKEN : null)) return json({error: 'Unauthorized'}, 401);
      if (!env.DB) return json({error: 'Database not configured'}, 503);
      try {
        await ensureQueryIndexes(env.DB);
        const pipeline = createPipeline(env);
        if(path==='/admin/news-test'&&request.method==='POST'){const input=JSON.parse(await readBounded(request,2000));return json(await pipeline.sendTestNews(input.id,input.headline));}
        const pairPlan=path.match(/^\/admin\/x-pair\/([a-f0-9]{32})\/plan$/);
        if(pairPlan&&request.method==='GET'){const db=store(env.DB),story=await db.first('SELECT * FROM stories WHERE id=?',pairPlan[1]);if(!story)return json({error:'Not found'},404);const revision=await db.first('SELECT value FROM runtime WHERE key=?','channel_x_revision:'+story.id);return json(await createXPairImages(env).describe({...story,visualRevision:revision?JSON.parse(revision.value):0}));}
        if(path==='/admin/news-controls/refresh'&&request.method==='POST'){const input=JSON.parse(await readBounded(request,1500)||'{}'),id=new URL(request.url).searchParams.get('id');if(input.headline!==undefined&&(!/^[a-f0-9]{32}$/.test(id||'')||typeof input.headline!=='string'||input.headline.length>600))return json({error:'Invalid headline correction'},400);return json(await pipeline.refreshNewsControls({translate:new URL(request.url).searchParams.get('translate')==='true',id,headline:input.headline||null}));}
        if(path==='/admin/operations-status'&&request.method==='GET')return json(await operationsStatus(env));
        const xPairPreview=path.match(/^\/admin\/x-pair\/([a-f0-9]{32})\/(preview|proposal)\/([01])$/);
        if(xPairPreview&&request.method==='POST'){const result=await createChannels(env).previewPair(xPairPreview[1],Number(xPairPreview[3]),{proposal:xPairPreview[2]==='proposal'});return result.state==='preview'?new Response(result.bytes,{headers:{'Content-Type':result.bytes[0]===255?'image/jpeg':'image/png','Cache-Control':'private, no-store'}}):json(result,409);}
        if(path==='/admin/content-selection'&&request.method==='GET'){
          const now=Date.now(),rows=await newsCandidates(store(env.DB),now,now-21600000,{processing:true}),ranked=rankNews(rows,{now});
          let recent=[];try{recent=JSON.parse(rows[0]?.recent_context||'[]');}catch{}
          return json({policy:CONTENT_POLICY_VERSION,basis:'editorial-fit-not-viral-probability',socialTrendData:false,postPerformanceData:false,ranked:ranked.map(s=>({id:s.id,title:s.title,source:s.source,priority:s.priority,published_at:s.published_at,...s.audienceFit})),excluded:rows.filter(s=>!audienceFit(s,{now,recent}).eligible).map(s=>({id:s.id,...audienceFit(s,{now,recent})}))});
        }
        if(path==='/admin/hf-account'&&request.method==='POST')return json(await hfAccount(env));
        const motionProbe=path.match(/^\/admin\/motion-reference\/([a-f0-9]{32})$/);
        if(motionProbe&&request.method==='POST'){
          const frame=await store(env.DB).first("SELECT c.image FROM carousel_images c JOIN stories s ON s.id=c.parent_id WHERE c.parent_id=? AND s.state='approved' AND c.position=0 AND c.state='ready' ORDER BY c.updated_at DESC LIMIT 1",motionProbe[1]);
          if(!frame?.image)return json({error:'Approved reference required'},409);
          const account=await hfAccount(env),input=await request.json().catch(()=>({}));const token=account.usable?env.HF_SPACES_TOKEN:undefined;
          return json(await (input.connection==='browser'?withHfConnection(env,fetcher=>uploadMotionReference(frame.image,{fetcher,token})):uploadMotionReference(frame.image,{token})));
        }
        const resourceProbe=path.match(/^\/admin\/video-resource\/([a-z0-9-]+)$/);
        if(resourceProbe&&request.method==='POST'){const db=store(env.DB),owner=crypto.randomUUID();if(!await db.lock('visual',owner,Date.now(),180000))return json({state:'busy'},409);try{const {bytes,...info}=await renderResourceClip(env,resourceProbe[1]);return json({state:'ready',bytes:bytes.length,...info});}catch(e){return json({state:'failed',detail:String(e?.message||e).split('\n')[0].replace(/https?:\/\/\S+/g,'[source]').slice(0,240)},502);}finally{await db.unlock('visual',owner);}}
        if(path==='/admin/video-status'&&request.method==='GET')return json(await createMotionVideos(env).status());
        if(path==='/admin/video-lab'&&request.method==='POST')return json(await videoLab(env,JSON.parse(await readBounded(request,1500))));
        if(path==='/admin/video-step'&&request.method==='POST'){const{motion,video}=await runVideoStages(createMotionVideos(env),createVideos(env));return json(!['idle','disabled','busy'].includes(video.state)?video:motion);}
        const narrationFile=path.match(/^\/admin\/video\/([a-f0-9]{32})\/(narration|voice)$/);
        if(narrationFile&&narrationFile[2]==='narration'&&request.method==='POST')return json(await createNarration(env).editScript(narrationFile[1],JSON.parse(await readBounded(request,6000))));
        if(narrationFile&&narrationFile[2]==='voice'&&request.method==='PUT'){
          const reader=request.body?.getReader();if(!reader)return json({error:'Audio required'},400);let size=0;const parts=[];try{while(true){const r=await reader.read();if(r.done)break;size+=r.value.length;if(size>MAX_SPEECH_BYTES){await reader.cancel();return json({error:'Audio too large'},413);}parts.push(r.value);}}finally{reader.releaseLock();}return json(await createNarration(env).importVoice(narrationFile[1],new Uint8Array(Buffer.concat(parts))));
        }
        if(narrationFile&&request.method==='GET'){
          const row=await createNarration(env).material(narrationFile[1]);if(!row)return json({error:'Not ready'},404);
          const {mp3,...info}=row;return narrationFile[2]==='narration'?json(info):mp3?new Response(new Uint8Array(mp3),{headers:{'Content-Type':audioMime(new Uint8Array(mp3)),'Cache-Control':'private, no-store'}}):json({error:'Voice released after delivery'},404);
        }
        const motionClip=path.match(/^\/admin\/video\/([a-f0-9]{32})\/clip\/([0-4])$/);
        if(motionClip&&request.method==='GET'){const bytes=await createMotionVideos(env).clip(motionClip[1],Number(motionClip[2]));return bytes?new Response(bytes,{headers:{'Content-Type':'video/mp4','Cache-Control':'private, no-store'}}):json({error:'Clip not found'},404);}
        if(motionClip&&request.method==='PUT'){
          const parts=[],reader=request.body?.getReader();let size=0;if(!reader)return json({error:'Clip required'},400);
          try{while(true){const r=await reader.read();if(r.done)break;size+=r.value.length;if(size>3000000){await reader.cancel();return json({error:'Clip too large'},413);}parts.push(r.value);}}finally{reader.releaseLock();}
          const crop=request.headers.get('X-Video-Framing');if(crop?.length>200)return json({error:'Invalid framing'},400);
          return json(await createMotionVideos(env).importClip(motionClip[1],Number(motionClip[2]),new Uint8Array(Buffer.concat(parts)),crop?JSON.parse(crop):undefined));
        }
        const videoPath=path.match(/^\/admin\/video\/([a-f0-9]{32})(?:\/(enqueue|file|retry|compact|narrated|access))?$/);
        if(videoPath){
          const [,id,action]=videoPath,video=createVideos(env);
          if(action==='access'&&request.method==='POST')return json(await notifyVideoAccess(env,id));
          if(action==='access'&&request.method==='GET')return json({url:await videoReviewUrl(env,id)});
          if(action==='enqueue'&&request.method==='POST')return json(await createMotionVideos(env).enqueue(id));
          if(action==='compact'&&request.method==='POST')return json(await createMotionVideos(env).compact(id));
          if(action==='narrated'&&request.method==='POST')return json(await createMotionVideos(env).narratedEdition(id));
          if(action==='retry'&&request.method==='POST'){const motion=await createMotionVideos(env).retry(id);return json(motion.state==='not-recoverable'?await video.retry(id):motion);}
          if(action==='file'&&request.method==='GET'){try{const bytes=await video.file(id);return bytes?new Response(bytes,{headers:{'Content-Type':'video/mp4','Cache-Control':'private, no-store'}}):json({error:'Not ready'},404);}catch(error){return json({error:'Video file unavailable',reason:String(error?.message||'unavailable').replace(/https?:\/\/\S+/g,'[service]').slice(0,240)},503);}}
          if(!action&&request.method==='GET')return json(await video.status(id));
        }
        if(path==='/admin/video-capabilities'&&request.method==='POST'){
          const {launch}=await import('@cloudflare/playwright');
          const browser=await launch(env.BROWSER,{keep_alive:10000});
          try{const page=await browser.newPage();return json(await page.evaluate(()=>({h264:MediaRecorder.isTypeSupported('video/mp4;codecs=avc1.42001E'),mp4Audio:MediaRecorder.isTypeSupported('video/mp4;codecs=avc1.42001E,mp4a.40.2'),webm:MediaRecorder.isTypeSupported('video/webm;codecs=vp9,opus')})));}
          finally{await browser.close();}
        }
        const carousel=path.match(/^\/admin\/carousel\/([a-f0-9]{32})\/(tiktok|instagram)(?:\/([0-4]))?$/);
        if(carousel&&request.method==='GET'){
          const [,id,platform,position]=carousel,db=store(env.DB);
          const saved=await db.first('SELECT value FROM runtime WHERE key=?','channel_social_kit:'+id+':'+platform);
          const kit=saved?JSON.parse(saved.value):null;
          const latest=kit?.visualPlan?.id?null:await db.first('SELECT plan_id FROM carousel_images WHERE parent_id=? ORDER BY updated_at DESC LIMIT 1',id);
          const plan=kit?.visualPlan||latest&&{id:latest.plan_id,style:'ai',state:'preparing'};
          if(!plan?.id)return json({error:'Generated carousel not ready'},404);
          const rows=await db.all('SELECT image_id,position,state,provider,request_id,error,created_at,updated_at,manifest,image FROM carousel_images WHERE parent_id=? AND plan_id=? ORDER BY position',id,plan.id);
          if(position!==undefined){
            const image=rows.find(row=>row.position===Number(position))?.image;
            if(!image)return json({error:'Image unavailable'},404);
            return new Response(Buffer.from(image,'base64'),{headers:{'Content-Type':image.startsWith('iVBOR')?'image/png':image.startsWith('UklG')?'image/webp':'image/jpeg','Cache-Control':'private, no-store'}});
          }
          return json({plan,frames:rows.map(({image,manifest,...row})=>({...row,prompt:JSON.parse(manifest).prompt}))});
        }
        if(path==='/admin/media-quotas'&&request.method==='GET')return json(await mediaQuotaStatus(env));
        if(path==='/admin/image-providers'&&request.method==='GET')return json({costPolicy:env.IMAGE_COST_POLICY==='allow-paid'?'allow-paid':'free-only',providers:await imageCascadeStatus(env),budget:await store(env.DB).all('SELECT * FROM image_provider_budget ORDER BY day DESC LIMIT 20')});
        const imageRecovery=path.match(/^\/admin\/image-recovery\/([a-f0-9]{32})$/);
        if(imageRecovery&&request.method==='POST')return json(await createChannels(env).resumeImage(imageRecovery[1]));
        const contextEdit=path.match(/^\/admin\/news-context\/([a-f0-9]{32})$/);if(contextEdit&&request.method==='POST'){const input=JSON.parse(await readBounded(request,2000)),db=store(env.DB),story=await db.first('SELECT * FROM stories WHERE id=?',contextEdit[1]);if(!story)return json({error:'Not found'},404);const editorial=contextEditorial(story,input.translated,story.snippet),resolved={state:'ready',editorial,story:{...story,editorial:JSON.stringify(editorial)},basis:'owner-reviewed-source-excerpt'};await db.set('news_context:'+NEWS_CONTEXT_VERSION+':'+story.id,resolved);return json({state:'ready',headline:editorial.headline});}
        const channelRepair=path.match(/^\/admin\/channel\/([a-f0-9]{32})\/x\/repair$/);if(channelRepair&&request.method==='POST'){const input=JSON.parse(await readBounded(request,1000));return json(await createChannels(env).repairX(channelRepair[1],{format:input.format==='single'?'single':'pair'}));}
        const channelPath=path.match(/^\/admin\/channel\/([a-f0-9]{32})\/(x|tiktok|instagram)(?:\/(notice|draft|review|cancel))?$/);
        if(channelPath) {
          const [,id,platform,action]=channelPath;
          const db=store(env.DB);
          if(request.method==='POST'&&action==='cancel'){const job=await db.first('SELECT draft_message FROM channel_jobs WHERE story_id=? AND platform=?',id,platform);return json({cancelled:job?await createChannels(env).action('cancel'+({x:'x',tiktok:'t',instagram:'i'}[platform]),id,job.draft_message):false});}
          if(request.method==='POST'&&action==='notice')return json({updated:await createChannels(env).recoveryNotice(id,platform)});
          if(request.method==='POST'&&action==='draft')return json(await createChannels(env).refreshDraft(id,platform));
          if(request.method==='POST'&&action==='review')return json(await createChannels(env).refreshReview(id,platform));
          if(request.method==='GET'&&!action) {
            const story=await db.first('SELECT id,title,snippet,source,source_url,published_at,editorial FROM stories WHERE id=?',id);
            const job=await db.first('SELECT state,delivery,error,draft_message,approved_at FROM channel_jobs WHERE story_id=? AND platform=?',id,platform);
            const kit=await db.first('SELECT value FROM runtime WHERE key IN (?,?) ORDER BY CASE WHEN key=? THEN 0 ELSE 1 END LIMIT 1','channel_social_kit:'+id+':'+platform,'channel_social_kit:'+id,'channel_social_kit:'+id+':'+platform);
            const assets=await db.all('SELECT position,length(png) AS bytes,message_id,file_id FROM channel_assets WHERE story_id=? AND platform=? ORDER BY position',id,platform);
            const script=await db.first('SELECT value FROM runtime WHERE key=?','channel_script_status:'+id);
            return json({story,job,kit:kit?JSON.parse(kit.value):null,assets,script:script?JSON.parse(script.value):null});
          }
        }
        const revision=path.match(/^\/admin\/social-revision\/([a-f0-9]{32})(?:\/(ready|[0-4]))?$/);
        if(revision&&request.method==='POST'){
          const service=socialRevisions(env),[,id,action]=revision;
          const result=action==='ready'?await service.ready(id):action?await service.asset(id,Number(action),request):await service.create(id,JSON.parse(await readBounded(request,2_500_000)));
          return json(result,result.status||200);
        }
        if (path === '/admin/tiktok-status' && request.method === 'GET') {
          const account = await tiktokAccount(env);
          return json({mode:env.TIKTOK_MODE==='sandbox'?'sandbox':'production',configured:tiktokConfigured(env),uploadEnabled:env.TIKTOK_UPLOAD_ENABLED==='true',
            mediaVerified:env.TIKTOK_MEDIA_VERIFIED==='true',connected:Boolean(account && !account.refreshing && account.refreshExpires>Date.now()),
            uploads:await store(env.DB).all('SELECT story_id,state,error FROM tiktok_uploads ORDER BY created_at DESC LIMIT 5')});
        }
        if (path === '/admin/status' && request.method === 'GET') return json(await pipeline.status());
        if(path==='/admin/fast-status'&&request.method==='GET')return json(await createFast(env).status());
        if(path==='/admin/fast-tick'&&request.method==='POST')return json(await createFast(env).tick());
        if(path==='/admin/fast-probe'&&request.method==='POST')return json(await createFast(env).probeCrypto());
        if(path==='/admin/share-x-status'&&request.method==='GET') {
          const row=await store(env.DB).first("SELECT value FROM runtime WHERE key='share_x_last_error'");
          return json({lastError:row?JSON.parse(row.value):null});
        }
        if (path === '/admin/tick' && request.method === 'POST') {
          const collect = new URL(request.url).searchParams.get('collect') !== 'false';
          return json(await pipeline.tick({collect}));
        }
        if (path === '/admin/media-step' && request.method === 'POST') return json(await createMedia(env).step());
        if (path === '/admin/channel-step' && request.method === 'POST') return json(await createChannels(env).step());
        if (path === '/admin/channel-status' && request.method === 'GET') {
          const db=store(env.DB);
          return json({jobs:await db.all('SELECT story_id,platform,state,delivery,error,lease_until FROM channel_jobs ORDER BY created_at DESC LIMIT 10'),
            images:await db.all('SELECT story_id,state,provider,error FROM channel_images ORDER BY created_at DESC LIMIT 10'),
            budget:await db.all('SELECT * FROM image_provider_budget ORDER BY day DESC LIMIT 4')});
        }
        if (path === '/admin/storage-status' && request.method === 'GET') return json(await createStorage(env).status());
        if (path === '/admin/storage-plan' && request.method === 'GET') return json(await createStorage(env).plan());
        if (path === '/admin/storage-cleanup' && request.method === 'POST') return json(await createStorage(env).cleanup());
        if (path === '/admin/media-status' && request.method === 'GET') {
          const db = store(env.DB);
          return json({enabled: env.MEDIA_ENABLED === 'true', dailyLimit: env.DAILY_VISUAL_LIMIT || '3',
            budget: await db.all('SELECT * FROM visual_budget ORDER BY day DESC LIMIT 2'),
            jobs: await db.all('SELECT story_id,state,error,attempts,created_at FROM visual_jobs ORDER BY created_at DESC LIMIT 10'),
            assets: await db.all('SELECT story_id,position,filename,delivery FROM visual_assets ORDER BY rowid DESC LIMIT 60')});
        }
        const previewPath = path.match(/^\/admin\/media\/([a-f0-9]{32})\/preview\/([0-5])$/);
        const socialPath=path.match(/^\/admin\/media\/([a-f0-9]{32})\/social-(preview|deliver)\/(instagram|tiktok)\/([1-5])$/);
        if(socialPath&&request.method==='POST'){
          const [,id,action,platform,n]=socialPath,media=createMedia(env);
          if(action==='deliver')return json(await media.deliverPreview(id,platform,Number(n)-1));
          const result=await media.preview(id,Number(n),{reuseOnly:true,platform});
          return result.state==='preview'?new Response(result.png,{headers:{'Content-Type':'image/png','Cache-Control':'private, no-store'}}):json({state:result.state},409);
        }
        if (previewPath && request.method === 'POST') {
          const result = await createMedia(env).preview(previewPath[1], Number(previewPath[2]));
          if (result.state !== 'preview') return json({state: result.state}, 409);
          return new Response(result.png, {headers: {'Content-Type': 'image/png', 'Cache-Control': 'private, no-store'}});
        }
        const mediaPath = path.match(/^\/admin\/media\/([a-f0-9]{32})(?:\/(enqueue|manifest|retry|x-package|test-send|social-pack|social-send|[0-5]))?$/);
        if (mediaPath) {
          const [, id, action] = mediaPath, db = store(env.DB);
          if (action === 'enqueue' && request.method === 'POST') return json({queued: await createMedia(env).enqueue(id)});
          if (action === 'retry' && request.method === 'POST') return json({resumed: await createMedia(env).retry(id)});
          if (action === 'x-package' && request.method === 'POST') return json({prepared: await createMedia(env).prepareX(id)});
          if(action==='test-send'&&request.method==='POST')return json(await createMedia(env).deliverPreview(id));
          if(action==='social-pack'&&request.method==='GET'){
            const kit=await createMedia(env).social(id);
            return kit?json(kit):json({error:'Approval required'},409);
          }
          if(action==='social-send'&&request.method==='POST')return json({prepared:await createMedia(env).sendSocial(id)});
          if (!action && request.method === 'GET') return json(await createMedia(env).status(id));
          if (action === 'manifest' && request.method === 'GET') {
            const row = await db.first('SELECT manifest FROM visual_jobs WHERE story_id=?', id);
            return row?.manifest ? json(JSON.parse(row.manifest)) : json({error: 'Not ready'}, 404);
          }
          if (/^[0-5]$/.test(action || '') && request.method === 'GET') {
            const row = await db.first('SELECT png,file_id,filename FROM visual_assets WHERE story_id=? AND position=?', id, Number(action));
            if (!row) return json({error: 'Not found'}, 404);
            let bytes;
            if (row.png) bytes = new Uint8Array(row.png);
            else if (row.file_id) {
              const target = await telegram(env, network()).download(row.file_id);
              const response = await fetch(target, {redirect: 'manual', signal: AbortSignal.timeout(15_000)});
              if (!response.ok || Number(response.headers.get('content-length') || 0) > 1_900_000) throw new Error('Image unavailable');
              bytes = new Uint8Array(await response.arrayBuffer());
            }
            if (!bytes || bytes.length > 1_900_000) throw new Error('Image unavailable');
            return new Response(bytes, {headers: {'Content-Type': 'image/png', 'Cache-Control': 'private, no-store', 'Content-Disposition': 'attachment; filename="' + row.filename + '"'}});
          }
        }
        if (path === '/admin/telegram-info' && request.method === 'GET') {
          if (!env.TELEGRAM_BOT_TOKEN) return json({configured: false});
          const info = await telegram(env, network()).info();
          return json({configured: true, username: /^[A-Za-z0-9_]{5,32}$/.test(info.username || '') ? info.username : null});
        }
        if (path === '/admin/telegram-connect' && request.method === 'POST') {
          if (!active(env)) return json({error: 'Pipeline paused'}, 409);
          const origin = new URL(env.WORKER_ORIGIN || 'https://invalid.local');
          if (!env.TELEGRAM_BOT_TOKEN || !env.TELEGRAM_CHAT_ID || !env.TELEGRAM_WEBHOOK_SECRET ||
              origin.protocol !== 'https:' || !origin.hostname.endsWith('.workers.dev') ||
              origin.origin !== new URL(request.url).origin || origin.username || origin.password ||
              origin.search || origin.hash || origin.pathname !== '/' ||
              (!/^\d+$/.test(env.TELEGRAM_CHAT_ID) && !/^\d+$/.test(env.TELEGRAM_APPROVER_ID || ''))) {
            return json({error: 'Telegram configuration incomplete'}, 400);
          }
          const connected = await telegram(env, network()).connect(new URL('/telegram/webhook', origin).href);
          return json({connected: connected === true, pendingUpdatesPreserved: true});
        }
      } catch { return json({error: 'Service unavailable'}, 503); }
    }
    return json({error: 'Not found'}, 404);
  },
  async scheduled(event, env, ctx) {
    env=quotaAwareEnv(withVideoExperiments(env));
    if (active(env) && env.DB) {
      await ensureQueryIndexes(env.DB);
      // Fast observation is independent of Render and media work. Redaction
      // drains more often but keeps the same shared hard daily call budget.
      const minute = new Date(event.scheduledTime).getUTCMinutes();
      const trace=(stage,result)=>console.log(JSON.stringify({event:'wazpulse-schedule',at:new Date(event.scheduledTime).toISOString(),stage,state:result?.state||'unknown',...(result?.stage?{phase:result.stage}:{}),...(stage==='fast'?{prices:result.prices?.state,feedAttempts:result.feeds?.reduce((n,f)=>n+(f.attempts||0),0)||0}:{})}));
      // Separate invocation budget: a continuous stream of urgent headlines
      // must not postpone approved video work or completed-file delivery.
      if(event.cron==='*/2 * * * *'){
        if(env.MEDIA_ENABLED==='true')ctx.waitUntil((async()=>{const{motion,video}=await runVideoStages(createMotionVideos(env),createVideos(env));trace('motion-independent',motion);trace('delivery-independent',video);})());
        return;
      }
      if(env.FAST_ENABLED==='true') {
        ctx.waitUntil((async()=>{
          const pulse=await createFast(env).tick();trace('fast',pulse);
          // Sending a new urgent alert takes precedence over background jobs.
          if(pulse.state!=='ok'||pulse.prices?.id||pulse.feeds?.some(f=>f.attempts>0))return;
          const pipeline=createPipeline(env);if(await pipeline.drainInbox(1))return;
          if(minute===1){await createStorage(env).cleanup();return;}
          if(minute%2===1){await pipeline.tick({collect:minute%10===3,inbox:false});return;}
          if(env.MEDIA_ENABLED==='true') {
            const result=await createChannels(env).step();trace('channels',result);
            const{motion,video}=await runVideoStages(createMotionVideos(env),createVideos(env));trace('motion',motion);trace('delivery',video);
            if([result,motion,video].every(item=>['idle','disabled'].includes(item.state)))await createMedia(env).step();
          }
        })());
        return;
      }
      if (minute === 1) ctx.waitUntil(createStorage(env).cleanup());
      else if (env.FAST_ENABLED!=='true'&&minute % 10 === 3) ctx.waitUntil(createPipeline(env).tick());
      else if (env.MEDIA_ENABLED === 'true') ctx.waitUntil((async()=>{
        const result=await createChannels(env).step();
        const{motion,video}=await runVideoStages(createMotionVideos(env),createVideos(env));
        if([result,motion,video].every(item=>['idle','disabled'].includes(item.state)))await createMedia(env).step();
      })());
    }
  }
};
