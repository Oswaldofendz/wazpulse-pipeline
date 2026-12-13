import test from'node:test';import assert from'node:assert/strict';
import{setup,NOW,decodeUpload}from'./helpers.js';import{createMotionVideos,motionPlan}from'../src/motion-videos.js';import{createVideos}from'../src/videos.js';import{socialKitV2}from'../src/social.js';
import{ensureNarrationSchema,createNarration}from'../src/news-narration.js';
import{createPipeline}from'../src/pipeline.js';import{callback}from'./helpers.js';
const parent='b'.repeat(32),MP4=new Uint8Array([0,0,0,32,102,116,121,112,...Array(120).fill(0)]);
async function fixture(continuous=false){
 const s=setup({VIDEO_ENABLED:'true',MEDIA_ENABLED:'true',DAILY_VIDEO_LIMIT:'1'}),st={now:NOW,submits:0,polls:0,renders:0,sends:0,lose:false,failed:false};
 const story={id:parent,title:'Bybit keeps its completed forensic report confidential',snippet:'Preliminary forensic reports date from 2025. More details could help attackers.',source:'Fixture',source_url:'https://example.test/report',published_at:NOW,editorial:{headline:'Bybit mantiene reservado su informe',socialVersion:2,socialSlides:[{title:'Bybit reserva su informe',body:'El informe del ataque está completado.'},{title:'Datos preliminares',body:'El relato público se basa en análisis preliminares.'},{title:'La razón de la reserva',body:'Más detalles podrían ayudar a atacantes.'}]}};
 s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,editorial,message_id,created_at,approved_at) VALUES(?,?,?,?,?,?,100,?,'approved',?,'123',?,?)").run(parent,parent,story.title,story.source,story.source_url,NOW,story.snippet,JSON.stringify(story.editorial),NOW,NOW);
 const kit=socialKitV2(story,{platform:'tiktok'});s.db.native.prepare('INSERT INTO runtime(key,value) VALUES(?,?)').run('channel_social_kit:'+parent+':tiktok',JSON.stringify(kit));
 const fetcher=async(url,o={})=>{if(url.endsWith('/sendVideo')){st.sends++;if(st.lose)throw Error('lost');return Response.json({ok:true,result:{message_id:708,video:{file_id:'motion-file'}}});}if(url.endsWith('/editMessageText'))return Response.json({ok:true,result:{message_id:101}});return s.fetcher(url,o);};
 const images={next:async()=>{for(let i=0;i<kit.slides.length;i++)s.db.native.prepare("INSERT OR IGNORE INTO carousel_images(image_id,parent_id,plan_id,position,state,manifest,image,created_at,updated_at) VALUES(?,?,?,?,'ready','{}','/9j/AAAA',?,?)").run('ref-'+i,parent,'plan',i,NOW,NOW);return{state:'ready',plan:{id:'plan'}};}};
 const motion=createMotionVideos(s.env,{fetcher,now:()=>st.now,images,continuous,connection:async(env,run)=>{st.connections=(st.connections||0)+1;return run(fetcher);},submit:async()=>{st.submits++;return{eventId:'e'.repeat(32)};},poll:async()=>{st.polls++;if(continuous)assert.ok(s.db.native.prepare("SELECT request FROM motion_clips WHERE state='generating'").get()?.request);if(st.pollThrow)throw Error('Read interrupted');return st.failed?{state:'failed',reason:'quota'}:{state:'ready',bytes:MP4};},render:async(env,plan,clips)=>{st.renders++;assert.equal(clips.length,3);assert.equal(plan.voice,null);return{bytes:MP4,width:1080,height:1920,fps:30,duration:12,originalFrames:192};}});
 const videos=createVideos(s.env,{fetcher,now:()=>st.now});return{...s,st,kit,motion,videos,next:async()=>{st.now+=60000;return motion.step();}};
}
test('default video creates real motion scenes with no narration and preserves the parent and human approval',async()=>{
 const s=await fixture();assert.equal((await s.videos.enqueue(parent,'123')).state,'retired-format');assert.equal((await s.motion.enqueue(parent,'wrong')).state,'approval-required');
 const queued=await s.motion.enqueue(parent,'123'),id=queued.id;assert.notEqual(id,parent);assert.equal((await s.motion.enqueue(parent,'123')).id,id);assert.equal(s.state.messages.length,1);
 assert.equal((await s.next()).state,'motion-keyframes-ready');for(let i=0;i<3;i++){assert.equal((await s.next()).state,'motion-submitted');assert.equal((await s.next()).state,'motion-clip-ready');}
 assert.equal((await s.next()).state,'motion-clips-ready');assert.equal((await s.next()).state,'motion-rendered');assert.equal(s.st.submits,3);assert.equal(s.st.renders,1);
 assert.equal((await s.videos.step()).state,'video-review');assert.equal(s.st.sends,1);const row=s.db.native.prepare('SELECT * FROM video_jobs WHERE story_id=?').get(id);assert.equal(row.approved_at,null);assert.equal(row.delivery,'sent');assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM motion_clip_chunks').get().n,0);
 assert.equal(s.db.native.prepare('SELECT state FROM stories WHERE id=?').get(parent).state,'approved');assert.equal((await s.next()).state,'idle');
});
test('waiting narration gets a turn despite a newer job with a higher normal clip priority',async()=>{
 const s=await fixture(),first=await s.motion.enqueue(parent);await s.next();
 const aged='a'.repeat(32),row=s.db.native.prepare('SELECT kit,plan FROM video_jobs WHERE story_id=?').get(first.id),plan={...JSON.parse(row.plan),voice:'aquila'};
 s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) SELECT ?,?,title,source,source_url,published_at,priority,snippet,'approved',? FROM stories WHERE id=?").run(aged,aged,NOW-600000,parent);
 s.db.native.prepare("INSERT INTO video_jobs(story_id,state,delivery,kit,plan,created_at,updated_at) VALUES(?,'motion-narration','sent',?,?,?,?)").run(aged,row.kit,JSON.stringify(plan),NOW-600000,NOW-600000);
 s.db.native.prepare('INSERT INTO motion_sources(story_id,parent_id) VALUES(?,?)').run(aged,parent);
 const seen=[],motion=createMotionVideos(s.env,{now:()=>s.st.now,fetcher:s.fetcher,narration:{next:async id=>{seen.push(id);return{state:'script-ready'};}}});
 assert.equal((await motion.step()).stage,'script-ready');assert.deepEqual(seen,[aged]);assert.equal(s.st.submits,0);
 assert.equal(s.db.native.prepare('SELECT updated_at FROM video_jobs WHERE story_id=?').get(aged).updated_at,s.st.now);
});

test('completed clips alternate with aged work while provider leases still prevent a new voice attempt',async()=>{
 const s=await fixture(),old=await s.motion.enqueue(parent);await ensureNarrationSchema(s.env.DB);const fresh='f'.repeat(32),row=s.db.native.prepare('SELECT kit,plan FROM video_jobs WHERE story_id=?').get(old.id),plan={...JSON.parse(row.plan),voice:'native-es-es'};
 s.db.native.prepare('UPDATE video_jobs SET updated_at=? WHERE story_id=?').run(NOW-600000,old.id);
 s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) SELECT ?,?,title,source,source_url,published_at,priority,snippet,'approved',? FROM stories WHERE id=?").run(fresh,fresh,NOW,parent);
 s.db.native.prepare("INSERT INTO video_jobs(story_id,state,delivery,kit,plan,created_at,updated_at) VALUES(?,'motion-narration','sent',?,?,?,?)").run(fresh,row.kit,JSON.stringify(plan),NOW,NOW);s.db.native.prepare('INSERT INTO motion_sources(story_id,parent_id) VALUES(?,?)').run(fresh,parent);
 s.db.native.prepare("INSERT INTO news_narration(story_id,state,script,updated_at) VALUES(?,'voice','{}',?)").run(fresh,NOW);for(let i=0;i<plan.scenes.length;i++)s.db.native.prepare("INSERT INTO motion_clips(story_id,position,state,updated_at) VALUES(?,?,'ready',?)").run(fresh,i,NOW);
 const voiced=[];let ordinary=0;const controller=createMotionVideos(s.env,{now:()=>s.st.now,fetcher:s.fetcher,narration:{next:async id=>{voiced.push(id);return{state:'script-ready'};}},images:{next:async()=>{ordinary++;return{state:'preparing-images'};}}});
 await controller.step();assert.deepEqual(voiced,[fresh]);assert.equal(ordinary,0);await controller.step();assert.equal(ordinary,1);assert.equal(voiced.length,1);
 s.db.native.prepare('UPDATE video_jobs SET lease_until=? WHERE story_id=?').run(NOW+60000,fresh);await controller.step();assert.equal(voiced.length,1);assert.equal(ordinary,1);assert.ok(s.db.native.prepare('SELECT lease_until FROM video_jobs WHERE story_id=?').get(old.id).lease_until>NOW);
 s.st.now=NOW+60001;await controller.step();assert.deepEqual(voiced,[fresh,fresh]);assert.equal(s.st.submits,0);
});

test('pressing create video again answers with its actual stage and cannot create another job or spam repeated notices',async()=>{
 const s=await fixture(),answers=[],messages=[];await s.motion.enqueue(parent,'123');
 const fetcher=async(url,o={})=>{if(url.endsWith('/answerCallbackQuery'))answers.push(JSON.parse(o.body).text);if(url.endsWith('/sendMessage'))messages.push(JSON.parse(o.body));return s.fetcher(url,o);};
 const p=createPipeline(s.env,{fetcher,now:()=>s.st.now}),update=callback({id:parent,message_id:123},{data:'vid:'+parent});await p.handleUpdate(update);await p.handleUpdate({...update,update_id:51});
 assert.match(answers[0],/ya está en cola/);assert.match(answers[0],/referencia/);assert.equal(messages.length,1);assert.equal(messages[0].reply_parameters.message_id,123);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM video_jobs').get().n,1);assert.equal(s.st.submits,0);
});

test('the corrected D1 image lookup can resume a blocked video from its references without resetting voice or provider budgets',async()=>{
 const s=await fixture(),{id}=await s.motion.enqueue(parent,'123');await ensureNarrationSchema(s.env.DB);
 s.db.native.prepare("INSERT INTO news_narration(story_id,state,mp3,updated_at) VALUES(?,'ready',?,?)").run(id,new Uint8Array([1,2,3]),NOW);
 s.db.native.prepare("UPDATE video_jobs SET state='blocked',error='motion-preparation:D1_ERROR: LIKE or GLOB pattern too complex: SQLITE_ERROR' WHERE story_id=?").run(id);
 const result=await s.motion.enqueue(parent,'123');assert.equal(result.state,'motion-images');assert.equal(result.resumed,true);assert.deepEqual([...s.db.native.prepare('SELECT mp3 FROM news_narration WHERE story_id=?').get(id).mp3],[1,2,3]);assert.equal(s.st.submits,0);
 s.db.native.prepare("UPDATE video_jobs SET state='blocked',delivery='uncertain' WHERE story_id=?").run(id);assert.equal((await s.motion.retry(id)).state,'not-recoverable');
});

test('simultaneous repeated video requests claim a single status notice',async()=>{
 const s=await fixture();await s.motion.enqueue(parent,'123');let notices=0;
 const fetcher=async(url,o={})=>{if(url.endsWith('/sendMessage'))notices++;return s.fetcher(url,o);},p=createPipeline(s.env,{fetcher,now:()=>s.st.now}),update=callback({id:parent,message_id:123},{data:'vid:'+parent});
 await Promise.all([p.handleUpdate(update),p.handleUpdate({...update,update_id:51})]);assert.equal(notices,1);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM video_jobs').get().n,1);
});

test('a rejected video request leaves a durable explanation and a private source diagnostic',async()=>{
 const s=await fixture(),messages=[],kit={...s.kit,quality:{ready:false,issues:['mobile-copy-needs-edit']}};
 s.db.native.prepare('UPDATE runtime SET value=? WHERE key=?').run(JSON.stringify(kit),'channel_social_kit:'+parent+':tiktok');
 const fetcher=async(url,o={})=>{if(url.endsWith('/sendMessage'))messages.push(JSON.parse(o.body));return s.fetcher(url,o);},p=createPipeline(s.env,{fetcher,now:()=>s.st.now}),update=callback({id:parent,message_id:123},{data:'vid:'+parent});
 await p.handleUpdate(update);await p.handleUpdate({...update,update_id:51});
 assert.equal(messages.length,1);assert.match(messages[0].text,/necesita más datos/);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM video_jobs').get().n,0);
 assert.equal(JSON.parse(s.db.native.prepare('SELECT value FROM runtime WHERE key=?').get('video_request:'+parent).value).state,'source-detail-required');
 await s.db.prepare('INSERT INTO inbox(update_id,payload,created_at) VALUES(?,?,?)').bind(update.update_id,JSON.stringify(update),NOW).run();
 const result=await s.motion.status();assert.equal(result.requests[0].parentId,parent);assert.equal(result.requests[0].reason,'motion-source-detail');assert.equal(result.requests[0].carouselQuality.ready,false);assert.ok(result.requests[0].sourceExtract.includes('Preliminary'));
 assert.equal(s.st.submits,0);
});

test('the creator video queues from raw news evidence without requiring a ready carousel',async()=>{
 const s=await fixture();s.env.VIDEO_NARRATION_ENABLED='true';s.env.VIDEO_CREATOR_ENABLED='true';
 const title='Bitcoin bounces above $61,000 after worst month since 2022 as ETF outflows hit ninth day',snippet='Bitcoin (BTC) advanced 2.6% since midnight UTC, rebounding from an overnight low near $57,800 as leverage returns and stocks barely move.';
 s.db.native.prepare('UPDATE stories SET title=?,snippet=?,editorial=? WHERE id=?').run(title,snippet,JSON.stringify({headline:'Bitcoin rebota sobre los 61.000 dólares',tweet:'Bitcoin rebota sobre los 61.000 dólares.'}),parent);
 s.db.native.prepare('UPDATE runtime SET value=? WHERE key=?').run(JSON.stringify({...s.kit,quality:{ready:false,issues:['insufficient-distinct-facts','mobile-copy-needs-edit']},slides:[{title,body:''}]}),'channel_social_kit:'+parent+':tiktok');
 const result=await s.motion.enqueue(parent,'123');assert.equal(result.state,'motion-narration');assert.equal(result.scenes,3);
 const job=s.db.native.prepare('SELECT kit,plan FROM video_jobs WHERE story_id=?').get(result.id);assert.equal(JSON.parse(job.kit).videoEvidence.basis,'original-headline-and-excerpt');assert.equal(JSON.parse(job.plan).title,'Bitcoin rebota sobre los 61.000 dólares');assert.equal(s.st.submits,0);
 assert.equal((await s.motion.enqueue(parent,'123')).id,result.id);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM video_jobs').get().n,1);
});

test('repairing confirmed subtitle validation resumes the waiting job and preserves its recorded voice',async()=>{
 const s=await fixture(),{id}=await s.motion.enqueue(parent);await ensureNarrationSchema(s.env.DB);
 const script={beats:[{voice:'Bybit tiene listo el informe.'},{voice:'Los datos públicos son preliminares.'},{voice:'Revelar detalles podría ayudar a atacantes.'}]};script.text=script.beats.map(b=>b.voice).join(' ');const audio=new Uint8Array([73,68,51,...Array(120).fill(0)]);
 s.db.native.prepare("INSERT INTO news_narration(story_id,state,script,mp3,error,updated_at) VALUES(?,'align-wait',?,?,'alignment-time',?)").run(id,JSON.stringify(script),audio,NOW);
 s.db.native.prepare("UPDATE video_jobs SET state='motion-narration',error='alignment-time',lease_until=? WHERE story_id=?").run(NOW+86400000,id);
 let voices=0;const narrator=createNarration(s.env,{now:()=>NOW,speak:async()=>{voices++;throw Error('must preserve voice');},transcribe:async()=>({results:{channels:[{alternatives:[{words:script.text.split(' ').map((word,i)=>({word,start:.2+i*.3,end:.45+i*.3}))}]}]}})});
 assert.equal((await narrator.editScript(id,{action:'align'})).state,'alignment-ready');assert.equal(voices,0);const job=s.db.native.prepare('SELECT error,lease_until FROM video_jobs WHERE story_id=?').get(id);assert.equal(job.error,null);assert.equal(job.lease_until,0);assert.deepEqual([...s.db.native.prepare('SELECT mp3 FROM news_narration WHERE story_id=?').get(id).mp3],[...audio]);
});

test('a rejected script yields its turn so one faulty news item cannot consume every other job slot',async()=>{
 const s=await fixture(),second='c'.repeat(32),calls=[];s.env.VIDEO_NARRATION_ENABLED='true';s.env.VIDEO_CREATOR_ENABLED='true';
 s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,editorial,message_id,created_at,approved_at) SELECT ?,?,title,source,source_url,published_at,priority,snippet,state,editorial,message_id,created_at,approved_at FROM stories WHERE id=?").run(second,second,parent);
 s.db.native.prepare('INSERT INTO runtime(key,value) VALUES(?,?)').run('channel_social_kit:'+second+':tiktok',JSON.stringify(s.kit));
 let firstId;const controller=createMotionVideos(s.env,{fetcher:s.fetcher,now:()=>s.st.now,narration:{next:async id=>{calls.push(id);return id===firstId?{state:'script-retry',reason:'script-length'}:{state:'script-ready'};}}});
 firstId=(await controller.enqueue(parent)).id;s.st.now++;const nextId=(await controller.enqueue(second)).id;
 assert.equal((await controller.step()).stage,'script-retry');assert.equal((await controller.step()).stage,'script-ready');assert.deepEqual(calls,[firstId,nextId]);assert.equal(s.st.submits,0);
});
test('a failed motion clip preserves previous clips and does not consume more GPU quota through resubmission',async()=>{
 const s=await fixture(),{id}=await s.motion.enqueue(parent);await s.next();await s.next();await s.next();s.st.failed=true;await s.next();assert.equal((await s.next()).state,'motion-provider-unavailable');
 assert.equal((await s.next()).state,'idle');assert.equal(s.st.submits,2);assert.equal(s.db.native.prepare("SELECT COUNT(*) AS n FROM motion_clips WHERE story_id=? AND state='ready'").get(id).n,1);
 s.st.now+=86400000;s.st.failed=false;assert.equal((await s.next()).state,'motion-submitted');assert.equal(s.st.submits,3);
});
test('ambiguous final delivery retains the generated motion footage and does not send another MP4',async()=>{
 const s=await fixture();await s.motion.enqueue(parent);for(let i=0;i<9;i++)await s.next();s.st.lose=true;assert.equal((await s.videos.step()).state,'blocked');assert.equal((await s.videos.step()).state,'idle');assert.equal(s.st.sends,1);assert.ok(s.db.native.prepare('SELECT COUNT(*) AS n FROM motion_clip_chunks').get().n>0);
});
test('motion plan uses specific source captions and refuses hashtag-only filler',async()=>{const s=await fixture(),plan=motionPlan(s.kit);assert.equal(plan.mode,'generative-motion');assert.equal(plan.voice,null);assert.equal(plan.scenes.length,3);assert.throws(()=>motionPlan({...s.kit,slides:[{title:'#viral',body:''},s.kit.slides[1]]}));});
test('one continuous connection completes a clip while persisting its request before waiting for the GPU',async()=>{const s=await fixture(true),{id}=await s.motion.enqueue(parent);await s.next();assert.equal((await s.next()).state,'motion-clip-ready');assert.equal(s.st.connections,1);assert.equal(s.st.submits,1);assert.equal(s.st.polls,1);assert.equal(s.db.native.prepare('SELECT state FROM motion_clips WHERE story_id=? AND position=0').get(id).state,'ready');});
test('interrupted polling resumes the existing GPU request without restarting generation',async()=>{const s=await fixture(true);await s.motion.enqueue(parent);await s.next();s.st.pollThrow=true;assert.equal((await s.next()).state,'motion-poll-deferred');assert.equal(s.st.submits,1);s.st.pollThrow=false;assert.equal((await s.next()).state,'motion-clip-ready');assert.equal(s.st.submits,1);});
test('a stale running clip does not block another distinct news scene from progressing',async()=>{const s=await fixture();await s.motion.enqueue(parent);await s.next();await s.next();s.st.now+=180000;const result=await s.next();assert.equal(result.state,'motion-submitted');assert.equal(result.position,1);assert.equal(s.st.submits,2);});
test('an operator can prepare a short edition from two completed clips without changing final approval or losing source context',async()=>{
 const s=await fixture(),{id}=await s.motion.enqueue(parent);await s.next();assert.equal((await s.motion.compact(id)).state,'two-complete-clips-required');s.db.native.prepare("UPDATE motion_clips SET state='ready' WHERE story_id=? AND position IN (1,2)").run(id);
 assert.equal((await s.motion.compact(id)).scenes,2);const row=s.db.native.prepare('SELECT * FROM video_jobs WHERE story_id=?').get(id),plan=JSON.parse(row.plan);assert.equal(row.approved_at,null);assert.equal(plan.scenes.length,2);assert.equal(plan.scenes[0].title,plan.title);assert.deepEqual(plan.scenes.map(x=>x.clipPosition),[1,2]);assert.equal(plan.source.url,'https://example.test/report');assert.equal((await s.motion.compact(id)).state,'not-recoverable');
});
test('operator recovery after a confirmed missing-file error is bounded and cannot bypass quota or uncertain delivery',async()=>{
 const s=await fixture(),{id}=await s.motion.enqueue(parent);await s.next();await s.next();
 s.db.native.prepare("UPDATE video_jobs SET state='motion-wait' WHERE story_id=?").run(id);s.db.native.prepare("UPDATE motion_clips SET state='failed',request=NULL,error='GPU quota exceeded' WHERE story_id=? AND position=0").run(id);
 assert.equal((await s.motion.retry(id)).state,'not-recoverable');s.db.native.prepare("UPDATE motion_clips SET error='404: Not Found' WHERE story_id=? AND position=0").run(id);
 assert.equal((await s.motion.retry(id)).state,'motion-clips');s.db.native.prepare("UPDATE video_jobs SET state='motion-wait' WHERE story_id=?").run(id);s.db.native.prepare("UPDATE motion_clips SET state='failed',error='404: Not Found' WHERE story_id=? AND position=0").run(id);assert.equal((await s.motion.retry(id)).state,'not-recoverable');
 s.db.native.prepare("UPDATE video_jobs SET state='blocked',delivery='uncertain' WHERE story_id=?").run(id);assert.equal((await s.motion.retry(id)).state,'not-recoverable');
});

test('narrated revision reuses real footage, caches speech and creates a separate unapproved edition',async()=>{
 const s=await fixture(),old=await s.motion.enqueue(parent);s.db.native.prepare("UPDATE video_jobs SET state='review' WHERE story_id=?").run(old.id);s.env.VIDEO_NARRATION_ENABLED='true';let renders=0,narratedCalls=0;
 const motion=createMotionVideos(s.env,{fetcher:s.fetcher,now:()=>s.st.now,narration:{next:async()=>{narratedCalls++;return{state:'ready',audio:'cached-speech',script:{},timing:{}};}},render:async(env,plan,clips,spoken)=>{renders++;assert.equal(plan.voice,'aquila');assert.equal(clips.length,3);assert.equal(spoken.audio,'cached-speech');return{bytes:MP4,duration:12,width:1080,height:1920,fps:30,originalFrames:192,audioCodec:'aac'};}});
 const revision=await motion.narratedEdition(old.id);assert.notEqual(revision.id,old.id);assert.equal((await motion.narratedEdition(old.id)).id,revision.id);
 assert.equal((await motion.importClip(old.id,0,MP4)).state,'invalid-import');for(let i=0;i<3;i++)await motion.importClip(revision.id,i,MP4);
 assert.equal((await motion.importClip(revision.id,0,MP4)).state,'invalid-import');assert.equal((await motion.step()).state,'motion-narration-ready');s.st.now+=60000;assert.equal((await motion.step()).state,'motion-rendered');
 const row=s.db.native.prepare('SELECT approved_at,state FROM video_jobs WHERE story_id=?').get(revision.id);assert.equal(row.approved_at,null);assert.equal(row.state,'ready');assert.equal(s.st.submits,0);assert.equal(renders,1);assert.equal(narratedCalls,2);assert.equal(JSON.parse(s.db.native.prepare('SELECT plan FROM video_jobs WHERE story_id=?').get(old.id).plan).voice,null);
});

test('operator voice revisions preserve reviewed scenes and delivered editions and use the enabled voice policy',async()=>{
 const s=await fixture(),old=await s.motion.enqueue(parent),original=JSON.parse(s.db.native.prepare('SELECT plan FROM video_jobs WHERE story_id=?').get(old.id).plan);
 const previous={...original,version:'news-motion-v10',edit:'creator-v1',voice:'native-es-es',voiceDelivery:{version:'news-upbeat-v1',tempo:1.07},minSeconds:24/1.07,targetSeconds:42.5/1.07};
 s.db.native.prepare('UPDATE stories SET snippet=? WHERE id=?').run('The reviewed video has the complete source article, not only the original RSS excerpt.',old.id);
 s.db.native.prepare("UPDATE video_jobs SET plan=?,state='review',message_id='delivered' WHERE story_id=?").run(JSON.stringify(previous),old.id);
 Object.assign(s.env,{VIDEO_NARRATION_ENABLED:'true',VIDEO_CREATOR_ENABLED:'true',EDGE_VOICE_ENABLED:'true',EDGE_VOICE_CLOUD_VERIFIED:'true'});
 const controller=createMotionVideos(s.env,{now:()=>s.st.now,fetcher:s.fetcher}),edition=await controller.narratedEdition(old.id),saved=s.db.native.prepare('SELECT * FROM video_jobs WHERE story_id=?').get(edition.id),plan=JSON.parse(saved.plan);
 assert.equal(edition.state,'motion-importing');assert.equal(plan.voice,'edge-jorge-es-mx');assert.equal(plan.voiceDelivery.tempo,1.25);assert.equal(plan.version,'news-motion-v10');assert.ok(Math.abs(plan.minSeconds-24/1.25)<1e-8);assert.ok(Math.abs(plan.targetSeconds-42.5/1.25)<1e-8);assert.equal(saved.approved_at,null);assert.equal(saved.message_id,null);
 assert.deepEqual(plan.scenes,previous.scenes.map((shot,i)=>({...shot,clipPosition:i})));assert.equal(plan.reusedFrom,old.id);assert.equal((await controller.narratedEdition(old.id)).id,edition.id);assert.equal(s.st.submits,0);
 assert.deepEqual(JSON.parse(s.db.native.prepare('SELECT plan FROM video_jobs WHERE story_id=?').get(old.id).plan),previous);
 assert.equal(s.db.native.prepare('SELECT snippet FROM stories WHERE id=?').get(edition.id).snippet,s.db.native.prepare('SELECT snippet FROM stories WHERE id=?').get(old.id).snippet);
 assert.equal((await controller.narratedEdition(edition.id)).state,'source-review-required');s.db.native.prepare("UPDATE video_jobs SET state='review' WHERE story_id=?").run(edition.id);assert.equal((await controller.narratedEdition(edition.id)).state,'not-recoverable');
});

test('a pause-only revision gets its own deduplicated edition without altering the delivered video',async()=>{
 const s=await fixture(),old=await s.motion.enqueue(parent),original=JSON.parse(s.db.native.prepare('SELECT plan FROM video_jobs WHERE story_id=?').get(old.id).plan),previous={...original,version:'news-motion-v10',edit:'creator-v1',voice:'edge-jorge-es-mx',voiceDelivery:{version:'news-reference-v1',targetWpm:195,minTempo:.9,maxTempo:1.25},visualPace:'news-visual-v2'};
 s.db.native.prepare("UPDATE video_jobs SET plan=?,state='review',message_id='delivered' WHERE story_id=?").run(JSON.stringify(previous),old.id);
 Object.assign(s.env,{VIDEO_NARRATION_ENABLED:'true',VIDEO_CREATOR_ENABLED:'true',EDGE_VOICE_ENABLED:'true',EDGE_VOICE_CLOUD_VERIFIED:'true',VIDEO_REFERENCE_DELIVERY_ENABLED:'true'});
 const controller=createMotionVideos(s.env,{now:()=>s.st.now,fetcher:s.fetcher}),edition=await controller.narratedEdition(old.id);assert.equal(edition.state,'motion-importing');assert.equal((await controller.narratedEdition(old.id)).id,edition.id);
 const saved=JSON.parse(s.db.native.prepare('SELECT plan FROM video_jobs WHERE story_id=?').get(edition.id).plan);assert.equal(saved.speechPauses,'news-pauses-v2');assert.equal(saved.voice,previous.voice);assert.deepEqual(saved.voiceDelivery,previous.voiceDelivery);assert.equal(s.st.submits,0);
 assert.deepEqual(JSON.parse(s.db.native.prepare('SELECT plan FROM video_jobs WHERE story_id=?').get(old.id).plan),previous);
});

test('a continuous Jorge edition upgrades a legacy layout but preserves source, footage and prior review',async()=>{
 const s=await fixture(),old=await s.motion.enqueue(parent),original=JSON.parse(s.db.native.prepare('SELECT plan FROM video_jobs WHERE story_id=?').get(old.id).plan),previous={...original,version:'news-motion-v5',edit:'creator-v1',voice:'qwen-natural-es',presentation:'full-frame-news-v2',minSeconds:24,targetSeconds:40};
 s.db.native.prepare("UPDATE video_jobs SET plan=?,state='review',message_id='delivered' WHERE story_id=?").run(JSON.stringify(previous),old.id);
 Object.assign(s.env,{VIDEO_NARRATION_ENABLED:'true',VIDEO_CREATOR_ENABLED:'true',EDGE_VOICE_ENABLED:'true',EDGE_VOICE_CLOUD_VERIFIED:'true',EDGE_VOICE_SPEAKER:'edge-jorge-flow-es-mx',VIDEO_REFERENCE_DELIVERY_ENABLED:'true'});
 const c=createMotionVideos(s.env,{now:()=>s.st.now,fetcher:s.fetcher}),edition=await c.narratedEdition(old.id),saved=s.db.native.prepare('SELECT * FROM video_jobs WHERE story_id=?').get(edition.id),p=JSON.parse(saved.plan);
 assert.equal(p.version,'news-motion-v10');assert.equal(p.presentation,'editorial-story-reel-v1');assert.equal(p.voice,'edge-jorge-flow-es-mx');assert.equal(p.voiceDelivery.tempo,1);assert.equal(p.speechPauses,'news-flow-v3');assert.ok(Math.abs(p.minSeconds-20)<1e-8);
 assert.deepEqual(p.scenes,previous.scenes.map((shot,i)=>({...shot,clipPosition:i})));assert.deepEqual(p.evidenceScenes,previous.scenes);assert.deepEqual(p.source,previous.source);assert.equal(saved.message_id,null);assert.equal(saved.approved_at,null);assert.equal((await c.narratedEdition(old.id)).id,edition.id);assert.equal(s.st.submits,0);
 assert.deepEqual(JSON.parse(s.db.native.prepare('SELECT plan FROM video_jobs WHERE story_id=?').get(old.id).plan),previous);
});

test('creator jobs validate and prepare their expressive narration before spending quota on images or clips',async()=>{
 const s=await fixture(),order=[];await ensureNarrationSchema(s.env.DB);s.env.VIDEO_CREATOR_ENABLED='true';s.env.VIDEO_NARRATION_ENABLED='true';let spoken=0;
 const controller=createMotionVideos(s.env,{fetcher:s.fetcher,now:()=>s.st.now,narration:{next:async()=>{order.push('voice');return ++spoken===1?{state:'wait',reason:'pending',until:s.st.now+60000}:{state:'ready',script:{beats:[{voice:'Bybit mantiene reservado su informe forense completado sobre el ataque.',headline:'Bybit reserva su informe',evidenceIds:['source.t0']},{voice:'Los primeros informes forenses del caso datan del año 2025.',headline:'Los informes iniciales',evidenceIds:['source.e0']},{voice:'Según la fuente, revelar más detalles podría ayudar a los atacantes.',headline:'El motivo de la reserva',evidenceIds:['source.e1']},{voice:'Es una investigación sobre el ataque anterior, no un anuncio de otro hackeo.',headline:'Una investigación del ataque',evidenceIds:['source.t0']}]},audio:'cached',timing:{}};}},images:{next:async()=>{order.push('images');return{state:'preparing-images'};}},submit:async()=>{throw Error('GPU must not start before narration');}});
 const queued=await controller.enqueue(parent);assert.equal(queued.state,'motion-narration');await controller.step();assert.deepEqual(order,['voice']);s.st.now+=60001;const ready=await controller.step();assert.equal(ready.state,'motion-narration-ready',s.db.native.prepare('SELECT error FROM video_jobs WHERE story_id=?').get(queued.id)?.error);assert.equal((await controller.step()).state,'motion-keyframes-ready');assert.deepEqual(order,['voice','voice']);
});

test('retired local ceilings resume unfinished jobs without touching provider waits, delivered work or counters',async()=>{
 const s=await fixture();s.env.VIDEO_NARRATION_ENABLED='true';let calls=0;
 await ensureNarrationSchema(s.env.DB);s.db.native.prepare('INSERT INTO narration_budget(day,scripts,voice_calls,characters,alignments) VALUES(?,9,8,4000,8)').run(new Date(NOW).toISOString().slice(0,10));
 const controller=createMotionVideos(s.env,{fetcher:s.fetcher,now:()=>s.st.now,narration:{next:async()=>{calls++;return{state:'script-ready'};}}}),{id}=await controller.enqueue(parent);
 s.db.native.prepare('INSERT INTO motion_budget(day,used) VALUES(?,8)').run(new Date(NOW).toISOString().slice(0,10));
 for(const error of ['script-budget','voice-budget','alignment-budget','motion-daily-cap']){s.db.native.prepare("UPDATE video_jobs SET state='motion-narration',error=?,lease_until=? WHERE story_id=?").run(error,NOW+86400000,id);assert.equal((await controller.step()).stage,'script-ready');}
 assert.equal(calls,4);assert.equal(s.db.native.prepare('SELECT used FROM motion_budget').get().used,8);
 s.db.native.prepare("UPDATE video_jobs SET error='shared-gpu-quota',lease_until=? WHERE story_id=?").run(NOW+86400000,id);await controller.step();assert.equal(calls,4);
 s.db.native.prepare("UPDATE video_jobs SET error='motion-daily-cap',message_id='delivered',lease_until=? WHERE story_id=?").run(NOW+86400000,id);await controller.step();assert.equal(calls,4);assert.equal(s.db.native.prepare('SELECT lease_until FROM video_jobs').get().lease_until,NOW+86400000);
});

test('three consecutive approved requests can progress on the same UTC day with more than two counted starts',async()=>{
 const s=await fixture();let renders=0;const controller=createMotionVideos(s.env,{fetcher:s.fetcher,now:()=>s.st.now,continuous:false,images:{next:async input=>{for(let i=0;i<3;i++)s.db.native.prepare("INSERT OR IGNORE INTO carousel_images(image_id,parent_id,plan_id,position,state,manifest,image,created_at,updated_at) VALUES(?,?,?,?,'ready','{}','/9j/AAAA',?,?)").run(input.id+'-'+i,input.id,'plan',i,NOW,NOW);return{state:'ready',plan:{id:'plan'}};}},submit:async()=>({eventId:'e'.repeat(32)}),poll:async()=>({state:'ready',bytes:MP4}),render:async()=>{renders++;return{bytes:MP4,width:1080,height:1920,fps:30,duration:12,originalFrames:192};}});
 for(const p of [parent,'a'.repeat(32),'c'.repeat(32)]){
  if(p!==parent){s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,editorial,message_id,created_at,approved_at) SELECT ?,?,title,source,source_url,published_at,priority,snippet,state,editorial,message_id,created_at,approved_at FROM stories WHERE id=?").run(p,p,parent);s.db.native.prepare('INSERT INTO runtime(key,value) VALUES(?,?)').run('channel_social_kit:'+p+':tiktok',JSON.stringify(s.kit));}
  const {id}=await controller.enqueue(p);for(let i=0;i<9;i++){s.st.now+=60000;await controller.step();}assert.equal(s.db.native.prepare('SELECT state FROM video_jobs WHERE story_id=?').get(id).state,'ready');
 }
 assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM video_jobs').get().n,3);assert.equal(renders,3);assert.equal(s.db.native.prepare('SELECT used FROM motion_budget').get().used,3);
});

test('the bounded-RPC repair reuses completed clips once and never resets the daily count or touches delivered files',async()=>{
 const s=await fixture(),{id}=await s.motion.enqueue(parent);for(let n=0;n<7;n++)await s.next();
 const failure='motion-preparation:D1_ERROR: Serialized RPC arguments or return values are limited to 32MiB, but the size of this value was: 41469202 bytes.';
 s.db.native.prepare("UPDATE video_jobs SET state='blocked',error=?,attempts=2 WHERE story_id=?").run(failure,id);s.db.native.prepare('UPDATE motion_budget SET used=9').run();
 assert.deepEqual(await s.motion.retry(id),{state:'motion-encoding',recovered:'bounded-video-persistence'});assert.equal(s.db.native.prepare('SELECT used FROM motion_budget').get().used,9);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM motion_clip_chunks').get().n,3);
 s.db.native.prepare("UPDATE video_jobs SET state='blocked',error=? WHERE story_id=?").run(failure,id);assert.equal((await s.motion.retry(id)).state,'not-recoverable');
 s.db.native.prepare("UPDATE video_jobs SET message_id='delivered' WHERE story_id=?").run(id);assert.equal((await s.motion.retry(id)).state,'not-recoverable');
});

test('after midnight a stale local cap is released against the new counters without erasing yesterday usage',async()=>{
 const s=await fixture();s.env.VIDEO_CREATOR_ENABLED='true';s.env.VIDEO_NARRATION_ENABLED='true';let calls=0;
 const controller=createMotionVideos(s.env,{fetcher:s.fetcher,now:()=>s.st.now,narration:{next:async()=>{calls++;return{state:'script-ready'};}},images:{next:async()=>{throw Error('No images before voice');}}}),{id}=await controller.enqueue(parent);
 await ensureNarrationSchema(s.env.DB);const day=new Date(NOW).toISOString().slice(0,10);s.db.native.prepare('INSERT INTO narration_budget(day,scripts) VALUES(?,6)').run(day);
 s.db.native.prepare("UPDATE video_jobs SET error='script-budget',lease_until=? WHERE story_id=?").run(NOW+86400000,id);
 s.st.now=Math.floor(NOW/86400000)*86400000+86400000+60000;
 assert.equal((await controller.step()).state,'motion-narration');assert.equal(calls,1);assert.equal(s.db.native.prepare('SELECT scripts FROM narration_budget WHERE day=?').get(day).scripts,6);assert.equal(s.db.native.prepare('SELECT lease_until FROM video_jobs WHERE story_id=?').get(id).lease_until,0);assert.equal(s.st.submits,0);
});

test('a configured independent cloud resumes a clip when HF GPU quota is exhausted, without another Wan request',async()=>{
 const s=await fixture();Object.assign(s.env,{MODELSCOPE_ENABLED:'true',MODELSCOPE_FREE_VERIFIED:'true',MODELSCOPE_TOKEN:'private-ms-fixture',MODELSCOPE_VIDEO_MODEL:'Wan-AI/Wan2.2-T2V-A14B'});
 const original=s.fetcher;let posts=0;const asset='https://modelscope.oss-cn-beijing.aliyuncs.com/aigc/test.mp4';s.fetcher=async(u,o={})=>{if(u.startsWith('https://api-inference.modelscope.ai')){if(o.method==='POST'){posts++;return Response.json({task_id:'independent-task-1234'});}return Response.json({task_status:'SUCCEED',outputs:{url:asset}});}if(u===asset)return new Response(MP4);return original(u,o);};
 const {id}=await s.motion.enqueue(parent);await s.next();s.db.native.prepare('INSERT INTO runtime(key,value) VALUES(?,?)').run('hf_space_circuit:anonymous',JSON.stringify({until:NOW+86400000,reason:'shared-gpu-quota'}));
 const service=createMotionVideos(s.env,{fetcher:s.fetcher,now:()=>s.st.now,continuous:false});const next=async()=>{s.st.now+=60000;return service.step();};assert.equal((await next()).provider,'modelscope');const done=await next();assert.equal(done.state,'motion-clip-ready');assert.equal(done.provider,'modelscope');assert.equal(posts,1);assert.equal(s.st.submits,0);assert.equal(s.db.native.prepare("SELECT COUNT(*) AS n FROM motion_clips WHERE state='ready'").get().n,1);
});
