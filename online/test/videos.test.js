import test from 'node:test';
import assert from 'node:assert/strict';
import {setup,NOW,decodeUpload} from './helpers.js';
import {createVideos,validMp4} from '../src/videos.js';
import {socialKitV2} from '../src/social.js';
import {videoPlan} from '../src/video-plan.js';
import {minimalUpdate} from '../src/domain.js';
import worker from '../src/worker.js';
const id='f'.repeat(32),JPEG='/9j/'+'A'.repeat(160),MP3=new Uint8Array([73,68,51,...new Array(120).fill(0)]);
const MP4=new Uint8Array([0,0,0,32,102,116,121,112,...new Array(120).fill(0)]);
async function fixture(){
  const s=setup({VIDEO_ENABLED:'true',VIDEO_SLIDESHOW_ENABLED:'true',MEDIA_ENABLED:'true',DAILY_VIDEO_LIMIT:'2'}),state={now:NOW,voices:0,renders:0,uploads:[],captions:[],lose:false,rate:false};state.messages=s.state.messages;
  const story={id,title:'Bybit will keep its completed hack report confidential',snippet:'The public account relies on preliminary forensic reports. More details could help attackers.',source:'Fixture',source_url:'https://example.test/source',published_at:NOW,editorial:{headline:'Bybit mantiene reservado su informe',socialVersion:2,socialSlides:[{title:'Bybit mantiene reservado su informe',body:'La fuente explica la decisión sobre el informe del ataque.'},{title:'Información preliminar',body:'El relato público sigue basado en informes preliminares.'},{title:'Los riesgos de publicar',body:'La fuente advierte de que más detalles podrían ayudar a atacantes.'}]}};
  s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,editorial,message_id,created_at) VALUES(?,?,?,?,?,?,100,?,'approved',?,'123',?)").run(id,id,story.title,story.source,story.source_url,NOW,story.snippet,JSON.stringify(story.editorial),NOW);
  const kit=socialKitV2(story,{platform:'tiktok'});s.db.native.prepare('INSERT INTO runtime(key,value) VALUES(?,?)').run('channel_social_kit:'+id+':tiktok',JSON.stringify(kit));
  const fetcher=async(url,options={})=>{
    options=await decodeUpload(options);
    if(url.endsWith('/sendVideo')){state.uploads.push(options.body);if(state.lose)throw Error('Response lost');if(state.rate)return Response.json({ok:false,error_code:429,parameters:{retry_after:60}},{status:429});return Response.json({ok:true,result:{message_id:707,video:{file_id:'fixture-video'}}});}
    if(url.endsWith('/editMessageText'))return Response.json({ok:true,result:{message_id:101}});
    if(url.endsWith('/editMessageCaption')){state.captions.push(JSON.parse(options.body));return Response.json({ok:true,result:{message_id:707}});}
    if(url.endsWith('/getFile'))return Response.json({ok:true,result:{file_path:'videos/file.mp4'}});
    if(url.endsWith('/videos/file.mp4'))return new Response(MP4);
    return s.fetcher(url,options);
  };
  const images={next:async()=>{for(let i=0;i<kit.slides.length;i++)s.db.native.prepare("INSERT OR IGNORE INTO carousel_images(image_id,parent_id,plan_id,position,state,manifest,image,created_at,updated_at) VALUES(?,?,?,?,'ready','{}',?,?,?)").run('image-'+i,id,'plan',i,JPEG,NOW,NOW);return {state:'ready',plan:{id:'plan'},frames:kit.slides.map(()=>JPEG)};}};
  const service=createVideos(s.env,{fetcher,now:()=>state.now,images,generateVoice:async()=>{state.voices++;if(state.voiceFail===state.voices)throw Error('Voice failed');return MP3;},render:async(env,plan,images,audio)=>{state.renders++;if(state.renderFail)throw Error('Codec unavailable');assert.equal(images.length,kit.slides.length);assert.equal(audio.length,plan.scenes.length);return {bytes:MP4,duration:12,width:1080,height:1920,fps:30,audioCodec:'aac'};}});
  const next=async()=>{state.now+=30000;return service.step();};
  return {...s,state,story,kit,service,next,job:()=>s.db.native.prepare('SELECT * FROM video_jobs WHERE story_id=?').get(id)};
}
test('the video plan speaks source-bound Spanish facts with bounded length and no filler',async()=>{
  const s=await fixture(),plan=videoPlan(s.kit);assert.equal(plan.scenes.length,3);assert.ok(plan.words<=85);assert.ok(plan.characters<=640);
  assert.ok(plan.scenes.every(scene=>s.kit.slides.some(slide=>slide.title===scene.title)));assert.equal(plan.fps,30);
  assert.throws(()=>videoPlan({...s.kit,slides:[{title:'#hashtag',body:''},s.kit.slides[1]]}));
  assert.throws(()=>videoPlan({...s.kit,quality:{ready:false}}));
  assert.throws(()=>videoPlan({...s.kit,slides:[{title:'Long',body:'word '.repeat(300)},{title:'Long too',body:'word '.repeat(300)}]}));
});
test('a news video reaches human review once, with cached images, Spanish voice, MP4 and no publication',async()=>{
  const s=await fixture();assert.equal((await s.service.enqueue(id,'999')).state,'approval-required');
  assert.equal((await s.service.enqueue(id,'123')).state,'queued');assert.equal((await s.service.enqueue(id,'123')).state,'queued');assert.equal(s.state.messages.length,1);
  for(const expected of ['video-images-ready','video-audio-ready','video-rendered','video-review'])assert.equal((await s.next()).state,expected);
  assert.equal(s.job().state,'review');assert.equal(s.job().approved_at,null);assert.equal(s.state.voices,3);assert.equal(s.state.renders,1);assert.equal(s.state.uploads.length,1);
  const form=s.state.uploads[0];assert.equal(form.get('supports_streaming'),'true');assert.equal(form.get('width'),'1080');assert.equal(form.get('height'),'1920');assert.match(form.get('caption'),/generadas con IA/);
  assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM video_chunks').get().n,0);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM video_audio WHERE mp3 IS NOT NULL').get().n,0);
  assert.equal(await s.service.review(id,'999',true),false);assert.equal(await s.service.review(id,'707',true),true);assert.equal(s.job().state,'approved');assert.ok(s.job().approved_at);
  assert.equal((await s.service.file(id)).length,MP4.length);assert.equal((await s.next()).state,'idle');
});
test('lost Telegram confirmation preserves the MP4 and never automatically sends another video',async()=>{
  const s=await fixture();await s.service.enqueue(id);for(let i=0;i<3;i++)await s.next();s.state.lose=true;
  assert.equal((await s.next()).state,'blocked');assert.equal(s.job().delivery,'uncertain');assert.equal((await s.next()).state,'idle');assert.equal(s.state.uploads.length,1);
  assert.ok(s.db.native.prepare('SELECT COUNT(*) AS n FROM video_chunks').get().n);assert.equal((await s.service.file(id)).length,MP4.length);
});
test('a confirmed rate limit retries the saved MP4 after Telegram delay without repeating generation',async()=>{
  const s=await fixture();await s.service.enqueue(id);for(let i=0;i<3;i++)await s.next();s.state.rate=true;
  assert.equal((await s.next()).state,'video-delivery-deferred');assert.equal((await s.next()).state,'idle');s.state.now+=60000;s.state.rate=false;
  assert.equal((await s.next()).state,'video-review');assert.equal(s.state.renders,1);assert.equal(s.state.voices,3);assert.equal(s.state.uploads.length,2);
});
test('failed speech preserves successful audio and only the missing segment resumes on the next free day',async()=>{
  const s=await fixture();await s.service.enqueue(id);await s.next();s.state.voiceFail=2;
  assert.equal((await s.next()).state,'voice-unavailable');assert.equal((await s.next()).state,'idle');assert.equal(s.state.voices,3);
  s.state.now+=86400000;assert.equal((await s.next()).state,'video-audio-ready');assert.equal(s.state.voices,4);
});
test('daily free video budget prevents additional voice and encoding calls',async()=>{
  const s=await fixture();await s.service.enqueue(id);await s.next();
  s.db.native.prepare('INSERT INTO video_budget(day,used,characters) VALUES(?,2,1280)').run(new Date(s.state.now).toISOString().slice(0,10));
  assert.equal((await s.next()).state,'video-limit');assert.equal(s.state.voices,0);assert.equal(s.state.renders,0);assert.equal(s.state.uploads.length,0);
});
test('video controls are recognized and private MP4s cannot be read without authentication',async()=>{
  const s=await fixture();for(const action of ['vid','vidok','vidno'])assert.ok(minimalUpdate({update_id:1,callback_query:{id:'query',data:action+':'+id,from:{id:123},message:{message_id:123,chat:{id:123}}}}));
  for(const path of ['/admin/video/'+id,'/admin/video/'+id+'/file','/admin/video-step'])assert.equal((await worker.fetch(new Request('https://test'+path),s.env,{})).status,401);
  assert.equal(validMp4(MP4),true);assert.equal(validMp4(new Uint8Array(120)),false);
});
test('an operator can recover corrected encoding using saved voice, while an uncertain delivery is not recoverable',async()=>{
  const s=await fixture();await s.service.enqueue(id);await s.next();await s.next();s.state.renderFail=true;
  assert.equal((await s.next()).state,'video-render-deferred');s.state.now+=60000;assert.equal((await s.next()).state,'blocked');
  s.state.renderFail=false;assert.equal((await s.service.retry(id)).state,'encoding');assert.equal((await s.next()).state,'video-rendered');assert.equal(s.state.voices,3);
  s.state.lose=true;await s.next();assert.equal((await s.service.retry(id)).state,'not-recoverable');
});
