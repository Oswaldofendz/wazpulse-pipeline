import test from 'node:test';
import assert from 'node:assert/strict';
import {setup,NOW} from './helpers.js';
import {ensureVideoSchema} from '../src/videos.js';
import {videoReviewUrl,videoReviewRequest,notifyVideoAccess} from '../src/video-review.js';
import {videoRequestText} from '../src/video-progress.js';
const id='e'.repeat(32),origin='https://fixture.workers.dev',bytes=Buffer.concat([Buffer.from([0,0,0,32,102,116,121,112]),Buffer.alloc(128)]);
async function fixture(){
 const s=setup({WORKER_ORIGIN:origin,ADMIN_TOKEN:'private-fixture-admin'});await ensureVideoSchema(s.env.DB);
 s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) VALUES(?,?,'Fixture','Fixture','https://example.test',?,100,'Source','approved',?)").run(id,id,NOW,NOW);
 s.db.native.prepare("INSERT INTO video_jobs(story_id,state,delivery,error,kit,plan,duration,created_at,updated_at) VALUES(?,'blocked','uncertain','video-delivery-unconfirmed','{}',?,25,?,?)").run(id,JSON.stringify({title:'Un vídeo de prueba',source:{name:'Fixture'}}),NOW,NOW);
 s.db.native.prepare('INSERT INTO video_chunks(story_id,position,bytes) VALUES(?,0,?)').run(id,bytes);
 const url=await videoReviewUrl(s.env,id,NOW),parts=new URL(url).hash.slice(1).split('.'),payload={id:parts[0],expires:Number(parts[1]),sig:parts[2]};
 const request=(path='/data',body=payload,headers={})=>new Request(origin+'/review/video'+path,{method:'POST',headers:{Origin:origin,...headers},body:JSON.stringify(body)});
 return{...s,url,payload,request,serve:req=>videoReviewRequest(req,s.env,{now:()=>NOW})};
}
test('a completed uncertain delivery has a private expiring download without regenerating or approving it',async()=>{
 const s=await fixture();assert.equal(new URL(s.url).search,'');assert.doesNotMatch(s.url,/private-fixture-admin/);
 const data=await s.serve(s.request());assert.equal(data.status,200);assert.equal((await data.json()).aiGenerated,true);
 const file=await s.serve(s.request('/file'));assert.equal(file.headers.get('Content-Type'),'video/mp4');assert.deepEqual(Buffer.from(await file.arrayBuffer()),bytes);assert.equal(file.headers.get('Cache-Control'),'private, no-store');
 assert.equal(s.db.native.prepare('SELECT delivery FROM video_jobs').get().delivery,'uncertain');assert.equal(s.db.native.prepare('SELECT approved_at FROM video_jobs').get().approved_at,null);
 assert.match(videoRequestText({state:'blocked',delivery:'uncertain',error:'video-delivery-unconfirmed'}),/terminado/);
});
test('tampered, expired, cross-origin and discarded video access is denied',async()=>{
 const s=await fixture();
 for(const body of [{...s.payload,sig:'0'.repeat(64)},{...s.payload,id:'a'.repeat(32)},{...s.payload,expires:NOW-1},{...s.payload,expires:NOW+8*86400000}])assert.equal((await s.serve(s.request('/file',body))).status,403);
 assert.equal((await s.serve(s.request('/file',s.payload,{Origin:'https://other.test'}))).status,403);
 s.db.native.prepare("UPDATE video_jobs SET state='rejected'").run();assert.equal((await s.serve(s.request('/file'))).status,403);assert.equal(await videoReviewUrl(s.env,id,NOW),null);
});
test('only one recovery link notice is sent and an uncertain notice is never repeated automatically',async()=>{
 const s=await fixture();let sends=0;
 const results=await Promise.all([notifyVideoAccess(s.env,id,{now:()=>NOW,fetcher:async()=>{sends++;throw Error('lost');}}),notifyVideoAccess(s.env,id,{now:()=>NOW,fetcher:async()=>{sends++;throw Error('lost');}})]);
 assert.equal(sends,1);assert.ok(results.some(r=>r.state==='notice-unconfirmed'));
 await notifyVideoAccess(s.env,id,{now:()=>NOW+1000,fetcher:async()=>{sends++;throw Error('must not send');}});assert.equal(sends,1);
});
test('the recovery notice carries a usable capability and public page exposes no material or secret',async()=>{
 const s=await fixture();assert.equal((await notifyVideoAccess(s.env,id,{now:()=>NOW,fetcher:s.fetcher})).state,'notified');
 assert.match(s.state.messages[0].reply_markup.inline_keyboard[0][0].url,/\/review\/video#/);
 const page=await s.serve(new Request(origin+'/review/video'));assert.match(page.headers.get('Content-Security-Policy'),/media-src blob:/);assert.doesNotMatch(await page.text(),/private-fixture-admin|Un vídeo de prueba/);
 assert.equal((await s.serve(new Request(origin+'/review/video/file'))).status,404);
});
