import test from 'node:test';
import assert from 'node:assert/strict';
import {setup,NOW} from './helpers.js';
import {nextModelScope,MODELSCOPE_ORIGIN} from '../src/modelscope.js';
import {createImages} from '../src/image-providers.js';
const id='a'.repeat(32),task='task-123456789012',url='https://modelscope.oss-cn-beijing.aliyuncs.com/aigc/fixture.png',jpeg=Buffer.concat([Buffer.from([255,216,255]),Buffer.alloc(5000)]),mp4=Buffer.concat([Buffer.from([0,0,0,32,102,116,121,112]),Buffer.alloc(5000)]);
const fixture=overrides=>setup({MODELSCOPE_ENABLED:'true',MODELSCOPE_FREE_VERIFIED:'true',MODELSCOPE_TOKEN:'private-ms-fixture',MODELSCOPE_IMAGE_MODEL:'Qwen/Qwen-Image',MODELSCOPE_VIDEO_MODEL:'Wan-AI/Wan2.2-T2V-A14B',...overrides});
test('a verified free account submits once, polls by task ID and downloads without credentials',async()=>{
 const s=fixture(),calls=[];let stored=0;
 const fetcher=async(u,o={})=>{calls.push({u,o});if(u.endsWith('/images/generations')){const body=JSON.parse(o.body);assert.match(body.prompt,/Bitcoin/);assert.equal(body.size,'576x1024');assert.equal(o.headers['X-ModelScope-Async-Mode'],'true');return Response.json({task_id:task});}if(u===url){assert.equal(o.headers,undefined);return new Response(jpeg);}assert.equal(u,MODELSCOPE_ORIGIN+'/v1/tasks/'+task);assert.equal(o.headers['X-ModelScope-Task-Type'],'image_generation');return Response.json({task_status:'SUCCEED',output_images:[url]});};
 const run=()=>nextModelScope(s.env,'image',id,'Bitcoin falls. Physical Bitcoin coin and red market trend.',{now:()=>NOW,fetcher,onReady:async image=>{assert.equal(Buffer.from(image,'base64').length,jpeg.length);stored++;}});
 assert.equal((await run()).state,'pending');assert.equal((await run()).state,'ready');assert.equal(stored,1);assert.equal(calls.filter(c=>c.o.method==='POST').length,1);
 assert.ok(calls.every(c=>c.o.redirect==='manual'));assert.equal(s.db.native.prepare('SELECT used FROM image_provider_budget').get().used,1);
 assert.doesNotMatch(JSON.stringify(s.db.native.prepare('SELECT value FROM runtime').all()),/private-ms-fixture/);
});
test('the video backend uses a separate cloud pool and keeps motion bytes for the existing clip',async()=>{
 const s=fixture();let posts=0,saved=false;
 const fetcher=async(u,o={})=>{if(o.method==='POST'){posts++;const body=JSON.parse(o.body);assert.equal(body.duration,5);assert.equal(body.model,s.env.MODELSCOPE_VIDEO_MODEL);assert.match(body.prompt,/merchant ship/);return Response.json({task_id:task});}if(u===url)return new Response(mp4);return Response.json({task_status:'SUCCEED',outputs:{url}});};
 const run=()=>nextModelScope(s.env,'video',id+'-0','A merchant ship moves through a commercial port.',{fetcher,now:()=>NOW,onReady:async bytes=>{saved=bytes instanceof Uint8Array;}});
 assert.equal((await run()).state,'pending');assert.equal((await run()).state,'ready');assert.equal(posts,1);assert.equal(saved,true);
});
test('missing account, unverified costs or missing selected model cannot make a request',async()=>{
 for(const overrides of [{MODELSCOPE_TOKEN:''},{MODELSCOPE_FREE_VERIFIED:'false'},{MODELSCOPE_ENABLED:'false'},{MODELSCOPE_IMAGE_MODEL:''}]){
  const s=fixture(overrides);assert.equal((await nextModelScope(s.env,'image',id,'Source',{fetcher:async()=>{throw Error('must not call');}})).state,'disabled');
 }
});
test('uncertain submissions and parallel invocations cannot duplicate a task or its local budget',async()=>{
 const s=fixture();let calls=0;
 const run=()=>nextModelScope(s.env,'image',id,'Source',{now:()=>NOW,fetcher:async()=>{calls++;await new Promise(r=>setTimeout(r,10));throw Error('lost');}});
 await Promise.all([run(),run()]);await run();assert.equal(calls,1);assert.equal(s.db.native.prepare('SELECT used FROM image_provider_budget').get().used,1);
});
test('foreign output URLs, redirects and payment responses cannot expose keys or purchase credits',async()=>{
 const s=fixture();let calls=0;
 await nextModelScope(s.env,'image',id,'Source',{now:()=>NOW,fetcher:async()=>Response.json({task_id:task})});
 const result=await nextModelScope(s.env,'image',id,'Source',{now:()=>NOW,fetcher:async u=>{calls++;assert.ok(u.startsWith(MODELSCOPE_ORIGIN));return Response.json({task_status:'SUCCEED',output_images:['https://evil.test/file']});}});
 assert.equal(result.state,'waiting');assert.equal(calls,1);
 for(const status of [302,402,429]){const e=fixture();let count=0;const r=await nextModelScope(e.env,'image',id,'Source',{now:()=>NOW,fetcher:async(u,o)=>{count++;assert.equal(o.redirect,'manual');return new Response('unavailable',{status});}});assert.equal(r.state,'waiting');assert.equal(count,1);}
});
test('a saved task survives quota and download failures and is polled without another submission',async()=>{
 const s=fixture();let posts=0,gets=0;
 const run=()=>nextModelScope(s.env,'image',id,'Source',{now:()=>NOW,fetcher:async(u,o={})=>{if(o.method==='POST'){posts++;return Response.json({task_id:task});}gets++;return new Response('rate limited',{status:429});}});
 await run();await run();await run();assert.equal(posts,1);assert.equal(gets,2);
});
test('image recovery finishes the owned asynchronous task before calling another generator',async()=>{
 const s=fixture({DAILY_VISUAL_LIMIT:'0',HORDE_ENABLED:'false'});s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) VALUES(?,?,'Bitcoin','Fixture','https://example.test',?,100,'Source','approved',?)").run(id,id,NOW,NOW);
 let posts=0;const images=createImages(s.env,{now:()=>NOW,fetcher:async(u,o={})=>{if(o.method==='POST'){posts++;return Response.json({task_id:task});}if(u===url)return new Response(jpeg);return Response.json({task_status:'SUCCEED',output_images:[url]});}});
 const brief={prompt:'Bitcoin falls',title:'Bitcoin',sourceTitle:'Bitcoin',width:576,height:1024};assert.equal((await images.next(id,brief)).state,'pending');assert.equal((await images.next(id,brief)).provider,'modelscope');assert.equal(posts,1);
});
