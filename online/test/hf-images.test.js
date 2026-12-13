import test from 'node:test';
import assert from 'node:assert/strict';
import {setup,NOW} from './helpers.js';
import {createImages} from '../src/image-providers.js';
import {createCarouselImages} from '../src/carousel-images.js';
import {visualBrief} from '../src/publication.js';
import {HF_SPACE,HF_ZSPACE,pollHfImage,submitHfImage,hfAccount} from '../src/hf-images.js';
const JPEG='/9j/'+'A'.repeat(160),event='a'.repeat(32),file=HF_SPACE+'/gradio_api/file=/tmp/gradio/'+'b'.repeat(64)+'/image.webp';
const story={id:'d'.repeat(32),title:'Bitcoin tumbles as stocks fall',snippet:'Traders study the market decline.',source:'Fixture',source_url:'https://example.test',published_at:NOW,editorial:{headline:'Bitcoin cae'}};
function fixture(){const s=setup({DAILY_VISUAL_LIMIT:'0',HF_SPACES_ENABLED:'true',HORDE_ENABLED:'true'});s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,editorial,created_at) VALUES(?,?,?,?,?,?,100,?,'approved',?,?)").run(story.id,story.id,story.title,story.source,story.source_url,NOW,story.snippet,JSON.stringify(story.editorial),NOW);return s;}
function mock(calls){return async(url,options={})=>{calls.push({url,options});if(options.method==='POST')return Response.json({event_id:event});if(url.endsWith(event))return new Response('event: complete\ndata: '+JSON.stringify([{url:file}])+'\n\n');if(url===file)return new Response(Buffer.from(JPEG,'base64'));throw Error('Unexpected provider');};}

test('an HF image completed after the local deadline is recovered before abandoning its request',async()=>{
 const s=fixture(),calls=[];let clock=NOW;const images=createImages(s.env,{now:()=>clock,fetcher:mock(calls)});
 await images.next(story.id,visualBrief(story));clock+=240000;
 assert.equal((await images.next(story.id,visualBrief(story))).state,'ready');assert.equal(calls.filter(c=>c.options.method==='POST').length,1);
});

test('UTC midnight retains a live image request instead of submitting another generation',async()=>{
 const s=fixture(),calls=[];let clock=Date.parse('2026-11-28T23:59:30Z');
 const images=createImages(s.env,{now:()=>clock,fetcher:mock(calls)}),brief=visualBrief(story);
 await images.next(story.id,brief);clock+=60000;assert.equal((await images.next(story.id,brief)).state,'ready');assert.equal(calls.filter(c=>c.options.method==='POST').length,1);
});
test('an immediate confirmed quota failure is saved and prevents trying another model in the same GPU pool',async()=>{
 const s=fixture();let submissions=0;const fetcher=async(url,o={})=>{if(o.method==='POST'){submissions++;return Response.json({event_id:event});}return new Response('event: error\ndata: "GPU quota exceeded. Try again in 00:05:00"\n\n');};
 const images=createImages(s.env,{now:()=>NOW,fetcher,connection:async(env,run)=>run(fetcher)});
 assert.equal((await images.next(story.id,visualBrief(story))).state,'daily-limit');assert.equal(submissions,1);
 const row=s.db.native.prepare('SELECT state,request_id FROM channel_images').get();assert.equal(row.state,'fallback');assert.equal(row.request_id,null);
 await images.next(story.id,visualBrief(story));assert.equal(submissions,1);
});

test('a confirmed model rejection can retry after cooldown within the same day',async()=>{
 const s=fixture();let clock=NOW,posts=0,available=false;
 const fetcher=async(url,o={})=>{if(o.method==='POST'){posts++;return Response.json({event_id:event});}if(!available)return new Response('event: error\ndata: "Model temporarily unavailable"\n\n');if(url.endsWith(event))return new Response('event: complete\ndata: '+JSON.stringify([{url:file}])+'\n\n');return new Response(Buffer.from(JPEG,'base64'));};
 const images=createImages(s.env,{now:()=>clock,fetcher,connection:async(env,run)=>run(fetcher)});
 assert.equal((await images.next(story.id,visualBrief(story))).state,'daily-limit');assert.equal(posts,2);
 clock+=300001;available=true;assert.equal((await images.next(story.id,visualBrief(story))).state,'ready');assert.equal(posts,3);
});
test('a read interruption after submission retains the queued image and never creates a second job',async()=>{
 const s=fixture();let posts=0,interrupted=true;
 const fetcher=async(url,o={})=>{if(o.method==='POST'){posts++;return Response.json({event_id:event});}if(interrupted)throw Error('connection interrupted');if(url.endsWith(event))return new Response('event: complete\ndata: '+JSON.stringify([{url:file}])+'\n\n');return new Response(Buffer.from(JPEG,'base64'));};
 const images=createImages(s.env,{now:()=>NOW,fetcher,connection:async(env,run)=>run(fetcher)});
 assert.equal((await images.next(story.id,visualBrief(story))).state,'pending');assert.equal(s.db.native.prepare('SELECT state FROM channel_images').get().state,'waiting-hf');
 interrupted=false;assert.equal((await images.next(story.id,visualBrief(story))).state,'ready');assert.equal(posts,1);
});
test('crypto falls back to a real anonymous HF generation without paid calls or Horde submission',async()=>{
  const s=fixture(),calls=[],images=createImages(s.env,{now:()=>NOW,fetcher:mock(calls)}),brief=visualBrief(story);
  assert.equal((await images.next(story.id,brief)).provider,'hf-spaces');
  const result=await images.next(story.id,brief);assert.equal(result.state,'ready');assert.equal(result.image,JPEG);assert.equal(result.provider,'hf-spaces');
  await images.next(story.id,brief);assert.equal(calls.length,3);assert.equal(calls[0].options.headers.Authorization,undefined);
  assert.equal(JSON.parse(calls[0].options.body).data[0],brief.prompt);
  assert.equal(s.db.native.prepare("SELECT used FROM image_provider_budget WHERE provider='hf-spaces'").get().used,1);
});
test('lost HF submissions are not repeated and foreign file URLs cannot be downloaded',async()=>{
  const s=fixture();let calls=0;
  const images=createImages(s.env,{now:()=>NOW,fetcher:async()=>{calls++;throw Error('Lost submission');}}),brief=visualBrief(story);
  assert.equal((await images.next(story.id,brief)).state,'daily-limit');await images.next(story.id,brief);assert.equal(calls,2);
  for(const url of ['https://evil.test/image.webp',HF_SPACE+'/gradio_api/file=/etc/passwd',file+'?extra=1']){
    let fetches=0;await assert.rejects(()=>pollHfImage(event,async()=>{fetches++;return new Response('event: complete\ndata: '+JSON.stringify([{url}])+'\n\n');}));assert.equal(fetches,1);
  }
});
test('polling an existing queue never starts another generation and quota opens a shared circuit',async()=>{
  const s=fixture(),calls=[];let complete=false;
  const fetcher=async(url,options={})=>{calls.push({url,options});if(options.method==='POST')return Response.json({event_id:event});return new Response(complete?'event: error\ndata: "GPU quota exceeded"\n\n':'event: heartbeat\ndata: null\n\n');};
  const images=createImages(s.env,{now:()=>NOW,fetcher}),brief=visualBrief(story);
  await images.next(story.id,brief);assert.equal((await images.next(story.id,brief)).state,'pending');complete=true;await images.next(story.id,brief);
  assert.equal(calls.filter(c=>c.options.method==='POST').length,1);assert.ok(s.db.native.prepare("SELECT value FROM runtime WHERE key='hf_space_circuit:anonymous'").get());
});
test('a whole three-image carousel can complete via the free backup without using Cloudflare',async()=>{
  const s=fixture(),calls=[];let clock=NOW;const images=createCarouselImages(s.env,{now:()=>clock,fetcher:mock(calls)});
  const kit={imageProvider:'hf-spaces',slides:[{title:'Bitcoin cae',body:'Los operadores siguen el mercado.'},{title:'Las acciones también caen',body:'La fuente describe la caída de las acciones.'},{title:'Seguimiento del mercado',body:'Los operadores estudian el movimiento.'}]};
  let result;for(let n=0;n<12;n++){result=await images.next(story,kit);clock+=60000;if(result.state==='ready')break;}
  assert.equal(result.state,'ready');assert.equal(result.frames.length,3);assert.equal(calls.filter(c=>c.options.method==='POST').length,3);
  assert.equal(s.db.native.prepare("SELECT COUNT(*) AS n FROM visual_budget").get().n,0);
  assert.equal(s.db.native.prepare("SELECT COUNT(*) AS n FROM carousel_images WHERE provider='hf-spaces' AND state='ready'").get().n,3);
});
test('generation, polling and download stay on the same provider replica',async()=>{
  const calls=[],replica='provider-replica-12';
  const fetcher=async(url,options={})=>{calls.push(url);if(options.method==='POST')return Response.json({event_id:event},{headers:{'x-proxied-replica':replica}});if(url.endsWith(event))return new Response('event: complete\ndata: '+JSON.stringify([{url:file}])+'\n\n');return new Response(Buffer.from(JPEG,'base64'));};
  const request=await submitHfImage({prompt:'Bitcoin news photograph'},fetcher);assert.equal(request,event+':'+replica);
  assert.equal((await pollHfImage(request,fetcher)).state,'ready');
  assert.ok(calls.slice(1).every(url=>url.startsWith(HF_SPACE+'/--replicas/'+replica+'/')));
});
test('a faster Z-Image model has its own endpoint while retaining the same shared free quota',async()=>{
  const calls=[],replica='z-replica';
  const fetcher=async(url,options={})=>{calls.push({url,options});if(options.method==='POST')return Response.json({event_id:event},{headers:{'x-proxied-replica':replica}});if(url.endsWith(event))return new Response('event: complete\ndata: '+JSON.stringify([{url:file.replace(HF_SPACE,HF_ZSPACE)}])+'\n\n');return new Response(Buffer.from(JPEG,'base64'));};
  const request=await submitHfImage({prompt:'A source-specific editorial photo'},fetcher,'z-image-turbo');assert.equal(request,'z|'+event+':'+replica);
  const result=await pollHfImage(request,fetcher);assert.equal(result.state,'ready');assert.ok(calls.every(call=>call.url.startsWith(HF_ZSPACE)));
  assert.deepEqual(JSON.parse(calls[0].options.body).data.slice(1,4),[768,768,9]);
});
test('a free account token is verified, cached privately and sent only to the image service',async()=>{
  const s=fixture();s.env.HF_SPACES_TOKEN='hf_fixture_private';const calls=[];
  const fetcher=async(url,options={})=>{calls.push({url,options});if(url.endsWith('/whoami-v2'))return Response.json({type:'user',isPro:false});if(options.method==='POST')return Response.json({event_id:event});if(url.endsWith(event))return new Response('event: complete\ndata: '+JSON.stringify([{url:file}])+'\n\n');return new Response(Buffer.from(JPEG,'base64'));};
  assert.equal((await hfAccount(s.env,fetcher,NOW)).usable,true);
  const images=createImages(s.env,{now:()=>NOW,fetcher});await images.next(story.id,visualBrief(story));assert.equal((await images.next(story.id,visualBrief(story))).state,'ready');
  assert.equal(calls.filter(c=>c.url.endsWith('/whoami-v2')).length,1);assert.ok(calls.every(c=>c.options.headers[c.url.endsWith('/whoami-v2')?'Authorization':'x-hf-authorization']==='Bearer hf_fixture_private'));
  assert.doesNotMatch(s.db.native.prepare("SELECT value FROM runtime WHERE key='hf_account_check'").get().value,/hf_fixture_private/);
  const paid=fixture();paid.env.HF_SPACES_TOKEN='hf_pro_fixture';assert.equal((await hfAccount(paid.env,async()=>Response.json({type:'user',isPro:true}),NOW)).usable,false);
});
test('production image generation keeps submission, event stream and download in one connection',async()=>{
 const s=fixture(),calls=[];s.env.BROWSER={};let sessions=0;const fetcher=mock(calls),images=createImages(s.env,{now:()=>NOW,fetcher,connection:async(env,run)=>{sessions++;return run(fetcher);}});
 const result=await images.next(story.id,visualBrief(story));assert.equal(result.state,'ready');assert.equal(sessions,1);assert.equal(calls.length,3);await images.next(story.id,visualBrief(story));assert.equal(sessions,1);assert.equal(calls.length,3);
});
test('a wrong-replica session or file is recovered with bounded reads, never a new generation',async()=>{
 let events=0,downloads=0;
 const fetcher=async(url,o={})=>{assert.notEqual(o.method,'POST');if(url.endsWith(event)){events++;return new Response(events===1?'event: error\ndata: "404: Not Found"\n\n':'event: complete\ndata: '+JSON.stringify([{url:file}])+'\n\n');}downloads++;return downloads===1?new Response('wrong server',{status:403}):new Response(Buffer.from(JPEG,'base64'));};
 assert.equal((await pollHfImage(event,fetcher)).state,'ready');assert.equal(events,2);assert.equal(downloads,2);
});
