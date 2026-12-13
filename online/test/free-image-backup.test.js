import test from 'node:test';
import assert from 'node:assert/strict';
import {setup,NOW,enforceD1PatternLimit} from './helpers.js';
import {classicImage,CLASSIC_IMAGE_ORIGIN} from '../src/free-image-backup.js';
import {createImages} from '../src/image-providers.js';
import {imageCascadeStatus} from '../src/image-backups.js';
const id='c'.repeat(32),brief={model:'fixture',prompt:'Bitcoin falls with stocks. Photographic Bitcoin and falling red market symbols.',sourceTitle:'Bitcoin falls',width:576,height:1024};
const jpeg=Buffer.concat([Buffer.from([255,216,255]),Buffer.alloc(5000)]);
const fixture=overrides=>{
 const s=setup({POLLINATIONS_CLASSIC_ENABLED:'true',DAILY_VISUAL_LIMIT:'0',HF_SPACES_ENABLED:'false',HORDE_ENABLED:'false',...overrides});
 s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) VALUES(?,?,?,'Fixture','https://example.test',?,100,'Source context','approved',?)").run(id,id,brief.sourceTitle,NOW,NOW);return s;
};

test('free service finishes a crypto image without credentials and persists it before marking success',async()=>{
 const s=fixture();enforceD1PatternLimit(s.db);let calls=0,stored=false;
 const images=createImages(s.env,{now:()=>NOW,fetcher:async(url,o)=>{calls++;assert.equal(new URL(url).origin,CLASSIC_IMAGE_ORIGIN);assert.match(decodeURIComponent(new URL(url).pathname),/Bitcoin falls/);assert.equal(new URL(url).searchParams.get('width'),'576');assert.equal(new URL(url).searchParams.has('nologo'),false);assert.deepEqual(Object.keys(o.headers),['Accept']);assert.equal(o.redirect,'manual');return new Response(jpeg,{headers:{'Content-Type':'image/jpeg'}});}});
 const result=await images.next(id,brief);assert.equal(result.provider,'pollinations-classic');assert.equal(result.state,'ready');
 assert.equal((await images.next(id,brief)).image,result.image);assert.equal(calls,1);
 assert.equal(s.db.native.prepare('SELECT provider FROM channel_images').get().provider,'pollinations-classic');
 const direct=fixture();
 await classicImage(direct.env,id,brief,{now:()=>NOW,fetcher:async()=>new Response(jpeg,{headers:{'Content-Type':'image/jpeg'}}),onReady:async()=>{assert.equal(JSON.parse(direct.db.native.prepare("SELECT value FROM runtime WHERE key LIKE 'image_attempt:%'").get().value).state,'calling');stored=true;}});
 assert.equal(stored,true);assert.equal((await imageCascadeStatus(direct.env,NOW)).find(p=>p.id==='pollinations-classic').verified,true);
});
test('a valid JPEG busy card returned with 503 is never saved as news and retries before midnight',async()=>{
 const s=fixture();let calls=0;
 const images=createImages(s.env,{now:()=>NOW,fetcher:async()=>{calls++;return new Response(jpeg,{status:503,headers:{'Content-Type':'image/jpeg','Retry-After':'10'}});}});
 const result=await images.next(id,brief);assert.equal(result.state,'daily-limit');assert.equal(result.retryAt,NOW+60000);
 assert.equal(s.db.native.prepare('SELECT image FROM channel_images').get().image,null);
 await images.next(id,brief);assert.equal(calls,1);
 const status=(await imageCascadeStatus(s.env,NOW)).find(p=>p.id==='pollinations-classic');assert.equal(status.verified,false);assert.equal(status.availability,'cooldown');assert.equal(status.lastHttpStatus,503);
});
test('a quota response, payment challenge and redirect cannot spend money or follow a new endpoint',async()=>{
 for(const status of [402,429,302]){
  const s=fixture();let calls=0;
  const fetcher=async(url,o)=>{calls++;assert.equal(o.redirect,'manual');assert.equal(o.headers.Authorization,undefined);return new Response('requires payment',{status,headers:{Location:'https://gen.pollinations.ai/paid','Retry-After':'120'}});};
  const result=await classicImage(s.env,id,brief,{fetcher,now:()=>NOW});assert.equal(result.state,'waiting');assert.equal(result.retryAt,NOW+120000);assert.equal(calls,1);
 }
});
test('competing stories share one request slot and a capped provider releases an unused lease',async()=>{
 const s=fixture();let calls=0;
 const fetcher=async()=>{calls++;await new Promise(r=>setTimeout(r,10));return new Response(jpeg,{headers:{'Content-Type':'image/jpeg'}});};
 const result=await Promise.all([classicImage(s.env,id,brief,{fetcher,now:()=>NOW}),classicImage(s.env,'d'.repeat(32),brief,{fetcher,now:()=>NOW})]);assert.equal(calls,1);assert.equal(result.filter(r=>r.state==='ready').length,1);
 const capped=fixture({DAILY_POLLINATIONS_CLASSIC_LIMIT:'1'});capped.db.native.prepare("INSERT INTO image_provider_budget VALUES('2026-10-31','pollinations-classic',1)").run();
 assert.equal((await classicImage(capped.env,id,brief,{fetcher,now:()=>NOW})).reason,'internal-cap');
 assert.equal(JSON.parse(capped.db.native.prepare("SELECT value FROM runtime WHERE key='pollinations_classic_slot'").get().value).until,NOW);
});
test('three failed attempts stop until the next UTC day, with deterministic retries and no daily reset tricks',async()=>{
 const s=fixture();let clock=NOW;const urls=[];
 const fetcher=async url=>{urls.push(url);return new Response('busy',{status:503,headers:{'Retry-After':'45'}});};
 for(let n=0;n<3;n++){await classicImage(s.env,id,brief,{fetcher,now:()=>clock});clock+=60000;}
 const result=await classicImage(s.env,id,brief,{fetcher,now:()=>clock});assert.equal(result.reason,'image-attempt-cap');assert.equal(result.retryAt,Date.parse('2026-11-01T00:00:00Z'));assert.equal(urls.length,3);assert.equal(new Set(urls).size,1);
 assert.equal(s.db.native.prepare('SELECT used FROM image_provider_budget').get().used,3);
});
test('invalid or oversized outputs are rejected and disabled service makes no requests',async()=>{
 for(const response of [()=>new Response('bad',{headers:{'Content-Type':'image/jpeg'}}),()=>new Response(jpeg,{headers:{'Content-Type':'application/json'}}),()=>new Response(Buffer.alloc(1250001),{headers:{'Content-Type':'image/jpeg'}})]){
  const s=fixture();assert.equal((await classicImage(s.env,id,brief,{now:()=>NOW,fetcher:async()=>response()})).state,'waiting');
 }
 const s=fixture({POLLINATIONS_CLASSIC_ENABLED:'false'});assert.equal((await classicImage(s.env,id,brief,{now:()=>NOW,fetcher:async()=>{throw Error('must not call');}})).state,'disabled');
});
test('a primary quota failure advances to the independent service in the same invocation',async()=>{
 const s=fixture({DAILY_VISUAL_LIMIT:'3'});let primary=0,backup=0;
 const result=await createImages(s.env,{now:()=>NOW,generate:async()=>{primary++;throw Error('3036: daily Neuron quota exceeded');},fetcher:async()=>{backup++;return new Response(jpeg,{headers:{'Content-Type':'image/jpeg'}});}}).next(id,brief);
 assert.equal(result.provider,'pollinations-classic');assert.equal(primary,1);assert.equal(backup,1);assert.equal(s.db.native.prepare("SELECT COUNT(*) AS n FROM runtime WHERE key='cloudflare_exhausted:2026-10-31'").get().n,1);
});
test('a free-service outage continues to an eligible independent generator without losing context',async()=>{
 const s=fixture({HORDE_ENABLED:'true'}),calls=[];
 const result=await createImages(s.env,{now:()=>NOW,fetcher:async(url,o)=>{calls.push(url);if(url.startsWith(CLASSIC_IMAGE_ORIGIN))return new Response(jpeg,{status:503});assert.match(JSON.parse(o.body).prompt,/cargo/);return Response.json({id:'12345678-1234-1234-1234-123456789abc'});}}).next(id,{...brief,prompt:'A merchant cargo ship in a commercial port',sourceTitle:'Ports change schedules',title:'Puertos',sourceExtract:'Civilian trade'});
 assert.equal(result.state,'pending');assert.equal(calls.length,2);assert.equal(s.db.native.prepare('SELECT provider FROM channel_images').get().provider,'horde');
});
