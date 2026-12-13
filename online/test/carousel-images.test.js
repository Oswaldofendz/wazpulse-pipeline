import test from 'node:test';
import assert from 'node:assert/strict';
import {setup,NOW} from './helpers.js';
import {scenePlan,refineNewsCopy,newsContext} from '../src/scene-plan.js';
import {createCarouselImages} from '../src/carousel-images.js';
import {createImages} from '../src/image-providers.js';
import {createStorage} from '../src/storage.js';
import {visualBrief} from '../src/publication.js';
import worker from '../src/worker.js';

const JPEG='/9j/'+'A'.repeat(160),DAY=86400000;
const story={id:'c'.repeat(32),title:'Bybit’s $1.4 billion hack postmortem is ready. You won’t get to see it.',snippet:'Bybit’s public account still rests on preliminary 2025 forensic reports. Chief Technology Officer Rockman Zhang said more detail could help attackers like those who hit Binance.',source:'CoinDesk',source_url:'https://www.coindesk.com/test',published_at:NOW,editorial:{headline:'El informe de Bybit',hook:'Un informe reservado.'}};
const kit={slides:[{title:'Hackeo de 1.400 millones',body:'',evidence:story.title},{title:'Informe preliminar',body:'La información pública sigue basada en informes de 2025.',evidence:story.snippet.split('. ')[0]},{title:'Riesgo de revelar detalles',body:'El director de tecnología advierte del riesgo de ayudar a atacantes.',evidence:story.snippet.split('. ')[1]}]};
function fixture(env={}){
  const s=setup({DAILY_VISUAL_LIMIT:'30',HORDE_ENABLED:'false',...env});
  s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,editorial,created_at) VALUES(?,?,?,?,?,?,100,?,'approved',?,?)").run(story.id,story.id,story.title,story.source,story.source_url,NOW,story.snippet,JSON.stringify(story.editorial),NOW);
  return s;
}

test('a mixed Horde/HF legacy request recovers through the primary path while keeping finished frames',async()=>{
 const s=fixture();let clock=NOW,calls=0,network=0;
 const service=createCarouselImages(s.env,{now:()=>clock,fetcher:async()=>{network++;throw Error('No external request needed');},generate:async()=>{if(++calls===1)throw Error('timeout');return JPEG+calls+'AAA';}});
 await service.next(story,kit);const rows=s.db.native.prepare('SELECT * FROM carousel_images ORDER BY position').all(),saved=rows[1].image;
 s.db.native.prepare("UPDATE carousel_images SET state='calling',provider='horde',request_id=?,error='submission-uncertain' WHERE position=0").run('a'.repeat(32));
 clock+=600001;const result=await service.next(story,kit);assert.equal(result.state,'ready');assert.equal(calls,4);assert.equal(network,0);
 const restored=s.db.native.prepare('SELECT * FROM carousel_images WHERE position=0').get();assert.equal(restored.provider,'cloudflare');assert.equal(restored.request_id,null);
 assert.equal(s.db.native.prepare('SELECT image FROM carousel_images WHERE position=1').get().image,saved);
 assert.match(s.db.native.prepare("SELECT value FROM runtime WHERE key=?").get('image_orphan:'+rows[0].image_id).value,/request-owner-mismatch/);
});
test('a waiting first frame cannot prevent another missing frame from completing',async()=>{
 const s=fixture();let clock=NOW,calls=0,available=false;
 const service=createCarouselImages(s.env,{now:()=>clock,generate:async()=>{calls++;if(!available&&calls<=2)throw Error('timeout');return JPEG;}});
 await service.next(story,kit);clock+=600001;available=true;const first=s.db.native.prepare('SELECT image_id FROM carousel_images WHERE position=0').get();
 s.db.native.prepare('INSERT INTO runtime(key,value) VALUES(?,?)').run('image_wait:'+first.image_id,JSON.stringify({until:clock+600000,kind:'unconfirmed'}));
 const result=await service.next(story,kit);assert.equal(result.progress.ready,2);assert.equal(calls,4);
 assert.equal(s.db.native.prepare('SELECT image FROM carousel_images WHERE position=0').get().image,null);assert.ok(s.db.native.prepare('SELECT image FROM carousel_images WHERE position=1').get().image);
});

test('Bybit source, event timing and each slide detail reach distinct coherent generation prompts',()=>{
  const context=newsContext(story);assert.equal(context.actor,'Bybit');assert.equal(context.withheld,true);
  const copy=refineNewsCopy(story,kit);assert.match(copy.slides[0].title,/Bybit.*informe.*reservado/);
  const scenes=scenePlan(story,copy);
  assert.deepEqual(scenes.map(s=>s.intent),['confidential-forensic-report','preliminary-evidence','restricted-disclosure']);
  assert.equal(new Set(scenes.map(s=>s.prompt)).size,3);
  for(const scene of scenes){assert.ok(scene.prompt.length<=2048);assert.ok(scene.prompt.includes(story.title));assert.ok(scene.prompt.includes(story.snippet));assert.match(scene.prompt,/Same coherent photographic series/);assert.match(scene.prompt,/not a new incident/);}
  assert.match(scenes[2].prompt,/redacted paragraphs/);assert.match(scenes[1].prompt,/preliminary/);
  const long=scenePlan({...story,title:'"'.repeat(500),snippet:'"'.repeat(6000)},kit);
  assert.ok(long.every(s=>s.prompt.length<=2048&&s.prompt.includes('slide')));
});

test('trade analysis uses cargo and rerouting, stock falls exclude robots and quantum risk excludes calendars',()=>{
  const trade={title:"Why Trump's new tariffs are less of a threat",snippet:"Other countries have rerouted trade, now they are looking beyond Trump's tenure."};
  const copy=refineNewsCopy(trade,kit),scenes=scenePlan(trade,copy);
  assert.match(copy.slides[0].title,/pesan menos/);assert.match(scenes[1].prompt,/ships taking different outbound routes/);
  assert.match(scenePlan({title:'US stocks fall as fears over AI intensify',snippet:'Nasdaq down almost 4%.'},kit)[0].prompt,/No humanoid robots/);
  assert.match(scenePlan({title:'Bitcoin tumbles',snippet:'Veterans are cautious about quantum computing.'},{slides:[{title:'Bitcoin cae',body:''},{title:'Miedo a la IA',body:'Riesgos de la computación cuántica.'}]})[1].prompt,/not a calendar/);
});

test('maritime-security news directs photographs to ships and ports rather than generic meetings',()=>{
 const maritime={title:'Saudi-led coalition hits Houthi targets as group threatens key ports',snippet:'Commercial shipping around the Red Sea and Strait of Hormuz is in focus.'},scenes=scenePlan(maritime,kit);
 assert.equal(newsContext(maritime).maritimeSecurity,true);assert.equal(newsContext(maritime).actor,'Arabia Saudita');
 assert.match(scenes[0].visual,/merchant ship/);assert.match(scenes[1].visual,/tanker/);assert.match(scenes[0].prompt,/No invented explosions/);assert.match(scenes[0].prompt,/Do not substitute a generic office meeting/);
 assert.equal(newsContext({title:'A shipping company discloses a cyberattack at a port',snippet:'Forensic analysis of the hack.'}).maritimeSecurity,false);
});
test('a report about a physical maritime attack is not classified as a cyber forensic report',()=>{
 const context=newsContext({title:'Informe sobre un ataque hutí en un puerto',snippet:'Un buque mercante y las instalaciones portuarias están en el foco de la noticia.'});
 assert.equal(context.report,false);assert.equal(context.maritimeSecurity,true);
});
test('an already selected photographic edition keeps its images when planning instructions improve',async()=>{
 const s=fixture();let calls=0;const service=createCarouselImages(s.env,{now:()=>NOW,generate:async()=>{calls++;return JPEG;}}),first=await service.next(story,kit);
 const revisedInstructions={...kit,visualPlan:first.plan,slides:kit.slides.map(slide=>({...slide,body:slide.body+' Revised presentation.'}))};
 const sameEdition=await service.next(story,revisedInstructions);assert.equal(sameEdition.plan.id,first.plan.id);assert.deepEqual(sameEdition.frames,first.frames);assert.equal(calls,3);
});

test('each slide gets a separately cached AI image, with zero extra generations on reuse',async()=>{
  const s=fixture(),calls=[];
  const service=createCarouselImages(s.env,{now:()=>NOW,generate:async brief=>{calls.push(brief.prompt);return JPEG+calls.length+'AAA';}});
  const first=await service.next(story,kit);
  assert.equal(first.state,'ready');assert.equal(first.frames.length,3);assert.equal(new Set(first.frames).size,3);assert.equal(first.plan.style,'ai');
  assert.equal((await service.next(story,kit)).state,'ready');assert.equal(calls.length,3);
  assert.equal(s.db.native.prepare('SELECT used FROM visual_budget').get().used,3);
  assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM channel_images').get().n,0);
});

test('a partial or lost image leaves the whole carousel pending, preserves good images, and resumes next UTC day',async()=>{
  const s=fixture({HORDE_ENABLED:'true',EDITORIAL_FALLBACK_ENABLED:'true'});let clock=NOW,calls=0,network=0;
  const service=createCarouselImages(s.env,{now:()=>clock,fetcher:async()=>{network++;throw Error('must not submit crypto');},generate:async()=>{calls++;if(calls===2)throw Error('lost response');return JPEG;}});
  assert.equal((await service.next(story,kit)).state,'preparing-images');
  const pending=await service.next(story,kit);assert.equal(pending.state,'daily-limit');assert.equal(network,0);assert.equal(calls,3);
  assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM carousel_images WHERE image IS NOT NULL').get().n,2);
  assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM channel_assets').get().n,0);
  clock+=DAY;assert.equal((await service.next(story,kit)).state,'ready');assert.equal(calls,4);
});

test('the shared daily budget uses remaining slots without overspending and quota errors stop further calls',async()=>{
  const s=fixture();s.db.native.prepare('INSERT INTO visual_budget(day,used) VALUES(?,28)').run(new Date(NOW).toISOString().slice(0,10));let calls=0;
  const images=createCarouselImages(s.env,{now:()=>NOW,generate:async()=>{calls++;return JPEG;}});
  assert.equal((await images.next(story,kit)).state,'preparing-images');assert.equal((await images.next(story,kit)).state,'daily-limit');assert.equal(calls,2);
  assert.equal(s.db.native.prepare('SELECT used FROM visual_budget').get().used,30);
  assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM carousel_images WHERE image IS NOT NULL').get().n,2);
  const q=fixture();let attempts=0;
  const quota=createCarouselImages(q.env,{now:()=>NOW,generate:async()=>{attempts++;throw Object.assign(Error('quota'),{status:429});}});
  assert.equal((await quota.next(story,kit)).state,'preparing-images');assert.equal(attempts,3);
  assert.ok(q.db.native.prepare('SELECT value FROM runtime WHERE key=?').get('cloudflare_exhausted:'+new Date(NOW).toISOString().slice(0,10)));
});

test('X retries Cloudflare after the UTC reset and never returns the retired local image',async()=>{
  const s=fixture();let clock=NOW,calls=0;
  const service=createImages(s.env,{now:()=>clock,generate:async()=>{calls++;if(calls===1)throw Error('quota');return JPEG;}}),brief=visualBrief(story);
  assert.equal((await service.next(story.id,brief)).state,'daily-limit');assert.equal((await service.next(story.id,brief)).state,'daily-limit');assert.equal(calls,1);
  clock+=DAY;assert.equal((await service.next(story.id,brief)).provider,'cloudflare');assert.equal(calls,2);
  s.db.native.prepare("UPDATE channel_images SET provider='editorial-local'").run();
  assert.equal((await service.next(story.id,brief)).provider,'cloudflare');assert.equal(calls,3);
});

test('raw carousel inspection stays private and retention keeps uncertain deliveries',async()=>{
  const s=fixture();
  for(const path of ['/admin/carousel/'+story.id+'/tiktok','/admin/carousel/'+story.id+'/tiktok/0'])assert.equal((await worker.fetch(new Request('https://test'+path),s.env,{})).status,401);
  await createCarouselImages(s.env,{now:()=>NOW,generate:async()=>JPEG}).next(story,kit);
  s.db.native.prepare("INSERT INTO channel_jobs(story_id,platform,state,delivery,created_at) VALUES(?,'tiktok','blocked','uncertain',?)").run(story.id,NOW);
  const storage=createStorage(s.env,{now:()=>NOW+8*DAY,fetcher:s.fetcher});
  await storage.cleanup();assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM carousel_images WHERE image IS NOT NULL').get().n,3);
  s.db.native.prepare("UPDATE channel_jobs SET state='review',delivery='sent'").run();
  await storage.cleanup();assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM carousel_images WHERE image IS NOT NULL').get().n,0);
});
