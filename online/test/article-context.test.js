import test from'node:test';import assert from'node:assert/strict';
import{extractArticleContext,createArticleContext}from'../src/article-context.js';
import{createVideoSource,videoSourceSnapshot}from'../src/video-source.js';
import{createMotionVideos}from'../src/motion-videos.js';
import{createNarration}from'../src/news-narration.js';
import{setup,NOW}from'./helpers.js';
const id='c'.repeat(32),url='https://www.cnbc.com/2026/12/03/bitcoin-quantum.html';
const original='Bitcoin plunges 10% as quantum security worries grow',updated=original.replace('10%','11%');
const story={id,title:original,snippet:'',source:'CNBC',source_url:url,published_at:NOW,editorial:{headline:'Bitcoin cae un 10%',tweet:'Bitcoin cae un 10%.'}};
const description='Cryptocurrencies are built on cryptography. Researchers are concerned that quantum computing could undermine the security systems in use today.';
const page=(changes={})=>`<html><meta content="${url}" property="og:url"><script type="application/ld+json">${JSON.stringify({'@type':'NewsArticle',url,headline:updated,description,dateModified:new Date(NOW).toISOString(),...changes})}</script><div class="ArticleBody-articleBody"><div><p>Bitcoin was down 11% during the morning session, according to CoinMetrics.</p></div><p>Researchers called for security upgrades as a precaution, without reporting a successful attack on Bitcoin.</p><p>Subscribe to our newsletter for daily updates.</p></div><p>Unrelated sidebar says Bitcoin reached $999999.</p></html>`;
const response=(html=page())=>new Response(html,{headers:{'content-type':'text/html'}});
const blocked={title:'Bitcoin cae',quality:{ready:false},slides:[]};
test('public article extraction uses the matching story and excludes sidebar and subscriptions',()=>{
 const c=extractArticleContext(page(),story,{at:NOW});assert.equal(c.title,updated);assert.match(c.snippet,/without reporting a successful attack/);assert.doesNotMatch(c.snippet,/999999|Subscribe/);assert.equal(c.basis,'public-article-text');assert.equal(c.modifiedAt,NOW);
});
test('article prose takes priority over a duplicate metadata lead, with description retained only as a fallback',()=>{
 const c=extractArticleContext(page(),story,{at:NOW});assert.doesNotMatch(c.snippet,/Cryptocurrencies are built/);assert.match(c.snippet,/CoinMetrics/);
 const descriptionOnly=page().replace(/<div class="ArticleBody[^]*<\/html>/,'</html>');assert.equal(extractArticleContext(descriptionOnly,story,{at:NOW}).snippet,description);
});
test('a different article, unrelated headline and future evidence cannot be substituted',()=>{
 for(const html of[page({url:url+'/other',headline:'Apple announces its new smartphone model'}),page().replace('content="'+url+'"','content="'+url+'/other"'),page({dateModified:new Date(NOW+86400000).toISOString()})])assert.throws(()=>extractArticleContext(html,story,{at:NOW}),/article-/);
});
test('valid JSON-LD article bodies and descriptions work without parsing arbitrary page text',()=>{
 const html=page({articleBody:'Bitcoin declined during the morning session, as researchers called for a precautionary upgrade to cryptographic security.'}).replace(/<div class="ArticleBody[^]*<\/html>/,'<p>Wrong sidebar.</p></html>');
 const c=extractArticleContext(html,story,{at:NOW});assert.match(c.snippet,/precautionary/);assert.doesNotMatch(c.snippet,/Wrong sidebar/);
});
test('missing RSS evidence is enriched once, with a frozen video snapshot and no changes to the reviewed post',async()=>{
 const s=setup();let calls=0;const reader=createVideoSource(s.env,{now:()=>NOW,fetcher:async()=>{calls++;return response();}}),kit={...blocked,tiktok:{caption:'Bitcoin cae 10%'},visualPlan:{id:'old'}};
 const r=await reader.prepare(story,kit);assert.equal(r.state,'ready');assert.equal(r.story.title,updated);assert.match(r.story.snippet,/11%/);assert.equal(story.title,original);assert.equal(story.snippet,'');assert.equal(kit.tiktok.caption,'Bitcoin cae 10%');assert.doesNotMatch(r.kit.tiktok.caption,/10%/);assert.equal(r.kit.visualPlan,undefined);
 assert.deepEqual(videoSourceSnapshot({...story,title:'A later changed title'},r.kit).title,updated);await reader.prepare(story,kit);assert.equal(calls,1);
});
test('complete source evidence needs no article HTTP request',async()=>{
 const s=setup(),reader=createVideoSource(s.env,{fetcher:async()=>{throw Error('must not fetch');}});assert.equal((await reader.prepare({...story,snippet:description},blocked)).state,'ready');
});
test('private URLs and cross-article redirects are refused without following the destination',async()=>{
 const s=setup();let calls=0;const reader=createArticleContext(s.env,{now:()=>NOW,fetcher:async()=>{calls++;return new Response(null,{status:302,headers:{location:'https://127.0.0.1/private'}});}});
 assert.equal((await reader.load({...story,source_url:'http://127.0.0.1/secret'})).state,'unavailable');assert.equal(calls,0);assert.equal((await reader.load(story)).reason,'article-redirect-rejected');assert.equal(calls,1);
});
test('temporary source failures are cached and retried after the cooldown rather than exhausting HTTP calls',async()=>{
 const s=setup();let time=NOW,calls=0;const reader=createArticleContext(s.env,{now:()=>time,fetcher:async()=>{calls++;if(calls===1)return new Response('busy',{status:503});return response();}});
 assert.equal((await reader.load(story)).state,'waiting');assert.equal((await reader.load(story)).state,'waiting');assert.equal(calls,1);time+=300001;assert.equal((await reader.load(story)).state,'ready');assert.equal(calls,2);
});
test('oversized streams are stopped before parsing',async()=>{
 const s=setup(),reader=createArticleContext(s.env,{now:()=>NOW,fetcher:async()=>response('A'.repeat(1200001))});assert.equal((await reader.load(story)).reason,'article-size');
});
function fixture(){const s=setup({VIDEO_ENABLED:'true',MEDIA_ENABLED:'true',VIDEO_NARRATION_ENABLED:'true',VIDEO_CREATOR_ENABLED:'true'});s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,editorial,message_id,created_at,approved_at) VALUES(?,?,?,?,?,?,100,'','approved',?,'123',?,?)").run(id,id,story.title,story.source,url,NOW,JSON.stringify(story.editorial),NOW,NOW);return s;}
test('a click on a title-only story creates a real video job from verified article evidence and reuses it on repeat',async()=>{
 const s=fixture();let calls=0,seen;const motion=createMotionVideos(s.env,{now:()=>NOW,fetcher:async(u,o)=>u===url?(calls++,response()):s.fetcher(u,o),narration:{next:async(videoId,parent)=>{seen=parent;return{state:'script-wait',reason:'provider-unavailable',retryAt:NOW+60000};}}});
 const r=await motion.enqueue(id,'123');assert.equal(r.state,'motion-narration');assert.equal((await motion.enqueue(id,'123')).id,r.id);assert.equal(calls,1);
 const row=s.db.native.prepare('SELECT * FROM video_jobs WHERE story_id=?').get(r.id),kit=JSON.parse(row.kit);assert.equal(kit.videoSource.title,updated);assert.equal(s.db.native.prepare('SELECT title FROM stories WHERE id=?').get(id).title,original);assert.equal(s.db.native.prepare('SELECT title FROM stories WHERE id=?').get(r.id).title,updated);
 await motion.step();assert.equal(seen.title,updated);assert.match(seen.snippet,/11%/);
 s.db.native.prepare('INSERT INTO inbox(update_id,payload,created_at) VALUES(?,?,?)').run(998,JSON.stringify({callback_query:{data:'vid:'+id}}),NOW);const status=await motion.status();assert.equal(status.requests[0].reason,null);assert.equal(status.requests[0].sourceTitle,updated);assert.equal(status.requests[0].videoBasis,'public-article-text');assert.equal(status.requests[0].outcome.id,r.id);
 let revised;const editor=createNarration(s.env,{now:()=>NOW,script:async(env,current)=>{revised=current;throw Error('stop-after-source-check');}});await editor.editScript(r.id,{action:'draft',feedback:'Check current evidence'});assert.equal(revised.title,updated);assert.match(revised.snippet,/11%/);
});
test('a temporary article failure preserves the video request and scheduled work resumes it without another click',async()=>{
 const s=fixture();let time=NOW,calls=0;const motion=createMotionVideos(s.env,{now:()=>time,fetcher:async(u,o)=>{if(u===url){calls++;return calls===1?new Response('busy',{status:503}):response();}return s.fetcher(u,o);}});
 assert.equal((await motion.enqueue(id,'123')).state,'source-fetch-pending');assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM video_jobs').get().n,0);assert.equal((await motion.enqueue(id,'123')).state,'source-fetch-pending');assert.equal(calls,1);
 time+=300001;const r=await motion.step();assert.equal(r.state,'motion-source-retry');assert.equal(r.outcome,'motion-narration');assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM video_jobs').get().n,1);assert.equal(s.db.native.prepare("SELECT COUNT(*) AS n FROM runtime WHERE key LIKE 'video_source_pending:%'").get().n,0);assert.equal(calls,2);
});
