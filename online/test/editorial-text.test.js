import test from'node:test';import assert from'node:assert/strict';
import{setup,NOW}from'./helpers.js';import{generateEditorialText,editorialTextStatus,GROQ_SCRIPT_MODEL,resumeIndependentScripts}from'../src/editorial-text.js';
import{ensureNarrationSchema}from'../src/news-narration.js';
import{createMotionVideos}from'../src/motion-videos.js';
const args={messages:[{role:'system',content:'Guion en español.'},{role:'user',content:'Hechos públicos.'}],response_format:{json_schema:{type:'object'}},temperature:.3,max_tokens:1300};
const connected=()=>{const s=setup({GROQ_API_KEY:'test-private-key',GROQ_FREE_VERIFIED:'true'});return s;};
test('a configured independent text account works while the Cloudflare daily pool is exhausted',async()=>{
 const s=connected();let cf=0;s.env.AI={run:async()=>{cf++;throw Error('cloudflare-shared-neuron-quota');}};
 const r=await generateEditorialText(s.env,args,{fetcher:async(url,o)=>{assert.equal(url,'https://api.groq.com/openai/v1/chat/completions');const b=JSON.parse(o.body);assert.equal(b.model,GROQ_SCRIPT_MODEL);assert.equal(b.response_format.type,'json_object');assert.equal(o.redirect,'manual');return Response.json({choices:[{finish_reason:'stop',message:{content:'{"beats":[]}'}}]});},now:()=>NOW});
 assert.equal(r.provider,'groq-free');assert.equal(cf,0);assert.doesNotMatch(JSON.stringify(editorialTextStatus(s.env)),/test-private-key/);
});
test('disabled or unverified integrations make no external request',async()=>{
 for(const flags of[{}, {GROQ_API_KEY:'test-private-key'},{GROQ_FREE_VERIFIED:'true'}]){const s=setup(flags);s.env.AI={run:async()=>({response:'{}'})};const r=await generateEditorialText(s.env,args,{fetcher:async()=>{assert.fail('unverified account');}});assert.equal(r.provider,'cloudflare');assert.deepEqual(editorialTextStatus(s.env).routes,['cloudflare']);}
});
test('a rate limit falls through immediately, persists the retry time and skips the blocked route',async()=>{
 const s=connected();let groq=0,cf=0;s.env.AI={run:async()=>{cf++;return{response:'{}'};}};const options={fetcher:async()=>{groq++;return new Response('',{status:429,headers:{'retry-after':'120'}});},now:()=>NOW};
 assert.equal((await generateEditorialText(s.env,args,options)).provider,'cloudflare');assert.equal((await generateEditorialText(s.env,args,options)).provider,'cloudflare');assert.equal(groq,1);assert.equal(cf,2);
 s.env.AI={run:async()=>{throw Object.assign(Error('quota'),{retryAt:NOW+86400000});}};await assert.rejects(generateEditorialText(s.env,args,options),e=>e.message==='editorial-text-providers-wait'&&e.retryAt===NOW+120000);
});
test('authentication errors and truncated responses preserve Cloudflare fallback and do not expose response bodies',async()=>{
 for(const response of[new Response('secret details',{status:401}),Response.json({choices:[{finish_reason:'length',message:{content:'partial'}}]})]){const s=connected();s.env.AI={run:async()=>({response:'{}'})};assert.equal((await generateEditorialText(s.env,args,{fetcher:async()=>response,now:()=>NOW})).provider,'cloudflare');const c=s.db.native.prepare("SELECT value FROM runtime WHERE key='editorial_text_circuit:groq'").get();assert.doesNotMatch(c.value,/secret details/);}
});
test('a provider redirect is never followed with the account key and immediately uses the other route',async()=>{
 const s=connected();let calls=0;s.env.AI={run:async()=>({response:'{}'})};const r=await generateEditorialText(s.env,args,{fetcher:async(url,o)=>{calls++;assert.equal(url,'https://api.groq.com/openai/v1/chat/completions');assert.equal(o.redirect,'manual');return new Response('',{status:302,headers:{Location:'https://unrelated.invalid/collect'}});},now:()=>NOW});assert.equal(r.provider,'cloudflare');assert.equal(calls,1);
});
test('a complete but invalid script is rejected before speech and falls through to the other text provider',async()=>{
 const s=connected();let checks=0;s.env.AI={run:async()=>({response:'valid'})};const r=await generateEditorialText(s.env,args,{fetcher:async()=>Response.json({choices:[{finish_reason:'stop',message:{content:'invented facts'}}]}),validateResponse:r=>{checks++;if(r.response==='invented facts')throw Error('script-number');return{checked:true};},now:()=>NOW});assert.equal(r.provider,'cloudflare');assert.equal(r.validated.checked,true);assert.equal(checks,2);
});
test('a story-specific script rejection keeps its repair feedback when the other provider is unavailable',async()=>{
 const s=connected(),draft={beats:[]};s.env.AI={run:async()=>{throw Error('cloudflare-shared-neuron-quota');}};
 await assert.rejects(generateEditorialText(s.env,args,{fetcher:async()=>Response.json({choices:[{finish_reason:'stop',message:{content:'invented facts'}}]}),validateResponse:()=>{throw Object.assign(Error('script-grounding'),{draft,beatIndex:0});},now:()=>NOW}),e=>e.message==='script-grounding'&&e.draft===draft&&e.beatIndex===0);
 assert.equal(s.db.native.prepare("SELECT COUNT(*) AS n FROM runtime WHERE key='editorial_text_circuit:groq'").get().n,0);
});
test('connecting an independent route wakes an unsubmitted script without resetting quota, attempts or an accepted voice',async()=>{
 const s=connected();await ensureNarrationSchema(s.env.DB);
 for(const [id,accepted]of[['a',false],['b',true]]){const key=id.repeat(32);s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,created_at) VALUES(?,?,'Fixture','Fixture','https://example.test',?,1,'Fixture',?)").run(key,key,NOW,NOW);s.db.native.prepare("INSERT INTO video_jobs(story_id,state,delivery,kit,plan,error,lease_until,created_at,updated_at,attempts) VALUES(?,'motion-narration','sent','{}','{}','cloudflare-shared-neuron-quota',?,?,?,2)").run(key,NOW+86400000,NOW,NOW);s.db.native.prepare("INSERT INTO news_narration(story_id,state,updated_at) VALUES(?,'script-wait',?)").run(key,NOW);if(accepted)s.db.native.prepare('INSERT INTO narration_requests(story_id,request,updated_at) VALUES(?,?,?)').run(key,'{"event_id":"accepted"}',NOW);}
 s.db.native.prepare('INSERT INTO runtime VALUES(?,?)').run('cloudflare_exhausted:2026-12-01','true');assert.equal(await resumeIndependentScripts(s.env,NOW),true);assert.equal(s.db.native.prepare('SELECT lease_until FROM video_jobs WHERE story_id=?').get('a'.repeat(32)).lease_until,0);assert.equal(s.db.native.prepare('SELECT lease_until FROM video_jobs WHERE story_id=?').get('b'.repeat(32)).lease_until,NOW+86400000);assert.equal(s.db.native.prepare('SELECT MIN(attempts) AS n FROM video_jobs').get().n,2);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM narration_requests').get().n,1);assert.equal(s.db.native.prepare("SELECT value FROM runtime WHERE key='cloudflare_exhausted:2026-12-01'").get().value,'true');
});
test('the production queue selects a Cloudflare-waiting script as soon as the independent route is connected',async()=>{
 const s=connected();Object.assign(s.env,{VIDEO_ENABLED:'true',MEDIA_ENABLED:'true',PIPELINE_ENABLED:'true',VIDEO_NARRATION_ENABLED:'true',VIDEO_CREATOR_ENABLED:'true'});await ensureNarrationSchema(s.env.DB);const id='c'.repeat(32);
 s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) VALUES(?,?,'Bitcoin falls as markets react','Fixture','https://example.test',?,100,'Bitcoin fell during the morning. Investors sold during the session.','approved',?)").run(id,id,NOW,NOW);
 const kit={title:'Bitcoin cae',source:{name:'Fixture',url:'https://example.test'},quality:{ready:true},slides:[{title:'Bitcoin cae',body:'Bitcoin cae durante la sesión.'},{title:'El mercado',body:'Los inversores vendieron durante la sesión.'}]};s.db.native.prepare('INSERT INTO runtime VALUES(?,?)').run('channel_social_kit:'+id+':tiktok',JSON.stringify(kit));
 let calls=0;const m=createMotionVideos(s.env,{fetcher:s.fetcher,now:()=>NOW,narration:{next:async()=>{calls++;return{state:'script-ready'};}}}),job=await m.enqueue(id);
 s.db.native.prepare("INSERT INTO news_narration(story_id,state,error,updated_at) VALUES(?,'script-wait','cloudflare-shared-neuron-quota',?)").run(job.id,NOW);s.db.native.prepare("UPDATE video_jobs SET error='cloudflare-shared-neuron-quota',lease_until=? WHERE story_id=?").run(NOW+86400000,job.id);
 const result=await m.step();assert.equal(calls,1);assert.equal(result.state,'motion-narration');
});
