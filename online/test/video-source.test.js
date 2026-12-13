import test from'node:test';import assert from'node:assert/strict';
import{creatorSourceKit}from'../src/video-source.js';import{creatorPlan,validateCreatorScript,CREATOR_WRITING_VERSION}from'../src/creator-script.js';
import{setup,NOW}from'./helpers.js';import{createNarration,ensureNarrationSchema}from'../src/news-narration.js';
const story={title:'Bitcoin bounces above $61,000 after worst month since 2022 as ETF outflows hit ninth day',snippet:'Bitcoin (BTC) advanced 2.6% since midnight UTC, rebounding from an overnight low near $57,800 as leverage returns and stocks barely move.',source:'Fixture',source_url:'https://example.test/bitcoin',published_at:1796125395000,editorial:{headline:'Bitcoin rebota sobre los 61.000 dólares'}};
const blocked={title:story.editorial.headline,quality:{ready:false,issues:['insufficient-distinct-facts','mobile-copy-needs-edit']},slides:[{title:story.editorial.headline,body:''}]};
test('a narrated video uses original source evidence when the carousel cannot fit its text',()=>{
 const kit=creatorSourceKit(story,blocked),plan=creatorPlan(story,kit);
 assert.equal(kit.videoEvidence.basis,'original-headline-and-excerpt');assert.deepEqual(kit.slides.map(s=>s.body),[story.title,story.snippet]);assert.equal(plan.scenes.length,3);assert.equal(blocked.quality.ready,false);assert.equal(kit.source.url,story.source_url);assert.ok(plan.scenes.some(s=>s.detail.includes('2.6%')));
});
test('a valid existing carousel keeps its evidence and identity without another request',()=>{const kit={quality:{ready:true,issues:[]},slides:[{title:'Bitcoin rebota',body:'El dato aprobado'},{title:'Flujos ETF',body:'El contexto aprobado'}]};assert.equal(creatorSourceKit(story,kit),kit);});
test('missing, repeated, promotional and filler excerpts cannot invent video evidence',()=>{
 for(const snippet of['',story.title,'Every weekday, the Investing Club releases a newsletter with actionable updates for its subscribers.','Comprueba el alcance del anuncio, su fecha y las actualizaciones de la fuente.'])assert.throws(()=>creatorSourceKit({...story,snippet},blocked),/video-source-insufficient/);
});

const returned=()=>({beats:[{voice:'Bitcoin subió a $61,000',headline:'Alza de Bitcoin',evidenceIds:['source.t0']},{voice:'El precio avanzó 2.6% desde la medianoche UTC, después de un mínimo nocturno cerca de $57,800',headline:'Avance de precio',evidenceIds:['source.e0']},{voice:'Después de su peor mes desde 2022, con saldos de ETF que registran su noveno día de salida',headline:'Tendencia de Bitcoin',evidenceIds:['source.t0']}]});
test('a short factual opening does not force filler while number and evidence guards still apply',()=>{
 const plan=creatorPlan(story,creatorSourceKit(story,blocked)),draft=returned();assert.equal(validateCreatorScript(story,plan,draft,{fresh:true}).beats[0].voice,'Bitcoin subió a $61,000.');
 draft.beats[0].voice='Bitcoin subió a $99,000';assert.throws(()=>validateCreatorScript(story,plan,draft,{fresh:true}),/script-number/);draft.beats[0].voice='Bitcoin subió hoy';assert.throws(()=>validateCreatorScript(story,plan,draft,{fresh:true}),/script-length/);
});
test('a recovered draft resumes factual review without regenerating or resetting telemetry',async()=>{
 const s=setup(),id='1'.repeat(32),plan=creatorPlan(story,creatorSourceKit(story,blocked));
 s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) VALUES(?,?,?,?,?,?,100,?,'approved',?)").run(id,id,story.title,story.source,story.source_url,NOW,story.snippet,NOW);
 await ensureNarrationSchema(s.env.DB);s.db.native.prepare("INSERT INTO news_narration(story_id,state,speaker,error,updated_at) VALUES(?,'script-wait','qwen-natural-es','script-budget',?)").run(id,NOW);
 s.db.native.prepare('INSERT INTO narration_budget(day,scripts) VALUES(?,6)').run(new Date(NOW).toISOString().slice(0,10));
 for(const[key,value]of[['narration_script_feedback:'+id,{reason:'script-length',draft:returned()}],['narration_retry:'+id,NOW+86400000]])s.db.native.prepare('INSERT INTO runtime(key,value) VALUES(?,?)').run(key,JSON.stringify(value));
 let calls=0;s.env.AI={run:async(model,args)=>{calls++;assert.equal(args.temperature,0);assert.ok(JSON.parse(args.messages[1].content).beats);return{response:{supported:true,issues:[]}};}};const voice=createNarration(s.env,{now:()=>NOW});
 assert.equal((await voice.material(id)).validationFeedback.reason,'script-length');assert.deepEqual(await voice.next(id,story,plan),{state:'script-ready',reused:true,source:'revalidated-response'});assert.equal(calls,1);assert.equal(s.db.native.prepare('SELECT scripts FROM narration_budget').get().scripts,7);
 const row=await voice.material(id);assert.equal(row.state,'voice');assert.equal(row.error,null);assert.equal(row.script.writingPolicy,CREATOR_WRITING_VERSION);assert.equal(row.script.grounding.version,'evidence-review-v1');assert.equal(row.validationFeedback,undefined);assert.equal(row.mp3,null);
});
test('local recovery never authorises speech when the mandatory fact review rejects the draft',async()=>{
 const s=setup(),id='2'.repeat(32),plan=creatorPlan(story,creatorSourceKit(story,blocked));
 s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) VALUES(?,?,?,?,?,?,100,?,'approved',?)").run(id,id,story.title,story.source,story.source_url,NOW,story.snippet,NOW);
 await ensureNarrationSchema(s.env.DB);s.db.native.prepare("INSERT INTO news_narration(story_id,state,speaker,error,updated_at) VALUES(?,'script','qwen-natural-es','script-length',?)").run(id,NOW);
 s.db.native.prepare('INSERT INTO runtime(key,value) VALUES(?,?)').run('narration_script_feedback:'+id,JSON.stringify({reason:'script-length',draft:returned()}));
 let reviews=0;s.env.AI={run:async(model,args)=>{reviews++;assert.equal(args.temperature,0);assert.ok(JSON.parse(args.messages[1].content).beats);return{response:{supported:false,issues:[{beat:0,reason:'La evidencia no respalda esa relación.'}]}};}};
 const voice=createNarration(s.env,{now:()=>NOW,speak:()=>{throw Error('must not synthesise');}}),result=await voice.next(id,story,plan),row=await voice.material(id);
 assert.equal(result.state,'script-retry');assert.equal(result.reason,'script-grounding');assert.equal(reviews,1);assert.equal(row.script,null);assert.equal(row.mp3,null);assert.equal(row.validationFeedback.reason,'script-grounding');
});
