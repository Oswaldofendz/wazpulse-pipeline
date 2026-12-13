import test from'node:test';import assert from'node:assert/strict';import{setup,NOW}from'./helpers.js';import{videoLab}from'../src/video-lab.js';import{createMotionVideos}from'../src/motion-videos.js';import{createVideos}from'../src/videos.js';
import{ensureNarrationSchema}from'../src/news-narration.js';
import{SCRIPT_GUARDS}from'../src/script-quality.js';

test('earnings lab is separate, keeps approved Jorge and never replaces earlier samples',async()=>{
 const s=setup({VIDEO_LAB_ENABLED:'true',EDGE_VOICE_ENABLED:'true',EDGE_VOICE_CLOUD_VERIFIED:'true',EDGE_VOICE_SPEAKER:'edge-jorge-flow-es-mx'}),old=await videoLab(s.env,{variant:'after'}),quality=await videoLab(s.env,{variant:'quality'});
 assert.notEqual(old.id,quality.id);const row=s.db.native.prepare('SELECT plan,delivery FROM video_jobs WHERE story_id=?').get(quality.id),plan=JSON.parse(row.plan);
 assert.equal(row.delivery,'sample');assert.equal(plan.scriptGuards,SCRIPT_GUARDS);assert.equal(plan.scriptPolicy,'conversational-news-v13');assert.equal(plan.voice,'edge-jorge-flow-es-mx');assert.equal(plan.audioPolish,undefined);assert.equal(plan.reelArt.demo,true);assert.equal(plan.lab.fixture,'earnings-demo-v2');
 assert.equal((await videoLab(s.env,{variant:'quality'})).id,quality.id);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM video_jobs').get().n,2);
});
test('earnings footage comparison copies only its own completed source and keeps narration byte-identical',async()=>{
 const s=setup({VIDEO_LAB_ENABLED:'true'});assert.equal((await videoLab(s.env,{variant:'quality-footage'})).state,'source-sample-required');
 const source=await videoLab(s.env,{variant:'quality'});await ensureNarrationSchema(s.env.DB);s.db.native.prepare("UPDATE video_jobs SET state='ready' WHERE story_id=?").run(source.id);
 const audio=new Uint8Array([255,251,2,3]),script=JSON.stringify({text:'Narración de prueba',beats:[]}),timing=JSON.stringify({words:[]});s.db.native.prepare("INSERT INTO news_narration(story_id,state,script,mp3,timing,speaker,updated_at) VALUES(?,'ready',?,?,?,'edge-jorge-flow-es-mx',?)").run(source.id,script,audio,timing,NOW);
 const copy=await videoLab(s.env,{variant:'quality-footage'}),row=s.db.native.prepare('SELECT * FROM news_narration WHERE story_id=?').get(copy.id),plan=JSON.parse(s.db.native.prepare('SELECT plan FROM video_jobs WHERE story_id=?').get(copy.id).plan);
 assert.equal(copy.reusedNarration,true);assert.equal(plan.lab.source,source.id);assert.equal(plan.lab.variant,'quality-footage');assert.equal(row.script,script);assert.equal(row.timing,timing);assert.deepEqual(row.mp3,audio);assert.equal(row.speaker,'edge-jorge-flow-es-mx');
});
test('comparison jobs are explicit, idempotent and excluded from normal processing and Telegram delivery',async()=>{
 const s=setup({VIDEO_ENABLED:'true',MEDIA_ENABLED:'true',VIDEO_NARRATION_ENABLED:'true',VIDEO_CREATOR_ENABLED:'true',VIDEO_LAB_ENABLED:'true',EDGE_VOICE_ENABLED:'true',EDGE_VOICE_CLOUD_VERIFIED:'true'});assert.equal((await videoLab({...s.env,VIDEO_LAB_ENABLED:'false'})).state,'disabled');const a=await videoLab(s.env,{variant:'before'}),b=await videoLab(s.env,{variant:'after'});assert.notEqual(a.id,b.id);assert.equal((await videoLab(s.env,{variant:'after'})).id,b.id);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM video_jobs').get().n,2);
 const plan=JSON.parse(s.db.native.prepare('SELECT plan FROM video_jobs WHERE story_id=?').get(b.id).plan);assert.equal(plan.scriptPolicy,'conversational-news-v13');assert.equal(plan.voice,'edge-jorge-balanced-es-mx');assert.equal(plan.reelArt.demo,true);assert.equal((await createMotionVideos(s.env,{fetcher:s.fetcher,now:()=>NOW}).step()).state,'idle');s.db.native.exec("UPDATE video_jobs SET state='ready'");assert.equal((await createVideos(s.env,{fetcher:s.fetcher,now:()=>NOW}).step()).state,'idle');assert.equal(s.state.messages.length,0);
});
test('the footage comparison copies saved script, voice and timing without another AI request',async()=>{
 const s=setup({VIDEO_LAB_ENABLED:'true'});assert.equal((await videoLab(s.env,{variant:'footage'})).state,'source-sample-required');
 const base=await videoLab(s.env,{variant:'after'});await ensureNarrationSchema(s.env.DB);const mp3=new Uint8Array([255,251,1,2]),script=JSON.stringify({text:'La misma narración',beats:[]}),timing=JSON.stringify({words:[]});s.db.native.prepare("UPDATE video_jobs SET state='ready' WHERE story_id=?").run(base.id);s.db.native.prepare("INSERT INTO news_narration(story_id,state,script,mp3,timing,speaker,updated_at) VALUES(?,'ready',?,?,?,'edge-jorge-balanced-es-mx',?)").run(base.id,script,mp3,timing,NOW);
 const result=await videoLab(s.env,{variant:'footage'});assert.equal(result.reusedNarration,true);assert.notEqual(result.id,base.id);const saved=s.db.native.prepare('SELECT * FROM news_narration WHERE story_id=?').get(result.id);assert.equal(saved.script,script);assert.equal(saved.timing,timing);assert.deepEqual(saved.mp3,mp3);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM narration_budget').get().n,0);assert.equal(s.state.messages.length,0);assert.equal((await videoLab(s.env,{variant:'footage'})).id,result.id);
});
test('only the confirmed nullable-clip render failure has a one-time lab repair, preserving attempts',async()=>{
 const s=setup({VIDEO_LAB_ENABLED:'true'}),a=await videoLab(s.env,{variant:'after',temperature:'0.5'});
 s.db.native.prepare("UPDATE video_jobs SET state='blocked',attempts=2,error=? WHERE story_id=?").run("motion-preparation:Cannot read properties of null (reading 'dispose')",a.id);
 const result=await videoLab(s.env,{variant:'after',temperature:'0.5',action:'repair-render'});assert.equal(result.state,'motion-encoding');assert.equal(result.attemptsPreserved,true);assert.equal(s.db.native.prepare('SELECT attempts FROM video_jobs WHERE story_id=?').get(a.id).attempts,2);
 s.db.native.prepare("UPDATE video_jobs SET state='blocked' WHERE story_id=?").run(a.id);assert.equal((await videoLab(s.env,{variant:'after',temperature:'0.5',action:'repair-render'})).state,'repair-not-applicable');
 const b=await videoLab(s.env,{variant:'before'});s.db.native.prepare("UPDATE video_jobs SET state='blocked',error='browser-provider-quota' WHERE story_id=?").run(b.id);assert.equal((await videoLab(s.env,{variant:'before',action:'repair-render'})).state,'repair-not-applicable');
});
