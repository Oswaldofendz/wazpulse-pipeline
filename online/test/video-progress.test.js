import test from 'node:test';
import assert from 'node:assert/strict';
import{videoRequestText}from'../src/video-progress.js';
import {setup,NOW} from './helpers.js';

test('an uncertain initial notice is distinguished from a finished video whose delivery was not confirmed',()=>{assert.match(videoRequestText({delivery:'uncertain',error:'motion-draft-unconfirmed'}),/todavía no hay un vídeo terminado confirmado/);assert.match(videoRequestText({delivery:'uncertain',error:'video-delivery-unconfirmed'}),/El vídeo está terminado/);});
import {videoProgress,videoProgressText,videoPhase} from '../src/video-progress.js';
import worker from '../src/worker.js';

test('video status names the actual stage and distinguishes a script cap from GPU quota',()=>{
 const script=videoProgressText({phase:'script',reason:'script-budget',until:NOW+60000});assert.match(script,/límite de guiones de hoy del bot/);assert.doesNotMatch(script,/cuota agotada/);
 const gpu=videoProgressText({phase:'clips',reason:'shared-gpu-quota',ready:2,total:5,until:NOW+60000});assert.match(gpu,/proveedor indicó una cuota agotada/);assert.match(gpu,/2\/5/);
 assert.equal(videoPhase('alignment-budget'),'alignment');assert.equal(videoPhase('voice-budget'),'voice');assert.equal(videoPhase(null,'motion-encoding'),'encoding');assert.equal(videoPhase(null,'review'),'review');
 assert.equal(videoPhase('motion-daily-cap','motion-narration'),'script');
});
test('unchanged progress edits once, new progress edits again, and delivered video is protected',async()=>{
 const s=setup(),texts=[],reporter=videoProgress(s.env,{edit:async(id,text)=>{texts.push(text);}}),job={story_id:'e'.repeat(32),draft_message:'123',delivery:'sent'};
 await reporter.report(job,{phase:'clips',ready:1,total:5});await reporter.report(job,{phase:'clips',ready:1,total:5});assert.equal(texts.length,1);
 await reporter.report(job,{phase:'clips',ready:2,total:5});assert.equal(texts.length,2);
 await reporter.report({...job,file_id:'delivered'},{phase:'encoding'});assert.equal(texts.length,2);
});
test('a lost progress edit can retry without recording a false successful notification',async()=>{
 const s=setup();let edits=0;const reporter=videoProgress(s.env,{edit:async()=>{if(++edits===1)throw Error('temporary failure');}}),job={story_id:'f'.repeat(32),draft_message:'123',delivery:'sent'};
 assert.equal(await reporter.report(job,{phase:'voice'}),false);assert.equal(s.db.native.prepare("SELECT COUNT(*) AS n FROM runtime WHERE key LIKE 'video_progress:%'").get().n,0);
 assert.equal(await reporter.report(job,{phase:'voice'}),true);assert.equal(edits,2);
});
test('the video queue diagnostic remains private',async()=>{const s=setup();assert.equal((await worker.fetch(new Request('https://test/admin/video-status'),s.env,{})).status,401);});
