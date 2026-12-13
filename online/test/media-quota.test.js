import test from 'node:test';
import assert from 'node:assert/strict';
import {setup,NOW} from './helpers.js';
import {quotaAwareEnv,hfFailure,hfPool,retryInstant,mediaQuotaStatus} from '../src/media-quota.js';
import {hfAccount} from '../src/hf-images.js';
import {synthesizeNarration} from '../src/news-narration.js';
import {CPU_SPEECH_SPACE,submitSpeech,pollSpeech} from '../src/hf-speech.js';
import {createImages} from '../src/image-providers.js';
const event='a'.repeat(32),wav=new Uint8Array([82,73,70,70,0,0,0,0,87,65,86,69,...Array(130).fill(0)]);

test('a daily Neuron failure blocks every CF modality and expires at UTC reset',async()=>{
 const s=setup();let count=0,now=NOW;
 s.env.AI={run:async()=>{if(++count===1)throw Error('You have exceeded your daily free allocation');return{};}};
 const env=quotaAwareEnv(s.env,{now:()=>now});
 await assert.rejects(env.AI.run('image',{}));await assert.rejects(env.AI.run('speech',{}),/shared-neuron-quota/);assert.equal(count,1);
 now+=86400000;await env.AI.run('text',{});assert.equal(count,2);
});
test('temporary rate limiting never masquerades as an exhausted daily allocation',async()=>{
 const s=setup();let calls=0;s.env.AI={run:async()=>{if(++calls===1)throw Object.assign(Error('Too many requests'),{status:429});return{};}};
 const env=quotaAwareEnv(s.env,{now:()=>NOW});await assert.rejects(env.AI.run('image',{}));await env.AI.run('speech',{});assert.equal(calls,2);
});
test('GPU quota is shared by image, voice and motion, with the reported retry delay',async()=>{
 const s=setup();await hfFailure(s.env,'account',{reason:'GPU quota exceeded. Try again in 00:12:30'},NOW,'z-image-turbo');
 assert.equal((await hfPool(s.env,'account',NOW,'qwen-voice-design')).until,NOW+751000);
 assert.ok(await hfPool(s.env,'account',NOW,'wan-video'));assert.equal(await hfPool(s.env,'account',NOW+752000),null);
 assert.equal(retryInstant('Try again in 00:00:00',NOW),NOW+60000);
});
test('one broken model does not disable an independent model or the entire GPU pool',async()=>{
 const s=setup();await hfFailure(s.env,'account',{reason:'model unavailable'},NOW,'wan-video');
 assert.ok(await hfPool(s.env,'account',NOW,'wan-video'));assert.equal(await hfPool(s.env,'account',NOW,'z-image-turbo'),null);
});
test('failed account verification never silently switches a configured identity to anonymous',async()=>{
 const s=setup({HF_SPACES_TOKEN:'private-fixture'});let calls=0;
 const fetcher=async()=>{calls++;if(calls===1)throw Error('temporary network failure');return Response.json({type:'user',isPro:false});};
 const failed=await hfAccount(s.env,fetcher,NOW);assert.equal(failed.usable,false);assert.equal(failed.identity,'account');
 await hfAccount(s.env,fetcher,NOW+1000);assert.equal(calls,1);
 assert.equal((await hfAccount(s.env,fetcher,NOW+300001)).usable,true);assert.equal(calls,2);
});
test('CPU speech is Spanish, fixed-host, bounded, and never receives the HF account token',async()=>{
 const calls=[],file=CPU_SPEECH_SPACE+'/gradio_api/file=/tmp/gradio/'+'b'.repeat(64)+'/audio.wav';
 const fetcher=async(url,o={})=>{calls.push({url,o});if(o.method==='POST')return Response.json({event_id:event});if(url.endsWith(event))return new Response('event: complete\ndata: '+JSON.stringify([{url:file}])+'\n\n');return new Response(wav);};
 const request=await submitSpeech('Esta es una noticia explicada en español.',{backend:'kokoro-cpu',token:'private-fixture',fetcher});
 assert.equal(request.provider,'kokoro-cpu');assert.equal((await pollSpeech(request,{fetcher,token:'private-fixture'})).state,'ready');
 assert.deepEqual(JSON.parse(calls[0].o.body).data.slice(1),['em_alex',1]);assert.ok(calls.every(x=>x.url.startsWith(CPU_SPEECH_SPACE)&&!x.o.headers['x-hf-authorization']));
 await assert.rejects(pollSpeech({...request,provider:'untrusted'},{fetcher}),/provider/);
});
test('an exhausted GPU pool selects CPU voice without another GPU request or CF call',async()=>{
 const s=setup({VIDEO_CPU_VOICE_ENABLED:'true'});await hfFailure(s.env,'anonymous',{reason:'GPU quota exceeded'},Date.now(),'images');
 let submitted=0;const fetcher=async(url,o={})=>{assert.ok(url.startsWith(CPU_SPEECH_SPACE));if(o.method==='POST'){submitted++;return Response.json({event_id:event});}if(url.endsWith(event))return new Response('event: complete\ndata: '+JSON.stringify([{url:CPU_SPEECH_SPACE+'/gradio_api/file=/tmp/gradio/'+'b'.repeat(64)+'/voice.wav'}])+'\n\n');return new Response(wav);};
 const selected=[];const bytes=await synthesizeNarration(s.env,'La noticia se explica con una voz continua.','qwen-natural-es',{fetcher,connection:async(env,run,origin)=>{assert.equal(origin,CPU_SPEECH_SPACE);return run(fetcher);},onProvider:async name=>selected.push(name)});
 assert.equal(bytes.length,wav.length);assert.equal(submitted,1);assert.deepEqual(selected,['kokoro-alex-es']);
});
test('quota status distinguishes reserved calls from unknown remaining balances and excludes credentials',async()=>{
 const s=setup({HF_SPACES_TOKEN:'private-fixture',VIDEO_CPU_VOICE_ENABLED:'true'}),status=await mediaQuotaStatus(s.env,NOW);
 assert.equal(status.pools[0].remaining,null);assert.equal(status.pools[1].remaining,null);assert.ok(status.routes.voice.includes('kokoro-spanish-cpu'));
 assert.doesNotMatch(JSON.stringify(status),/private-fixture/);assert.match(status.note,/not provider quota balances/);
});

test('a timed out Horde queue does not remain waiting forever or submit again before its safety window',async()=>{
 const s=setup({DAILY_VISUAL_LIMIT:'0',HF_SPACES_ENABLED:'false',HORDE_ENABLED:'true',DAILY_HORDE_LIMIT:'2'}),id='d'.repeat(32);let clock=NOW,posts=0;
 s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) VALUES(?,?,?,'Fixture','https://example.test',?,100,'Talks resume','approved',?)").run(id,id,'Europe trade talks',NOW,NOW);
 const images=createImages(s.env,{now:()=>clock,fetcher:async(url,o={})=>{if(o.method==='POST'){posts++;return Response.json({id:'a'.repeat(8)+'-aaaa-aaaa-aaaa-'+'a'.repeat(12)});}return Response.json({});}}),brief={title:'Europe trade talks',sourceTitle:'Europe trade talks',sourceExtract:'Talks resume',prompt:'Editorial photograph of trade talks'};
 assert.equal((await images.next(id,brief)).state,'pending');clock+=121000;assert.equal((await images.next(id,brief)).reason,'horde-timeout');
 assert.equal(s.db.native.prepare('SELECT state FROM channel_images').get().state,'fallback');await images.next(id,brief);assert.equal(posts,1);
 clock+=86400000;await images.next(id,brief);assert.equal(posts,2);
});
