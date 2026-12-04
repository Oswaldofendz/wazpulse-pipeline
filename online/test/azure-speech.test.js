import test from 'node:test';
import assert from 'node:assert/strict';
import {setup,NOW} from './helpers.js';
import {azureSpeechEnabled,azureSpeechStatus,synthesizeAzureSpeech,jorgeSsml,JORGE_SPEAKER,AZURE_RESERVED_CHARACTER_LIMIT} from '../src/azure-speech.js';
import {synthesizeNarration} from '../src/news-narration.js';
import {creatorPlan} from '../src/creator-script.js';
import {mediaQuotaStatus} from '../src/media-quota.js';

const config={AZURE_SPEECH_ENABLED:'true',AZURE_SPEECH_F0_VERIFIED:'true',AZURE_SPEECH_SKU:'F0',AZURE_SPEECH_KEY:'private-fixture-key-never-log',AZURE_SPEECH_REGION:'westeurope'};
const text='Tesla y SpaceX todavía no han cerrado un acuerdo de fusión.';
const audio=new Uint8Array([73,68,51,...Array(120).fill(0)]);
test('Jorge requires a connected, explicitly verified F0 resource, not just a stored key',()=>{
 assert.equal(azureSpeechEnabled(config),true);
 for(const change of [{AZURE_SPEECH_ENABLED:'false'},{AZURE_SPEECH_F0_VERIFIED:'false'},{AZURE_SPEECH_KEY:''},{AZURE_SPEECH_SKU:'S0'},{AZURE_SPEECH_REGION:'westeurope.example.test/path'}])assert.equal(azureSpeechEnabled({...config,...change}),false);
});
test('news text is escaped inside fixed native Spanish SSML with no second speed or style change',()=>{
 const ssml=jorgeSsml('Tesla & SpaceX <audio src="https://example.test"> siguen negociando.');
 assert.match(ssml,/es-MX-JorgeNeural/);assert.match(ssml,/Tesla &amp; SpaceX &lt;audio/);assert.ok(!ssml.includes('<audio'));assert.ok(!ssml.includes('prosody'));assert.ok(!ssml.includes('express-as'));
 for(const invalid of ['',null,'x'.repeat(1101),'Una noticia con un control \u0000 inesperado.'])assert.throws(()=>jorgeSsml(invalid),/voice-input/);
});
test('Jorge sends one bounded authenticated request to the regional Microsoft host and records the actual voice',async()=>{
 const s=setup(config);let calls=0,selected;
 const result=await synthesizeAzureSpeech(s.env,text,{now:()=>NOW,onProvider:async v=>{selected=v;},fetcher:async(url,o)=>{
  calls++;assert.equal(url,'https://westeurope.tts.speech.microsoft.com/cognitiveservices/v1');assert.equal(o.redirect,'manual');assert.equal(o.headers['Ocp-Apim-Subscription-Key'],config.AZURE_SPEECH_KEY);assert.equal(o.headers['X-Microsoft-OutputFormat'],'audio-24khz-96kbitrate-mono-mp3');assert.equal(o.body,jorgeSsml(text));return new Response(audio);
 }});
 assert.deepEqual(result,audio);assert.equal(selected,JORGE_SPEAKER);assert.equal(calls,1);
 const status=await azureSpeechStatus(s.env,NOW);assert.equal(status.reservedCharacters,jorgeSsml(text).length);assert.equal(status.remaining,null);assert.ok(!JSON.stringify(status).includes(config.AZURE_SPEECH_KEY));
});
test('parallel reservations cannot cross the conservative monthly allowance and old months do not block a new one',async()=>{
 const s=setup(config),size=jorgeSsml(text).length;let calls=0,instant=NOW;
 s.db.native.prepare('INSERT INTO runtime(key,value) VALUES(?,?)').run('azure_speech_reserved:2026-10',String(AZURE_RESERVED_CHARACTER_LIMIT-size));
 const options={now:()=>instant,fetcher:async()=>{calls++;return new Response(audio);}},results=await Promise.allSettled([synthesizeAzureSpeech(s.env,text,options),synthesizeAzureSpeech(s.env,text,options)]);
 assert.equal(results.filter(r=>r.status==='fulfilled').length,1);assert.equal(calls,1);assert.equal(results.find(r=>r.status==='rejected').reason.message,'azure-voice-reserved-quota');
 assert.equal((await azureSpeechStatus(s.env,NOW)).reservedCharacters,AZURE_RESERVED_CHARACTER_LIMIT);
 instant=Date.parse('2026-11-01T00:00:00Z');await synthesizeAzureSpeech(s.env,text,options);assert.equal(calls,2);assert.equal((await azureSpeechStatus(s.env,instant)).reservedCharacters,size);
});
test('rate limiting respects Retry-After without pretending that every 429 exhausts the whole month',async()=>{
 const s=setup(config);let calls=0;
 const options={now:()=>NOW,fetcher:async()=>{calls++;return new Response('rate limited',{status:429,headers:{'retry-after':'120'}});}};
 await assert.rejects(synthesizeAzureSpeech(s.env,text,options),e=>e.canFallback&&e.retryAt===NOW+120000&&e.status===429);
 await assert.rejects(synthesizeAzureSpeech(s.env,text,options),/azure-voice-http-429/);assert.equal(calls,1);assert.equal((await azureSpeechStatus(s.env,NOW)).reservedCharacters,jorgeSsml(text).length);
});
test('uncertain requests preserve reservations, suppress immediate retries, and redact provider errors',async()=>{
 const s=setup(config);let calls=0;
 const options={now:()=>NOW,fetcher:async()=>{calls++;throw Error(config.AZURE_SPEECH_KEY);}};
 await assert.rejects(synthesizeAzureSpeech(s.env,text,options),e=>e.canFallback===false&&e.retryAt===NOW+86400000&&!e.message.includes(config.AZURE_SPEECH_KEY));
 await assert.rejects(synthesizeAzureSpeech(s.env,text,options),/azure-voice-network/);assert.equal(calls,1);assert.equal((await azureSpeechStatus(s.env,NOW)).reservedCharacters,jorgeSsml(text).length);
});
test('redirects and invalid or oversized audio cannot be accepted as a Jorge narration',async()=>{
 for(const response of [()=>new Response(null,{status:302,headers:{Location:'https://example.test'}}),()=>new Response('not an audio file'),()=>new Response(new Uint8Array(1000001))]){
  const s=setup(config);let selected=false;
  await assert.rejects(synthesizeAzureSpeech(s.env,text,{now:()=>NOW,fetcher:async()=>response(),onProvider:async()=>{selected=true;}}),/azure-voice-(http-302|format|size)/);assert.equal(selected,false);
 }
});
test('a confirmed Azure rejection falls through to the existing independent route and labels the actual voice honestly',async()=>{
 const s=setup(config);let requests=0,cf=0,selected;
 s.env.AI={run:async(model,args)=>{cf++;assert.equal(args.speaker,'nestor');return audio;}};
 const result=await synthesizeNarration(s.env,text,JORGE_SPEAKER,{fetcher:async()=>{requests++;return new Response(null,{status:429});},onProvider:async name=>{selected=name;}});
 assert.deepEqual(result,audio);assert.equal(requests,1);assert.equal(cf,1);assert.equal(selected,'nestor');
});
test('new plans use Jorge and one 1.25x profile only when F0 is connected, while earlier plans remain unchanged',()=>{
 const story={title:'Tesla merger negotiations with SpaceX',snippet:'Shareholders would need to approve the proposed merger.'},kit={slides:[{title:'Tesla y SpaceX',body:'Las empresas negocian un acuerdo.'},{title:'La aprobación',body:'Los accionistas tendrían que aprobarlo.'}]};
 const previous=creatorPlan(story,kit),current=creatorPlan(story,kit,config);
 assert.equal(previous.voice,'native-es-es');assert.equal(previous.voiceDelivery.tempo,1.07);assert.equal(current.voice,JORGE_SPEAKER);assert.deepEqual(current.voiceDelivery,{version:'news-tempo-v1',tempo:1.25});assert.equal(current.targetSeconds,current.scenes.length*8.5/1.25);
 assert.equal(creatorPlan(story,kit,{...config,AZURE_SPEECH_F0_VERIFIED:'false'}).voice,previous.voice);
});
test('quota status distinguishes the chosen voice from a connection still pending and never exposes a key',async()=>{
 const s=setup(),pending=await mediaQuotaStatus(s.env,NOW);assert.equal(pending.voicePreference.name,'Jorge');assert.equal(pending.voicePreference.tempo,1.25);assert.equal(pending.voicePreference.connectionPending,true);assert.ok(!pending.routes.voice.includes('azure-speech-jorge'));
 Object.assign(s.env,config);const enabled=await mediaQuotaStatus(s.env,NOW);assert.equal(enabled.routes.voice[0],'azure-speech-jorge');assert.equal(enabled.voicePreference.connectionPending,false);assert.ok(!JSON.stringify(enabled).includes(config.AZURE_SPEECH_KEY));
});
