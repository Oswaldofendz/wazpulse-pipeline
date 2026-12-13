import test from 'node:test';
import assert from 'node:assert/strict';
import {readFileSync} from 'node:fs';
import {setup,NOW} from './helpers.js';
import {edgeClientToken} from '../src/vendor/edge-client-v2.js';
import {edgeSsml,requestEdgeAudio,synthesizeEdgeSpeech,edgeSpeechEnabled,EDGE_JORGE_SPEAKER,EDGE_ALVARO_SPEAKER,EDGE_JORGE_FLOW_SPEAKER} from '../src/edge-speech.js';
import {synthesizeNarration,createNarration} from '../src/news-narration.js';
import {validateNarrative} from '../src/news-narrative.js';
import {creatorPlan} from '../src/creator-script.js';
import {mediaQuotaStatus} from '../src/media-quota.js';

const config={EDGE_VOICE_ENABLED:'true',EDGE_VOICE_CLOUD_VERIFIED:'true'},text='Tesla y SpaceX todavía no han cerrado un acuerdo de fusión.',audio=new Uint8Array([73,68,51,...Array(120).fill(0)]);
const frame=(body=audio)=>{const head=Buffer.from('Path:audio\r\nContent-Type:audio/mpeg\r\n'),prefix=Buffer.alloc(2);prefix.writeUInt16BE(head.length);return Buffer.concat([prefix,head,body]);};
class Socket extends EventTarget{
 constructor(run){super();this.run=run;this.sent=[];this.closes=0;}
 accept(){this.accepted=true;}
 send(value){this.sent.push(value);if(value.includes('Path:ssml'))queueMicrotask(()=>this.run(this));}
 close(){this.closes++;}
 message(data){this.dispatchEvent(new MessageEvent('message',{data}));}
}
const metadata=(words=[{word:'Tesla',start:.05,end:.4}])=>'Path:audio.metadata\r\nContent-Type:application/json\r\n\r\n'+JSON.stringify({Metadata:words.map(w=>({Type:'WordBoundary',Data:{Offset:w.start*1e7,Duration:(w.end-w.start)*1e7,text:{Text:w.word}}}))});
const ready=socket=>{socket.message(metadata());socket.message(frame());socket.message('Path:turn.end\r\n\r\n');};
const transport=(run=ready)=>{const ws=new Socket(run),calls=[];return{ws,calls,fetcher:async(url,options)=>{calls.push({url,options});return{status:101,webSocket:ws};}};};

test('continuous Jorge uses the same service with a distinct cached voice identity and no second acceleration',async()=>{
 const s=setup({...config,EDGE_VOICE_SPEAKER:EDGE_JORGE_FLOW_SPEAKER,VIDEO_REFERENCE_DELIVERY_ENABLED:'true'}),t=transport(),selected=[];
 await synthesizeNarration(s.env,text,EDGE_JORGE_FLOW_SPEAKER,{fetcher:t.fetcher,onProvider:v=>selected.push(v)});assert.deepEqual(selected,[EDGE_JORGE_FLOW_SPEAKER]);assert.match(t.ws.sent.at(-1),/JorgeNeural/);assert.match(t.ws.sent.at(-1),/pitch='\+0Hz' rate='\+20%'/);
 assert.match(edgeSsml(text,EDGE_JORGE_SPEAKER),/rate='\+0%'/);assert.notEqual(EDGE_JORGE_FLOW_SPEAKER,EDGE_JORGE_SPEAKER);
 const kit={source:{name:'Fixture'},slides:[{title:'La noticia',body:'Una noticia verificada.'},{title:'El contexto',body:'Un dato concreto.'}]},p=creatorPlan({title:text,snippet:'La presidenta de Tesla dirige las negociaciones.'},kit,s.env);assert.equal(p.voice,EDGE_JORGE_FLOW_SPEAKER);assert.equal(p.voiceDelivery.version,'news-native-v1');assert.equal(p.voiceDelivery.tempo,1);assert.equal(p.speechPauses,'news-flow-v3');assert.ok(Number.isFinite(p.minSeconds));
 const quota=await mediaQuotaStatus(s.env);assert.equal(quota.routes.voice[0],'edge-speech-jorge');assert.equal(quota.independentResources.voice[0].pool,'edge-consumer');assert.equal(quota.voicePreference.nativeRatePercent,20);assert.equal(quota.voicePreference.postStretch,false);assert.equal(quota.voicePreference.tempo,1);assert.equal(quota.voicePreference.targetWpm,undefined);
});

test('reference voice selection is bounded, truthful in status and retains the actual saved speaker',async()=>{
 const s=setup({...config,EDGE_VOICE_SPEAKER:EDGE_ALVARO_SPEAKER,VIDEO_REFERENCE_DELIVERY_ENABLED:'true'}),t=transport(),selected=[];
 assert.match(edgeSsml(text,EDGE_ALVARO_SPEAKER),/es-ES, AlvaroNeural/);assert.throws(()=>edgeSsml(text,'arbitrary-provider-voice'),/input/);
 await synthesizeNarration(s.env,text,EDGE_ALVARO_SPEAKER,{fetcher:t.fetcher,onProvider:voice=>selected.push(voice)});assert.deepEqual(selected,[EDGE_ALVARO_SPEAKER]);assert.match(t.ws.sent.at(-1),/AlvaroNeural/);assert.match(t.ws.sent.at(-1),/pitch='\+0Hz' rate='\+0%'/);
 const kit={source:{name:'Fixture'},slides:[{title:'La noticia',body:'Una noticia verificada.'},{title:'El contexto',body:'Un dato concreto.'}]},plan=creatorPlan({title:text,snippet:'La presidenta de Tesla dirige las negociaciones.'},kit,s.env);assert.equal(plan.voice,EDGE_ALVARO_SPEAKER);assert.equal(plan.voiceDelivery.targetWpm,195);assert.ok(Number.isFinite(plan.minSeconds));assert.equal(plan.visualPace,'news-visual-v3');
 const status=await mediaQuotaStatus(s.env);assert.equal(status.voicePreference.locale,'es-ES');assert.equal(status.voicePreference.targetWpm,195);assert.equal(status.voicePreference.tempo,null);assert.ok(status.routes.voice.includes('edge-speech-alvaro'));assert.equal(status.independentResources.voice[0].speaker,'es-ES-AlvaroNeural');
});

test('Workers protocol matches the pinned Python client vectors, including a five-minute boundary',()=>{
 const vectors=JSON.parse(readFileSync(new URL('./fixtures/edge-client-v2.json',import.meta.url),'utf8'));
 for(const {now,token} of vectors)assert.equal(edgeClientToken(now),token);
 assert.throws(()=>edgeClientToken(NaN),/edge-clock/);
});
test('Jorge uses fixed native voice SSML and escapes news content without applying speed twice',()=>{
 const ssml=edgeSsml('Tesla & SpaceX <audio src="https://example.test"> siguen negociando.');assert.match(ssml,/es-MX, JorgeNeural/);assert.match(ssml,/rate='\+0%'/);assert.match(ssml,/&lt;audio/);assert.ok(!ssml.includes('<audio'));assert.throws(()=>edgeSsml('x'.repeat(1101)),/voice-input/);
 assert.equal(edgeSpeechEnabled(config),true);assert.equal(edgeSpeechEnabled({...config,EDGE_VOICE_CLOUD_VERIFIED:'false'}),false);
});
test('complete audio and native word spans arrive through one pinned connection with no Azure key',async()=>{
 const t=transport(),result=await requestEdgeAudio(text,{fetcher:t.fetcher,now:()=>NOW});
 assert.deepEqual(result.bytes,audio);assert.equal(result.transcript.results.channels[0].alternatives[0].words[0].word,'Tesla');assert.equal(t.ws.accepted,true);assert.equal(t.ws.closes,1);assert.equal(t.calls.length,1);
 const {url,options}=t.calls[0];assert.equal(new URL(url).hostname,'speech.platform.bing.com');assert.equal(options.redirect,'manual');assert.equal(options.headers.Upgrade,'websocket');assert.ok(!('Ocp-Apim-Subscription-Key' in options.headers));assert.equal(t.ws.sent.length,2);assert.match(t.ws.sent[0],/wordBoundaryEnabled":"true"/);
});
test('a disconnect with partial audio is rejected instead of becoming a truncated narration',async()=>{
 const t=transport(s=>{s.message(frame());s.dispatchEvent(new Event('close'));});await assert.rejects(requestEdgeAudio(text,{fetcher:t.fetcher}),e=>e.message==='edge-voice-incomplete'&&e.sent);assert.equal(t.ws.closes,1);
});
test('bad frames, wrong metadata, excessive output and missing completion cannot pass validation',async()=>{
 for(const run of [s=>s.message(new Uint8Array([1])),s=>s.message(frame(new Uint8Array(1000001))),s=>s.message(metadata([{word:'Tesla',start:-1,end:1}])),s=>s.message('Path:turn.end\r\n\r\n')]){
  const t=transport(run);await assert.rejects(requestEdgeAudio(text,{fetcher:t.fetcher}),/edge-voice-(frame|size|metadata|format)/);
 }
 const t=transport(()=>{});await assert.rejects(requestEdgeAudio(text,{fetcher:t.fetcher,timeoutMs:5}),/edge-voice-timeout/);
});
test('the consumer circuit respects rejection and uncertain per-job reservations without an IP or host switch',async()=>{
 const s=setup(config),id='d'.repeat(32);let calls=0;
 const t=transport(socket=>{socket.message(frame());socket.dispatchEvent(new Event('close'));});
 const options={attemptId:id,now:()=>NOW,fetcher:async(...args)=>{calls++;return t.fetcher(...args);}};
 await assert.rejects(synthesizeEdgeSpeech(s.env,text,options),/edge-voice-incomplete/);
 await assert.rejects(synthesizeEdgeSpeech(s.env,text,{...options,now:()=>NOW+61000}),/edge-voice-unconfirmed/);assert.equal(calls,1);
 const stored=JSON.parse(s.db.native.prepare('SELECT value FROM runtime WHERE key=?').get('edge_voice_request:'+id).value);assert.equal(stored.state,'uncertain');assert.equal(stored.until,NOW+86400000);
});
test('a short throttle waits for Jorge while a confirmed outage permits independent voice failover',async()=>{
 const s=setup(config),t=transport();await synthesizeEdgeSpeech(s.env,text,{fetcher:t.fetcher,now:()=>NOW});
 await assert.rejects(synthesizeEdgeSpeech(s.env,text,{fetcher:t.fetcher,now:()=>NOW}),e=>e.message==='edge-voice-throttle'&&e.canFallback===false);
 const other=setup(config);let cf=0,actual,fallback;
 other.env.AI={run:async()=>{cf++;return audio;}};
 const bytes=await synthesizeNarration(other.env,text,EDGE_JORGE_SPEAKER,{fetcher:async()=>new Response(null,{status:429}),onProvider:async v=>{actual=v;},onFallback:detail=>{fallback=detail;}});assert.deepEqual(bytes,audio);assert.equal(cf,1);assert.equal(actual,'nestor');assert.deepEqual(fallback,{provider:'edge-speech',reason:'edge-voice-http-429',status:429,sent:false});
});
test('new creator plans select verified Edge before Azure and status reports the actual configured route',async()=>{
 const s=setup(config),story={title:'Tesla merger negotiations with SpaceX',snippet:'Shareholders would need to approve the proposed merger.'},kit={slides:[{title:'Tesla y SpaceX'},{title:'La aprobación'}]},plan=creatorPlan(story,kit,s.env);
 assert.equal(plan.voice,EDGE_JORGE_SPEAKER);assert.deepEqual(plan.voiceDelivery,{version:'news-tempo-v1',tempo:1.25});const status=await mediaQuotaStatus(s.env,NOW);assert.equal(status.routes.voice[0],'edge-speech-jorge');assert.equal(status.voicePreference.provider,'edge-consumer');assert.equal(status.activation.edgeSpeech.accountRequired,false);
});
const story={title:'Bybit’s completed report will not be public',snippet:'The CTO believes details could help attackers. Preliminary reports date from 2025.'};
const plan={voice:EDGE_JORGE_SPEAKER,source:{name:'Fixture'},scenes:[{title:'Bybit no publicará su informe',detail:'Bybit tiene listo el informe del ataque, pero no lo publicará.'},{title:'Riesgo de revelar detalles',detail:'Su director técnico cree que revelar más detalles podría ayudar a atacantes.'}]};
const script=()=>validateNarrative(story,plan,{beats:[{voice:'Bybit tiene listo el informe. No lo publicará.',headline:'El informe seguirá reservado',evidence:plan.scenes[0].detail},{voice:'Su director técnico cree que los detalles podrían ayudar a atacantes.',headline:'El riesgo de revelar detalles',evidence:plan.scenes[1].detail}]});
const transcript=n=>({results:{channels:[{alternatives:[{words:n.beats.flatMap(b=>b.voice.split(/\s+/)).map((word,i)=>({word:word.replace(/[.!]/g,''),start:.2+i*.35,end:.5+i*.35}))}]}]}});
for(const valid of[true,false])test(valid?'validated native word boundaries align subtitles without spending transcription quota':'bad provider metadata falls back to one transcription while retaining the finished voice',async()=>{
 const s=setup(config),id='e'.repeat(32),n=script();let voices=0,asr=0;
 s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) VALUES(?,?,?,'Fixture','https://example.test',?,100,?,'approved',?)").run(id,id,story.title,NOW,story.snippet,NOW);
 const voice=createNarration(s.env,{now:()=>NOW,script:async()=>n,speak:async(env,text,speaker,o)=>{voices++;await o.onProvider(EDGE_JORGE_SPEAKER);o.onTranscript(valid?transcript(n):{broken:true});return audio;},transcribe:async()=>{asr++;return transcript(n);}});
 for(let i=0;i<3;i++)await voice.next(id,story,plan);
 const material=await voice.material(id);assert.equal(material.state,'ready');assert.equal(voices,1);assert.equal(asr,valid?0:1);assert.equal(material.timing.source,valid?'edge-word-boundaries':undefined);assert.equal(s.db.native.prepare('SELECT alignments FROM narration_budget').get().alignments,valid?0:1);
});
