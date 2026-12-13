import test from'node:test';import assert from'node:assert/strict';
import{setup,NOW}from'./helpers.js';import{validateNarrative,narrativePrompt,alignNarrative,generateNarrative}from'../src/news-narrative.js';import{createNarration,synthesizeNarration}from'../src/news-narration.js';
import{calibrateSpeech}from'../src/motion-render.js';
import{ensureMotionSchema}from'../src/motion-videos.js';
import{narrationCache}from'../src/narration-cache.js';
import{store}from'../src/store.js';
const id='d'.repeat(32),story={title:'Bybit’s completed report will not be public',snippet:'The CTO believes details could help attackers. Preliminary reports date from 2025.'};
test('native Spanish routing uses the documented Peninsular speaker without a GPU voice request',async()=>{
 let args,selected;const env={AI:{run:async(model,input)=>{args=input;assert.equal(model,'@cf/deepgram/aura-2-es');return new Uint8Array([73,68,51,...Array(120).fill(0)]);}}};
 await synthesizeNarration(env,'Esta noticia se explica con una voz nativa.','native-es-es',{onProvider:async v=>{selected=v;},connection:()=>{throw Error('No external voice request expected');}});
 assert.equal(args.speaker,'nestor');assert.equal(selected,'nestor');
});
test('a confirmed Cloudflare quota failure falls back to the independent Spanish CPU voice and retains its task',async()=>{
 const event='b'.repeat(32);let saved,voice;const env={AI:{run:async()=>{throw Object.assign(Error('neurons quota exhausted'),{code:3036});}}};
 const result=await synthesizeNarration(env,'Esta noticia se explica en español.','native-es-es',{connection:async(env,run)=>run(async(url,options)=>{
  if(url.endsWith('/predict')){voice=JSON.parse(options.body).data[1];return Response.json({event_id:event});}
  return new Response('event: generating\ndata: null\n\n');
 }),onSubmit:async r=>{saved=r;}}).catch(e=>e);
 assert.equal(result.message,'speech-poll-deferred');assert.equal(voice,'ef_dora');assert.equal(saved.provider,'kokoro-cpu');assert.equal(saved.voice,'ef_dora');
});
const plan={voice:'aquila',source:{name:'Fixture'},scenes:[{title:'Bybit no publicará su informe',detail:'Bybit tiene listo el informe del ataque, pero no lo publicará.'},{title:'Riesgo de revelar detalles',detail:'Su director técnico cree que revelar más detalles podría ayudar a atacantes.'}]};
const value=()=>({beats:[{voice:'Bybit tiene listo el informe. No lo publicará.',headline:'El informe seguirá reservado',evidence:plan.scenes[0].detail},{voice:'Su director técnico cree que los detalles podrían ayudar a atacantes.',headline:'El riesgo de revelar detalles',evidence:plan.scenes[1].detail}]});

test('spoken financial figures align to measured spans while captions retain the original numbers',()=>{
 const script={beats:[{voice:'Bitcoin llegó a $61,000.'},{voice:'El avance fue del 2.6% durante 2022.'}]},tokens='Bitcoin llegó a sesenta y un mil dólares el avance fue del dos punto seis por ciento durante dos mil veintidós'.split(' '),raw={results:{channels:[{alternatives:[{words:tokens.map((word,i)=>({word,start:i*.3,end:i*.3+.25}))}]}]}};
 const timing=alignNarrative(script,raw);assert.deepEqual(timing.words.map(w=>w.text),script.beats.flatMap(b=>b.voice.split(' ')));assert.ok(timing.words.find(w=>w.text==='$61,000.').end-timing.words.find(w=>w.text==='$61,000.').start>1);assert.ok(timing.words.find(w=>w.text==='2.6%').end-timing.words.find(w=>w.text==='2.6%').start>1);assert.equal(timing.beatStarts.length,2);
});
test('overlapping duplicate ASR phrases are removed, while unrelated backwards timestamps remain invalid',()=>{
 const script={beats:[{voice:'Hay salidas de ETF por noveno día.'}]},raw={results:{channels:[{alternatives:[{words:[{word:'Hay',start:0,end:.3},{word:'salidas',start:.3,end:.6},{word:'de',start:.6,end:.9},{word:'ETF',start:.9,end:1.2},{word:'de',start:.64,end:.94},{word:'ETF',start:.94,end:1.24},{word:'por',start:1.24,end:1.5},{word:'noveno',start:1.5,end:1.8},{word:'día',start:1.8,end:2.1}]}]}]}};
 assert.equal(alignNarrative(script,raw).words.length,7);raw.results.channels[0].alternatives[0].words[4].word='distinto';assert.throws(()=>alignNarrative(script,raw),/alignment-time/);
});
const recognized=script=>({results:{channels:[{alternatives:[{words:script.beats.flatMap(b=>b.voice.split(/\s+/)).map((w,i)=>({word:w.replace(/[.!]/g,''),start:.2+i*.35,end:.5+i*.35}))}]}]}});
function fixture(overrides={}){const s=setup(),count={script:0,speak:0,align:0};s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) VALUES(?,?,?,'Fixture','https://example.test',?,100,?,'approved',?)").run(id,id,story.title,NOW,story.snippet,NOW);const script=validateNarrative(story,plan,value());
 const voice=createNarration(s.env,{now:()=>NOW,script:async()=>{count.script++;return script;},speak:async()=>{count.speak++;return new Uint8Array([73,68,51,...Array(120).fill(0)]);},transcribe:async()=>{count.align++;return recognized(script);},...overrides});return{...s,voice,count};}

test('large saved narration avoids D1 binary-array transport and is reused without synthesis',async()=>{
 const large=new Uint8Array(600000);large.set([73,68,51]);let calls=0;const s=fixture({speak:async()=>{calls++;return large;}}),prepare=s.env.DB.prepare.bind(s.env.DB);
 s.env.DB.prepare=sql=>{const statement=prepare(sql);return{bind(...args){const bound=statement.bind(...args);return{...bound,async first(){const row=await bound.first();if(row&&Object.values(row).some(v=>v instanceof Uint8Array))throw Error('raw-audio-array-transport');return row;}};}};};
 for(let i=0;i<3;i++)await s.voice.next(id,story,plan);const result=await s.voice.next(id,story,plan);assert.equal(result.state,'ready');assert.equal(Buffer.from(result.audio,'base64').length,large.length);assert.equal((await s.voice.material(id)).mp3.length,large.length);assert.equal(calls,1);
 const repeated='8'.repeat(32);s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) SELECT ?,?,title,source,source_url,published_at,priority,snippet,state,created_at FROM stories WHERE id=?").run(repeated,repeated,id);await s.voice.next(repeated,story,plan);assert.equal((await s.voice.next(repeated,story,plan)).reused,true);assert.equal(calls,1);
});

test('a confirmed alignment failure retains its response for local repair without another transcription or voice call',async()=>{
 let calls=0;const bad=recognized(validateNarrative(story,plan,value()));bad.results.channels[0].alternatives[0].words[2].start=-1;
 const s=fixture({transcribe:async()=>{calls++;return bad;}});await s.voice.next(id,story,plan);await s.voice.next(id,story,plan);assert.equal((await s.voice.next(id,story,plan)).reason,'alignment-time');assert.equal((await s.voice.material(id)).alignmentFeedback.raw.results.channels[0].alternatives[0].words[2].start,-1);
 s.db.native.prepare("UPDATE news_narration SET state='align',error=NULL WHERE story_id=?").run(id);s.db.native.prepare('DELETE FROM runtime WHERE key=?').run('narration_retry:'+id);assert.equal((await s.voice.next(id,story,plan)).reason,'alignment-time');assert.equal(calls,1);assert.equal(s.count.speak,1);assert.equal(s.db.native.prepare('SELECT alignments FROM narration_budget').get().alignments,1);
});

test('an identical revision reuses complete narration and subtitles without voice or alignment requests',async()=>{
 const s=fixture(),second='f'.repeat(32);for(let i=0;i<3;i++)await s.voice.next(id,story,plan);
 s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) VALUES(?,?,?,'Fixture','https://example.test/revision',?,100,?,'approved',?)").run(second,second,story.title,NOW,story.snippet,NOW);
 await s.voice.next(second,story,plan);const reused=await s.voice.next(second,story,plan);assert.equal(reused.reused,true);assert.equal((await s.voice.next(second,story,plan)).state,'ready');
 assert.deepEqual(s.count,{script:1,speak:1,align:1});const budget=s.db.native.prepare('SELECT voice_calls,alignments FROM narration_budget').get();assert.equal(budget.voice_calls,1);assert.equal(budget.alignments,1);
});
test('narration reuse expires, rejects a different voice or script, and retains only two audio entries',async()=>{
 const s=fixture();let now=NOW;const cache=narrationCache(s.env,{now:()=>now}),script=validateNarrative(story,plan,value()),timing=alignNarrative(script,recognized(script)),audio=new Uint8Array([73,68,51,...Array(120).fill(0)]);
 assert.equal(await cache.put(script,'aquila','aquila',audio,timing),true);assert.ok(await cache.get(script,'aquila'));assert.equal(await cache.get(script,'estrella'),null);assert.equal(await cache.get({...script,text:script.text+' Cambio.'},'aquila'),null);
 now+=86400001;assert.equal(await cache.get(script,'aquila'),null);
 for(const speaker of ['aquila','estrella','selena']){now++;await cache.put(script,speaker,speaker,audio,timing);}
 assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM narration_cache').get().n,2);
 await cache.put(script,'qwen-natural-es','kokoro-alex-es',audio,timing);now+=1800001;assert.equal(await cache.get(script,'qwen-natural-es'),null);
});
test('damaged cached audio cannot enter a later edition',async()=>{
 const s=fixture();for(let i=0;i<3;i++)await s.voice.next(id,story,plan);s.db.native.prepare("UPDATE narration_cache SET audio=x'0000'").run();
 assert.equal(await narrationCache(s.env,{now:()=>NOW}).get(validateNarrative(story,plan,value()),'aquila'),null);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM narration_cache').get().n,0);
});
test('a matching finished narration can release an old voice wait without resetting spent quotas',async()=>{
 const s=fixture(),second='c'.repeat(32);for(let i=0;i<3;i++)await s.voice.next(id,story,plan);
 s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) VALUES(?,?,?,'Fixture','https://example.test/waiting',?,100,?,'approved',?)").run(second,second,story.title,NOW,story.snippet,NOW);
 s.db.native.prepare("INSERT INTO news_narration(story_id,state,script,speaker,error,updated_at) VALUES(?,'voice-wait',?,'aquila','voice-response-lost',?)").run(second,JSON.stringify(validateNarrative(story,plan,value())),NOW);
 s.db.native.prepare('UPDATE narration_budget SET voice_calls=4').run();const result=await s.voice.next(second,story,plan);assert.equal(result.reused,true);assert.equal(s.count.speak,1);assert.equal(s.db.native.prepare('SELECT voice_calls FROM narration_budget').get().voice_calls,4);
});

test('a repeated edition reuses only a revalidated script with matching source and scenes',async()=>{
 const s=fixture(),second='e'.repeat(32);await s.voice.next(id,story,plan);
 s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) VALUES(?,?,?,'Fixture','https://example.test/second',?,100,?,'approved',?)").run(second,second,story.title,NOW,story.snippet,NOW);
 const reused=await s.voice.next(second,story,plan);assert.equal(reused.reused,true);assert.equal(s.count.script,1);assert.equal(s.db.native.prepare('SELECT scripts FROM narration_budget').get().scripts,1);
 s.db.native.prepare('DELETE FROM news_narration WHERE story_id=?').run(second);
 const changed=await s.voice.next(second,{...story,snippet:story.snippet+' Additional source context.'},plan);assert.equal(changed.reused,undefined);assert.equal(s.count.script,2);
});
test('two explicit preview attempts cannot exhaust the six-call production budget',async()=>{
 const s=fixture();await ensureMotionSchema(s.env.DB);
 s.db.native.prepare("INSERT INTO video_jobs(story_id,state,kit,plan,created_at,updated_at) VALUES(?,'review','{}',?,?,?)").run(id,JSON.stringify(plan),NOW,NOW);
 s.db.native.prepare('INSERT INTO motion_sources(story_id,parent_id) VALUES(?,?)').run(id,id);
 for(let i=0;i<2;i++)assert.equal((await s.voice.editScript(id,{action:'draft',feedback:'Explicit revision '+i})).state,'candidate');
 assert.equal((await s.voice.editScript(id,{action:'draft',feedback:'One more revision'})).state,'script-preview-budget');assert.equal(s.count.script,2);
 assert.equal((await s.voice.editScript(id,{action:'draft'})).reused,true);assert.equal(s.count.script,2);
 assert.equal((await s.voice.next(id,{...story,snippet:story.snippet+' Additional source context.'},plan)).state,'script-ready');assert.equal(s.count.script,3);
});
test('conversational script is grounded in individual source facts and preserves attribution and negation',()=>{
 const good=validateNarrative(story,plan,value());assert.equal(good.beats.length,2);assert.equal(good.words,19);assert.match(narrativePrompt(story,plan).input.excerpt,/2025/);
 let bad=value();bad.beats[1].voice='Los detalles ayudarán a todos los próximos atacantes.';assert.throws(()=>validateNarrative(story,plan,bad),/attribution/);
 bad=value();bad.beats[0].voice='Bybit publicará pronto el informe completo del ataque.';assert.throws(()=>validateNarrative(story,plan,bad),/negation/);
 bad=value();bad.beats[0].voice='Bybit no publicará su informe de 99 millones.';assert.throws(()=>validateNarrative(story,plan,bad),/number/);
 bad=value();bad.beats[1].evidence='Esta cita no aparece en ninguna fuente';assert.throws(()=>validateNarrative(story,plan,bad),/evidence/);
});
test('subtitles follow measured speech, retain written brand names and never cross a scene boundary',()=>{
 const script=validateNarrative(story,plan,value()),raw=recognized(script);raw.results.channels[0].alternatives[0].words[0].word='Báibit';const timing=alignNarrative(script,raw);
 assert.equal(timing.words[0].text,'Bybit');assert.equal(timing.beatStarts[0],0);assert.ok(timing.beatStarts[1]>2);assert.ok(timing.cues.every(c=>c.words.length<=4&&c.words.every(w=>w.beat===c.beat)));
 raw.results.channels[0].alternatives[0].words[1].start=-1;assert.throws(()=>alignNarrative(script,raw),/time/);
 const other=recognized(script);other.results.channels[0].alternatives[0].words.forEach(w=>w.word='unrelated');assert.throws(()=>alignNarrative(script,other),/mismatch/);
});
test('script, continuous voice and word alignment are saved independently and rendering retries cannot spend more voice quota',async()=>{
 const s=fixture();assert.equal((await s.voice.next(id,story,plan)).state,'script-ready');assert.equal((await s.voice.next(id,story,plan)).state,'voice-ready');assert.equal((await s.voice.next(id,story,plan)).state,'alignment-ready');
 const ready=await s.voice.next(id,story,plan);assert.equal(ready.state,'ready');assert.equal(ready.speaker,'aquila');await s.voice.next(id,story,plan);assert.deepEqual(s.count,{script:1,speak:1,align:1});assert.ok(ready.audio);
});
test('a reviewed script can replace unsubmitted speech, but cannot race a renderer or accepted voice request',async()=>{
 const s=fixture();await ensureMotionSchema(s.env.DB);await s.voice.next(id,story,plan);
 s.db.native.prepare("INSERT INTO video_jobs(story_id,state,delivery,kit,plan,created_at,updated_at) VALUES(?,'motion-narration','sent','{}',?,?,?)").run(id,JSON.stringify(plan),NOW,NOW);s.db.native.prepare('INSERT INTO motion_sources(story_id,parent_id) VALUES(?,?)').run(id,id);
 const next=value();next.beats[0].voice='Bybit no publicará el informe que ya tiene listo.';
 assert.equal((await s.voice.editScript(id,next)).state,'script-ready');assert.match((await s.voice.material(id)).script.text,/no publicará/);
 await store(s.db).lock('visual','fixture',NOW,60000);assert.equal((await s.voice.editScript(id,next)).state,'busy');await store(s.db).unlock('visual','fixture');
 s.db.native.prepare("INSERT INTO narration_requests(story_id,request,updated_at) VALUES(?,'{}',?)").run(id,NOW);assert.equal((await s.voice.editScript(id,next)).state,'not-editable');assert.equal(s.count.speak,0);
});
test('script editing uses the frozen complete article only when its source URL matches the approved news',async()=>{
 const s=fixture();await ensureMotionSchema(s.env.DB);await s.voice.next(id,story,plan);
 const snapshot={videoSource:{version:'public-article-v2',url:'https://example.test',title:story.title,snippet:'Bybit completó el informe en 2026. Seguirá reservado.'}};
 s.db.native.prepare("INSERT INTO video_jobs(story_id,state,delivery,kit,plan,created_at,updated_at) VALUES(?,'motion-narration','sent',?,?,?,?)").run(id,JSON.stringify(snapshot),JSON.stringify(plan),NOW,NOW);s.db.native.prepare('INSERT INTO motion_sources(story_id,parent_id) VALUES(?,?)').run(id,id);
 const next=value();Object.assign(next.beats[0],{voice:'Bybit completó el informe en 2026. Seguirá reservado.',evidence:snapshot.videoSource.snippet});
 assert.equal((await s.voice.editScript(id,next)).state,'script-ready');assert.match((await s.voice.material(id)).script.text,/2026/);assert.equal(s.count.speak,0);
 snapshot.videoSource.url='https://unrelated.test';s.db.native.prepare('UPDATE video_jobs SET kit=? WHERE story_id=?').run(JSON.stringify(snapshot),id);assert.equal((await s.voice.editScript(id,next)).state,'invalid-script');
});

test('uncertain voice completion preserves script and never repeats speech synthesis that day',async()=>{
 let calls=0;const s=fixture({speak:async()=>{calls++;throw Error('response lost');}});await s.voice.next(id,story,plan);assert.equal((await s.voice.next(id,story,plan)).state,'wait');await s.voice.next(id,story,plan);assert.equal(calls,1);const row=await s.voice.material(id);assert.ok(row.script);assert.equal(row.mp3,null);
});
test('invalid scripts are bounded per job and hour instead of consuming a shared daily allowance',async()=>{
 let calls=0;const s=fixture({script:async()=>{calls++;throw Error('script-evidence');}});for(let i=0;i<3;i++)assert.equal((await s.voice.next(id,story,plan)).state,'script-retry');assert.equal((await s.voice.next(id,story,plan)).reason,'script-retry-cooldown');assert.equal(calls,3);
});
test('Spanish voice uses documented model fields and rejects unsupported voice and non-audio responses',async()=>{
 let input;const env={AI:{run:async(model,args)=>{input={model,args};return new Uint8Array([73,68,51,...Array(120).fill(0)]);}}};assert.ok((await synthesizeNarration(env,'Una explicación breve de la noticia.')).length>100);assert.equal(input.model,'@cf/deepgram/aura-2-es');assert.deepEqual(Object.keys(input.args).sort(),['encoding','speaker','text']);await assert.rejects(synthesizeNarration(env,'Texto','invented'),/input/);
 await assert.rejects(synthesizeNarration({AI:{run:async()=>({error:'no audio'})}},'Texto suficiente'),/response/);
});
test('structured model response accepts either JSON text or an already parsed object',async()=>{for(const response of[value(),JSON.stringify(value())]){const script=await generateNarrative({AI:{run:async()=>({response})}},story,plan);assert.equal(script.beats.length,2);}});
test('plural conditional remains conditional and evidence IDs resolve to immutable source fragments',async()=>{const v=value();v.beats[1].voice='Revelar más detalles podría ayudar a futuros atacantes.';validateNarrative(story,plan,v);v.beats[1].voice='Los detalles podrían ayudar a los próximos atacantes.';const response={beats:v.beats.map((b,i)=>({voice:b.voice,headline:b.headline,evidenceId:'s'+i+'.detail'}))};assert.equal((await generateNarrative({AI:{run:async()=>({response})}},story,plan)).beats[1].evidence,plan.scenes[1].detail);});
test('decoder timestamp drift is calibrated against measured speech without clipping the first word',()=>{const samples=new Float32Array(10000);for(let i=600;i<9000;i++)samples[i]=Math.sin(i)*.2;const timing={words:[{text:'Uno',start:1.5,end:2},{text:'dos',start:9,end:9.6}],cues:[{start:1.5,end:9.6,words:[{text:'Uno',start:1.5,end:2}]}],beatStarts:[0,5],speechEnd:9.6};const fixed=calibrateSpeech(samples,1000,timing);assert.ok(fixed.trim<.6);assert.ok(Math.abs(fixed.timing.words[0].start-.1)<.03);assert.ok(fixed.timing.words.at(-1).end<9);assert.equal(fixed.timing.beatStarts[0],0);assert.throws(()=>calibrateSpeech(new Float32Array(2000),1000,timing),/activity/);});
test('shortening titles preserves the approved report context and a saved script cannot announce a fresh hack',()=>{const v=value();v.beats[0].headline='Bybit hackeado';assert.equal(validateNarrative(story,plan,v).beats[0].headline,plan.scenes[0].title);const historical={...story,title:'Bybit hack postmortem is ready'};v.beats[0].evidence=historical.title;v.beats[0].voice='Bybit ha sido hackeado por unos atacantes desconocidos.';assert.throws(()=>validateNarrative(historical,plan,v),/old-attack/);});
