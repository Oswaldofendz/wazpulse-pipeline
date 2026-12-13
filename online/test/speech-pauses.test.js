import test from'node:test';import assert from'node:assert/strict';
import{tightenSpeech}from'../src/speech-edit.js';
import{creatorPlan}from'../src/creator-script.js';

const policy='news-pauses-v2';
function fixture(texts,gap=.9,duration=.3){
 const rate=10000,words=texts.map((text,i)=>({text,start:i*(gap+duration),end:i*(gap+duration)+duration,beat:i})),samples=new Float32Array(Math.ceil((words.at(-1).end+.1)*rate));
 for(const w of words)samples.fill(.2,Math.round(w.start*rate),Math.round(w.end*rate));
 return{rate,samples,timing:{words,cues:words.map(w=>({start:w.start,end:w.end,words:[w]})),beatStarts:words.map(w=>w.start),speechEnd:words.at(-1).end}};
}
test('pause editing shares its finite allowance across the whole recording, including the final sentence',()=>{
 const f=fixture(Array.from({length:18},(_,i)=>'Frase'+i+'.')),r=tightenSpeech(f.samples,f.rate,f.timing,policy);
 assert.equal(r.cuts.length,17);assert.ok(r.removedSeconds<=Math.min(4,f.samples.length/f.rate*.15));
 assert.ok(r.cuts.at(-1).from>f.timing.words.at(-2).end);assert.ok(r.cuts.every(c=>c.to-c.from>.1));
 assert.ok(Math.max(...r.cuts.map(c=>c.to-c.from))-Math.min(...r.cuts.map(c=>c.to-c.from))<1/f.rate+.000001);
 assert.equal(r.samples.filter(x=>x>.1).length,f.samples.filter(x=>x>.1).length);
 for(let i=0;i<r.timing.words.length;i++){assert.equal(r.timing.words[i].start,r.timing.cues[i].start);assert.equal(r.timing.words[i].start,r.timing.beatStarts[i]);}
 assert.ok(Math.abs(r.timing.speechEnd-(f.timing.speechEnd-r.removedSeconds))<1e-8);
});
test('breaths remain intact, an actual question retains room, and a shot change alone creates no pause',()=>{
 const short=fixture(['Una,','idea.','Continúa'],.62),r=tightenSpeech(short.samples,short.rate,short.timing,policy);assert.equal(r.samples,short.samples);assert.equal(r.cuts.length,0);
 const f=fixture(['¿Cambia?”','Pero,','Continúa.'],.72),edited=tightenSpeech(f.samples,f.rate,f.timing,policy);
 assert.deepEqual(edited.cuts.map(c=>c.kind),['question','clause']);assert.ok(edited.cuts[0].to-edited.cuts[0].from<edited.cuts[1].to-edited.cuts[1].from);
 const voiced={...f,samples:new Float32Array(f.samples.length).fill(.1)};assert.equal(tightenSpeech(voiced.samples,voiced.rate,voiced.timing,policy).samples,voiced.samples);
 assert.throws(()=>tightenSpeech(f.samples,f.rate,f.timing,'arbitrary'),/policy/);
});
test('the new pause policy is frozen in new reference plans while legacy plans keep their previous edit',()=>{
 const story={title:'Bitcoin cae',snippet:'Los inversores observan el mercado. Hay dos hechos documentados.'},kit={source:{name:'Fixture'},slides:[{title:'La noticia',body:'Los inversores observan el mercado.'},{title:'El contexto',body:'Hay dos hechos documentados.'}]};
 assert.equal(creatorPlan(story,kit).speechPauses,undefined);assert.equal(creatorPlan(story,kit,{VIDEO_REFERENCE_DELIVERY_ENABLED:'true'}).speechPauses,policy);
 const f=fixture(['Una.','Dos.','Tres.','Cuatro.','Cinco.','Seis.','Siete.','Ocho.']);
 const old=tightenSpeech(f.samples,f.rate,f.timing),updated=tightenSpeech(f.samples,f.rate,f.timing,policy);assert.ok(old.cuts.length<updated.cuts.length);assert.equal(old.cuts[0].kind,undefined);
});

test('continuous delivery shortens empty comma/word gaps without chopping short breaths or speech tails',()=>{
 const f=fixture(['Una,','explicación','continua.','Termina.'],.38,1);f.timing.source='edge-word-boundaries';const r=tightenSpeech(f.samples,f.rate,f.timing,'news-flow-v3');
 assert.deepEqual(r.cuts.map(c=>c.kind),['clause','unmarked','sentence']);assert.equal(r.samples.filter(x=>x>.1).length,f.samples.filter(x=>x>.1).length);
 const gaps=r.timing.words.slice(1).map((w,i)=>w.start-r.timing.words[i].end);assert.ok(gaps[0]<.20&&gaps[1]<.20&&gaps[2]>=.23);
 const short=fixture(['Una','misma','idea'],.16);short.timing.source='edge-word-boundaries';assert.equal(tightenSpeech(short.samples,short.rate,short.timing,'news-flow-v3').samples,short.samples);
 const breathing=fixture(['La','respiración'],.38);breathing.timing.source='edge-word-boundaries';breathing.samples.fill(.004,3000,6800);assert.equal(tightenSpeech(breathing.samples,breathing.rate,breathing.timing,'news-flow-v3').samples,breathing.samples);
 assert.equal(r.timing.words[1].start,r.timing.cues[1].start);assert.equal(r.timing.words[1].start,r.timing.beatStarts[1]);assert.ok(Math.abs(r.timing.speechEnd-(f.timing.speechEnd-r.removedSeconds))<1e-8);
});

test('flow pause ramps stay in quiet audio and uncertain ASR word boundaries retain larger guards',()=>{
 const f=fixture(['Una,','idea,','continúa.'],.38,1);f.samples.forEach((v,i)=>{if(v===0)f.samples[i]=.0004;});f.timing.source='edge-word-boundaries';const r=tightenSpeech(f.samples,f.rate,f.timing,'news-flow-v3');
 assert.ok(r.samples.filter(x=>x===0).length>0);assert.equal(r.samples.filter(x=>x>.1).length,f.samples.filter(x=>x>.1).length);assert.ok(r.samples.every(Number.isFinite));
 const unknown=tightenSpeech(f.samples,f.rate,{...f.timing,source:'asr'},'news-flow-v3');assert.ok(unknown.removedSeconds<r.removedSeconds);
 const long=fixture(Array.from({length:20},(_,i)=>'Frase'+i+'.'));long.timing.source='edge-word-boundaries';const limited=tightenSpeech(long.samples,long.rate,long.timing,'news-flow-v3');assert.equal(limited.cuts.length,19);assert.ok(limited.removedSeconds<=Math.min(5,long.samples.length/long.rate*.18));
});
