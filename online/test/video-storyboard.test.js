import test from'node:test';import assert from'node:assert/strict';
import{videoStoryboard,storyboardPhotographPrompt}from'../src/video-storyboard.js';
import{creatorPlan,creatorEvidence,validateCreatorScript}from'../src/creator-script.js';
import{motionPrompt}from'../src/hf-motion.js';
import{tightenSpeech}from'../src/speech-edit.js';
import{drawNewsReelFrame}from'../src/reel-frame.js';
import{semanticReelTimeline}from'../src/creator-render.js';
const story={title:'Bitcoin plunges 11% as quantum security worries grow',snippet:'Cryptocurrencies are built on cryptography. Quantum computing could undermine current security. James Butterfill attributes some selling to those concerns. The NSA calls for post-quantum security upgrades.'};
const kit={title:'Bitcoin cae',source:{name:'Fixture',url:'https://example.test',publishedAt:'2026-12-03'},quality:{ready:true},slides:[{title:'Bitcoin cae un 11%',body:'La caída de Bitcoin.'},{title:'El riesgo cuántico',body:'La seguridad de la criptografía.'}]};
const script={beats:[{headline:'Bitcoin cae un 11%',voice:'Bitcoin cae un 11%, mientras crece el temor sobre su seguridad.',evidence:'Bitcoin plunges 11% as quantum security worries grow'},{headline:'La base de su seguridad',voice:'Las criptomonedas dependen de la criptografía para su seguridad.',evidence:'Cryptocurrencies are built on cryptography.'},{headline:'Computación cuántica',voice:'Los avances en computación cuántica podrían comprometer los sistemas de seguridad actuales.',evidence:'Quantum computing could undermine current security.'},{headline:'El temor llega al mercado',voice:'James Butterfill relaciona parte de las ventas con esas preocupaciones de seguridad.',evidence:'James Butterfill attributes some selling to those concerns.'},{headline:'Mejoras de seguridad',voice:'La NSA está pidiendo acelerar las mejoras de seguridad frente al riesgo cuántico.',evidence:'The NSA calls for post-quantum security upgrades.'}]};
test('five narrated ideas produce five different references with the quantum scene separate from Bitcoin',()=>{
 const p=creatorPlan(story,kit),b=videoStoryboard(story,p,script);assert.equal(p.version,'news-motion-v10');assert.equal(b.presentation,'editorial-story-reel-v1');assert.deepEqual(b.scenes.map(s=>s.index),[0,1,2,3,4]);assert.deepEqual(b.scenes.map(s=>s.intent),['market','custody','quantum','analyst','upgrade']);
 assert.deepEqual(creatorEvidence(story,p),creatorEvidence(story,b));assert.deepEqual(validateCreatorScript(story,p,script),validateCreatorScript(story,b,script));
 const prompt=storyboardPhotographPrompt(b.scenes[2]);assert.match(prompt,/dilution refrigerator/);assert.doesNotMatch(prompt,/Bitcoin|crypto|11%/);assert.ok(prompt.length<2048);const motion=motionPrompt(story,b.scenes[2]);assert.doesNotMatch(motion,/Bitcoin|11%|living market|financial subject/);assert.match(motion,/hardware does not spin/);
});
test('unrelated quantum hardware cannot enter a plain crypto selloff and old editions remain unchanged',()=>{
 const input={...story,title:'Bitcoin falls during the session',snippet:'Bitcoin declined during the morning. Analysts described cautious market sentiment.'},p={...creatorPlan(story,kit)},b=videoStoryboard(input,p,{beats:script.beats.map(s=>({...s,voice:'Los inversores observan el mercado de Bitcoin.',headline:'Bitcoin',evidence:'Analysts described cautious market sentiment.'}))});assert.equal(b.scenes.some(s=>s.intent==='quantum'),false);
 const old={...p,version:'news-motion-v4'};assert.equal(videoStoryboard(story,old,script),old);assert.equal(old.presentation,p.presentation);
});
test('repeating a market topic uses relevant takes rather than inventing unrelated infrastructure',()=>{
 const input={title:'Bitcoin falls during trading',snippet:'Analysts describe cautious market sentiment.'},p=creatorPlan(story,kit),b=videoStoryboard(input,p,{beats:Array.from({length:5},()=>({voice:'Bitcoin cae durante la sesión del mercado.',headline:'Bitcoin',evidence:input.title}))});
 assert.ok(b.scenes.every(s=>['market','analyst'].includes(s.intent)));assert.equal(new Set(b.scenes.map(s=>s.take)).size,5);
});
test('mentioning SpaceX without a launch does not create a rocket scene',()=>{
 const input={title:'SpaceX discusses a corporate agreement',snippet:'The company is reviewing the agreement.'},p=creatorPlan(story,kit),b=videoStoryboard(input,p,{beats:Array.from({length:5},()=>({voice:'SpaceX revisa el acuerdo de la empresa.',headline:'El acuerdo',evidence:input.title}))});
 assert.ok(b.scenes.every(s=>['documents','boardroom','governance'].includes(s.intent)));
});
test('renewable investment and solar panels are not illustrated with an oil refinery',()=>{
 const input={title:'Europa invierte en startups energéticas',snippet:'Los inversores financian almacenamiento. El polisilicio se usa en paneles solares. La demanda de energía para IA crece.'},p=creatorPlan(story,kit),b=videoStoryboard(input,p,{beats:[{voice:'Europa invierte en startups energéticas.',headline:'La inversión'},{voice:'Los inversores financian empresas de almacenamiento.',headline:'La financiación'},{voice:'Se han destinado fondos a estas empresas.',headline:'Los fondos'},{voice:'El polisilicio se utiliza en paneles solares.',headline:'Los paneles solares'},{voice:'La demanda de energía para IA sigue creciendo.',headline:'La demanda energética'}]});
 assert.equal(b.scenes[3].intent,'solar');assert.equal(b.scenes[4].intent,'servers');assert.equal(b.scenes.some(s=>s.intent==='energy'),false);
});
test('renderer fills the complete screen and never creates a decorative panel or alters the supplied crop',()=>{
 const calls=[],ctx=new Proxy({},{get:(target,key)=>target[key]||((...args)=>calls.push([key,...args]))}),shot={width:576,height:1024},crop={x:.1,y:0,width:.8,height:1};const layout=drawNewsReelFrame(ctx,shot,{crop});assert.deepEqual(layout,{left:0,top:0,right:1080,bottom:1920});const draw=calls.find(c=>c[0]==='drawImage');assert.deepEqual(draw.slice(2,6),[57.6,0,460.8,1024]);assert.equal(calls.some(c=>['rotate','roundRect','fillText'].includes(c[0])),false);
});
test('long measured silence is shortened, all spoken samples survive and subtitle timing stays synchronized',()=>{
 const rate=10000,samples=new Float32Array(40000);samples.fill(.2,0,7000);samples.fill(.25,18000,26000);samples.fill(.3,30000,39000);
 const words=[{text:'Bitcoin.',start:0,end:.7,beat:0},{text:'Seguridad',start:1.8,end:2.6,beat:1},{text:'cuántica.',start:3,end:3.9,beat:1}],timing={words,cues:words.map(w=>({start:w.start,end:w.end,words:[w]})),beatStarts:[0,1.8],speechEnd:3.9},r=tightenSpeech(samples,rate,timing);
 assert.ok(r.removedSeconds>.3&&r.removedSeconds<=.4);assert.equal(r.samples.filter(x=>x>.1).length,samples.filter(x=>x>.1).length);assert.ok(Math.abs(r.timing.words[1].start-(1.8-r.removedSeconds))<1e-8);assert.ok(Math.abs(r.timing.words[1].end-(2.6-r.removedSeconds))<1e-8);assert.equal(r.timing.cues[1].start,r.timing.beatStarts[1]);assert.ok(Math.abs(r.timing.speechEnd-(3.9-r.removedSeconds))<1e-8);
});
test('speech without measured silence and voiced material between ASR words cannot be cut',()=>{
 const samples=new Float32Array(40000).fill(.1),words=[{text:'Una',start:0,end:.5},{text:'frase',start:2,end:3.9}],timing={words,cues:[{start:0,end:3.9,words}],beatStarts:[0],speechEnd:3.9};const r=tightenSpeech(samples,10000,timing);assert.equal(r.samples,samples);assert.equal(r.timing,timing);assert.equal(r.removedSeconds,0);
});
test('each physical shot follows its own narrated beat and a short opening trims footage instead of accelerating the whole clip',()=>{const t=semanticReelTimeline([5,5,5],13,[0,2.4,7]);assert.ok(Math.abs(t[0].end-2.48)<.02);assert.ok(t[0].sourceEnd<3);assert.ok(t.every(s=>s.speed<=1.081&&s.speed>=.78));assert.ok(Math.abs(t[1].start-t[0].end)<.001);assert.equal(t[2].end,13);assert.throws(()=>semanticReelTimeline([5,5,5],22,[0,2,15]),/reel-shot-pace/);});
