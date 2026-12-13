import test from'node:test';import assert from'node:assert/strict';import{energizeSpeech,JORGE_VOICE_DELIVERY,REFERENCE_VOICE_DELIVERY}from'../src/voice-delivery.js';
import{NATIVE_JORGE_DELIVERY}from'../src/voice-delivery.js';
const profile={version:'news-upbeat-v1',tempo:1.07},timing={words:[{text:'Tesla',start:.2,end:.6},{text:'SpaceX',start:1,end:1.5}],cues:[{start:.2,end:1.5,words:[{text:'Tesla',start:.2,end:.6}]}],beatStarts:[0,1],speechEnd:1.5};
test('native Jorge delivery keeps every sample and timestamp intact instead of applying another tempo effect',()=>{
 const samples=Float32Array.from({length:16000},(_,i)=>Math.sin(i/15)*.2),r=energizeSpeech(samples,8000,timing,NATIVE_JORGE_DELIVERY);assert.equal(r.samples,samples);assert.equal(r.timing,timing);assert.equal(r.delivery.postStretch,false);assert.equal(r.delivery.tempo,1);assert.equal(r.delivery.nativeRate,1.2);
 assert.throws(()=>energizeSpeech(samples,8000,timing,{...NATIVE_JORGE_DELIVERY,tempo:1.1}),/input/);
});
test('moderate tempo changes duration and captions together while retaining the original voice pitch',()=>{
 const rate=48000,input=Float32Array.from({length:rate*3},(_,i)=>.3*Math.sin(2*Math.PI*220*i/rate)),r=energizeSpeech(input,rate,timing,profile);
 assert.equal(r.samples.length,Math.round(input.length/1.07));assert.equal(r.timing.words[1].text,'SpaceX');assert.equal(r.timing.words[1].start,1/1.07);assert.equal(r.timing.cues[0].words[0].end,.6/1.07);assert.equal(r.timing.beatStarts[1],1/1.07);assert.equal(r.timing.speechEnd,1.5/1.07);
 let crossings=0;for(let i=rate/2;i<rate*2;i++)if(r.samples[i-1]<0&&r.samples[i]>=0)crossings++;
 assert.ok(Math.abs(crossings/1.5-220)<2,'pitch must remain 220 Hz rather than speed up to 235 Hz');assert.ok(r.samples.every(Number.isFinite));
});

test('reference pace follows measured words instead of giving every voice the same 1.25 multiplier',()=>{
 const rate=8000,input=Float32Array.from({length:rate*30},(_,i)=>.3*Math.sin(2*Math.PI*140*i/rate));
 for(const count of[80,100,60]){
  const measured={...timing,words:Array.from({length:count},(_,i)=>({text:'dato',start:i*30/count,end:(i+.8)*30/count}))};
  const r=energizeSpeech(input,rate,measured,REFERENCE_VOICE_DELIVERY),expected=Math.max(.9,Math.min(1.25,195/(count*2)));
  assert.equal(r.delivery.tempo,expected);assert.ok(Math.abs(r.samples.length/rate-30/expected)<1/rate);assert.equal(r.timing.words.at(-1).end,measured.words.at(-1).end/expected);assert.equal(r.delivery.outputWpm,count*2*expected);
  let crossings=0;for(let i=rate;i<r.samples.length-rate;i++)if(r.samples[i-1]<0&&r.samples[i]>=0)crossings++;
  assert.ok(Math.abs(crossings/(r.samples.length/rate-2)-140)<2,'pace changes must preserve fundamental pitch');
 }
 const native={...timing,words:Array.from({length:65},()=>({text:'dato',start:0,end:.1}))},exact=energizeSpeech(input.subarray(0,rate*20),rate,native,REFERENCE_VOICE_DELIVERY);assert.equal(exact.samples.buffer,input.buffer);assert.equal(exact.timing,native);
 assert.throws(()=>energizeSpeech(input,rate,native,{...REFERENCE_VOICE_DELIVERY,maxTempo:2}),/input/);
});
test('older editions retain their exact samples and aggressive or malformed delivery settings are refused',()=>{
 const input=new Float32Array(48000),r=energizeSpeech(input,48000,timing);assert.equal(r.samples,input);assert.equal(r.timing,timing);
 for(const tempo of[0,1,1.5,NaN])assert.throws(()=>energizeSpeech(input,48000,timing,{...profile,tempo}),/voice-delivery-input/);
});
test('the approved 1.25x profile preserves pitch and loudness while every subtitle span follows the shorter recording',()=>{
 const rate=48000,input=Float32Array.from({length:rate*3},(_,i)=>.3*Math.sin(2*Math.PI*440*i/rate)),r=energizeSpeech(input,rate,timing,JORGE_VOICE_DELIVERY);
 assert.equal(r.samples.length,Math.round(input.length/1.25));assert.equal(r.timing.words[1].start,1/1.25);assert.equal(r.timing.cues[0].end,1.5/1.25);assert.equal(r.timing.beatStarts[1],1/1.25);assert.equal(r.timing.speechEnd,1.5/1.25);
 let crossings=0,sum=0;for(let i=rate/2;i<rate*2;i++)if(r.samples[i-1]<0&&r.samples[i]>=0)crossings++;
 for(const sample of r.samples)sum+=sample*sample;
 assert.ok(Math.abs(crossings/1.5-440)<2);assert.ok(Math.abs(Math.sqrt(sum/r.samples.length)-.3/Math.sqrt(2))<.003);assert.ok(r.samples.every(Number.isFinite));
 assert.throws(()=>energizeSpeech(input,rate,timing,{version:'news-tempo-v1',tempo:1.5}),/voice-delivery-input/);
});
