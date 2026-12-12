// Self-contained for the cloud encoder. Moderate WSOLA time compression keeps
// the original voice pitch; all subtitle times follow the same tempo change.
export const NEWS_VOICE_DELIVERY={version:'news-upbeat-v1',tempo:1.07};
export const JORGE_VOICE_DELIVERY={version:'news-tempo-v1',tempo:1.25};
// Match the reference's approximate spoken pace, not an arbitrary multiplier
// for every voice. Applied after editing pauses; original pitch stays intact.
export const REFERENCE_VOICE_DELIVERY={version:'news-reference-v1',targetWpm:195,minTempo:.9,maxTempo:1.25};
export const NATIVE_JORGE_DELIVERY={version:'news-native-v1',tempo:1,nativeRate:1.2};
export function energizeSpeech(samples,rate,timing,profile){
 if(!profile)return{samples,timing,delivery:null};
 if(profile.version==='news-native-v1'||profile.version==='news-native-v2'){
  if(!(samples instanceof Float32Array)||!Number.isFinite(rate)||rate<8000||rate>96000||samples.length<rate||profile.tempo!==1||(profile.version==='news-native-v1'?profile.nativeRate!==1.2:!Number.isFinite(profile.nativeRate)||profile.nativeRate<.85||profile.nativeRate>1.2))throw Error('voice-delivery-input');
  return{samples,timing,delivery:{version:profile.version,tempo:1,nativeRate:profile.nativeRate,pitchPreserved:true,postStretch:false}};
 }
 const adaptive=profile.version==='news-reference-v1',tempoOnly=profile.version==='news-tempo-v1'||adaptive;
 if(!(samples instanceof Float32Array)||!Number.isFinite(rate)||rate<8000||rate>96000||samples.length<rate)throw Error('voice-delivery-input');
 const count=timing.words?.length,measuredWpm=count*60/(samples.length/rate);
 if(adaptive&&(!Number.isInteger(count)||count<1||!Number.isFinite(profile.targetWpm)||profile.targetWpm<170||profile.targetWpm>210||!Number.isFinite(profile.minTempo)||profile.minTempo<.9||profile.minTempo>1||!Number.isFinite(profile.maxTempo)||profile.maxTempo<1||profile.maxTempo>1.25))throw Error('voice-delivery-input');
 const tempo=adaptive?Math.max(profile.minTempo,Math.min(profile.maxTempo,profile.targetWpm/measuredWpm)):profile.tempo;
 if(!['news-upbeat-v1','news-tempo-v1','news-reference-v1'].includes(profile.version)||!Number.isFinite(tempo)||tempo<(adaptive?profile.minTempo:tempoOnly?1:1.03)||tempo>(tempoOnly?1.25:1.12))throw Error('voice-delivery-input');
 const delivery={version:profile.version,tempo,pitchPreserved:true,...(adaptive?{targetWpm:profile.targetWpm,measuredWpm,outputWpm:measuredWpm*tempo}:{})};
 if(tempo===1&&tempoOnly)return{samples,timing,delivery};
 const length=Math.round(samples.length/tempo),output=new Float32Array(length),window=Math.round(rate*.04),overlap=Math.round(rate*.016),hop=window-overlap,search=Math.round(rate*.012),coarse=Math.max(2,Math.round(rate*.001));
 output.set(samples.subarray(0,Math.min(window,length)));
 for(let position=hop;position<length;position+=hop){
  const nominal=Math.round(position*tempo),remaining=length-position,tail=remaining<=window;
  let best=tail?samples.length-remaining:nominal,bestScore=-Infinity;
  if(!tail){
   let referenceEnergy=0;for(let i=0;i<overlap;i+=8)referenceEnergy+=output[position+i]**2;
   const low=Math.max(0,nominal-search),high=Math.min(samples.length-window,nominal+search);
   const score=source=>{let dot=0,energy=0;for(let i=0;i<overlap;i+=8){dot+=output[position+i]*samples[source+i];energy+=samples[source+i]**2;}return dot/Math.sqrt(Math.max(1e-15,referenceEnergy*energy))-.004*Math.abs(source-nominal)/search;};
   if(referenceEnergy>1e-7){for(let source=low;source<=high;source+=coarse){const value=score(source);if(value>bestScore){bestScore=value;best=source;}}const near=best;for(let source=Math.max(low,near-coarse);source<=Math.min(high,near+coarse);source+=2){const value=score(source);if(value>bestScore){bestScore=value;best=source;}}}
  }
  const count=Math.min(window,remaining,samples.length-best);
  for(let i=0;i<count;i++){const fade=i<overlap?.5-.5*Math.cos(Math.PI*i/overlap):1;output[position+i]=output[position+i]*(1-fade)+samples[best+i]*fade;}
 }
 if(!tempoOnly){
 // A low cut and a small presence lift, followed by gentle peak compression.
 // Loudness normalization remains in the encoder; this is not a volume boost.
 const filter=(type,hz,q,gain)=>{
  const w=2*Math.PI*hz/rate,c=Math.cos(w),alpha=Math.sin(w)/(2*q),A=10**(gain/40);
  let b0,b1,b2,a0,a1,a2;
  if(type==='highpass'){b0=(1+c)/2;b1=-(1+c);b2=b0;a0=1+alpha;a1=-2*c;a2=1-alpha;}
  else{b0=1+alpha*A;b1=-2*c;b2=1-alpha*A;a0=1+alpha/A;a1=-2*c;a2=1-alpha/A;}
  let x1=0,x2=0,y1=0,y2=0;
  for(let i=0;i<output.length;i++){const x=output[i],y=(b0*x+b1*x1+b2*x2-a1*y1-a2*y2)/a0;output[i]=y;x2=x1;x1=x;y2=y1;y1=y;}
 };
 filter('highpass',75,.707,0);filter('presence',240,.8,-1);filter('presence',2300,.85,1.8);
 const attack=Math.exp(-1/(rate*.004)),release=Math.exp(-1/(rate*.09));let envelope=0;
 for(let i=0;i<output.length;i++){const level=Math.abs(output[i]),smooth=level>envelope?attack:release;envelope=smooth*envelope+(1-smooth)*level;const reduction=Math.max(0,20*Math.log10(envelope/.2))/1.6*.6;output[i]*=10**(-reduction/20);}
 let energy=0;for(const x of output)energy+=x*x;
 const rms=Math.sqrt(energy/output.length),drive=rms>1e-6?Math.min(3,.11/rms):1;
 // Soft peak control gives the quieter body of the voice more presence without
 // clipping. The encoder still sets the final output ceiling.
 for(let i=0;i<output.length;i++)output[i]=.92*Math.tanh(output[i]*drive/.92);
 }
 const map=t=>t/tempo,word=w=>({...w,start:map(w.start),end:map(w.end)});
 return{samples:output,timing:{...timing,words:timing.words.map(word),cues:timing.cues.map(c=>({...c,start:map(c.start),end:map(c.end),words:c.words.map(word)})),beatStarts:timing.beatStarts.map(map),speechEnd:map(timing.speechEnd)},delivery};
}
