// Self-contained for cloud AudioContext. Original low-level tonal bed; no
// downloaded song or simulated event audio. Metrics are PCM RMS/peak, not LUFS.
export function polishNewsAudio(input,rate,{bed=false}={}){
 const output=new Float32Array(input.length);let priorInput=0,priorOutput=0,sum=0,peak=0,envelope=0;const alpha=Math.exp(-2*Math.PI*65/rate);
 for(let i=0;i<input.length;i++){const high=input[i]-priorInput+alpha*priorOutput;priorInput=input[i];priorOutput=high;const compressed=Math.sign(high)*(Math.abs(high)<=.22?Math.abs(high):.22+(Math.abs(high)-.22)/2.5);output[i]=compressed;sum+=compressed**2;peak=Math.max(peak,Math.abs(compressed));}
 const rms=Math.sqrt(sum/Math.max(1,input.length)),gain=Math.min(3,.88/Math.max(.001,peak),.15/Math.max(.001,rms));sum=0;peak=0;
 for(let i=0;i<output.length;i++){const voice=output[i]*gain;envelope=.994*envelope+.006*Math.abs(voice);const t=i/rate,fade=Math.min(1,t/.5,(output.length-i)/rate/.5),duck=1/(1+envelope*40),music=bed?Math.sin(2*Math.PI*110*t)*.003*duck*Math.max(0,fade):0;output[i]=Math.max(-.95,Math.min(.95,voice+music));sum+=output[i]**2;peak=Math.max(peak,Math.abs(output[i]));}
 return{samples:output,metrics:{version:'gentle-pcm-v1',rms:Math.sqrt(sum/Math.max(1,output.length)),peak,bed,integratedLufs:null}};
}
