// Remove only measured near-silence BETWEEN aligned words. Never speed up,
// synthesize, cut or rearrange a spoken word to manufacture a faster delivery.
export function tightenSpeech(samples,rate,timing,policy){
 if(!(samples instanceof Float32Array)||!Number.isFinite(rate)||rate<8000||!timing.words?.length)throw Error('speech-edit-input');
 if(policy&&policy!=='news-pauses-v2')throw Error('speech-edit-policy');
 const balanced=policy==='news-pauses-v2',candidates=[],cuts=[],hop=Math.max(1,Math.round(rate*.01)),budget=balanced?Math.min(4,samples.length/rate*.15):Math.min(2.4,samples.length/rate*.1);let removed=0;
 for(let i=0;i<timing.words.length-1;i++){
  const left=timing.words[i],right=timing.words[i+1],a=Math.max(0,Math.ceil((left.end+.07)*rate)),b=Math.min(samples.length,Math.floor((right.start-.07)*rate));
  if((b-a)/rate<.45||removed>=budget)continue;
  let start=-1,best=null;
  for(let n=a;n<b;n+=hop){let sum=0;const end=Math.min(n+hop,b);for(let j=n;j<end;j++)sum+=samples[j]**2;const quiet=Math.sqrt(sum/(end-n))<.003;
   if(quiet&&start<0)start=n;if((!quiet||end===b)&&start>=0){const last=quiet?end:n;if(!best||last-start>best.end-best.start)best={start,end:last};start=-1;}
  }
  if(!best||(best.end-best.start)/rate<.4)continue;
  // A quiet interval is not automatically dead air. Keep short breaths intact,
  // respect punctuation and collect every candidate before sharing the budget.
  // The legacy edit consumed it at the start, leaving later pauses untouched.
  if(balanced&&right.start-left.end<=.65)continue;
  const quietSeconds=(best.end-best.start)/rate,kind=/[!?]["”')]*$/.test(left.text)?'question':/[.]["”')]*$/.test(left.text)?'sentence':/[,;:]["”')]*$/.test(left.text)?'clause':'unmarked';
  const keep=balanced?Math.max(quietSeconds*.45,kind==='question'?.34:kind==='sentence'?.30:kind==='clause'?.20:.27):/[.!?]$/.test(left.text)?0.28:0.20;
  const max=balanced?quietSeconds-keep:Math.min(quietSeconds-keep,budget-removed);if(max<.12)continue;
  if(balanced){candidates.push({...best,seconds:max,kind});continue;}
  const frames=Math.floor(max*rate),middle=Math.floor((best.start+best.end)/2),from=middle-Math.floor(frames/2),to=from+frames;
  cuts.push({from:from/rate,to:to/rate});removed+=frames/rate;
 }
 if(balanced){
  const requested=candidates.reduce((n,c)=>n+c.seconds,0),share=requested?Math.min(1,budget/requested):0;
  for(const candidate of candidates){const frames=Math.floor(candidate.seconds*share*rate);if(frames<Math.ceil(.04*rate))continue;const middle=Math.floor((candidate.start+candidate.end)/2),from=middle-Math.floor(frames/2);cuts.push({from:from/rate,to:(from+frames)/rate,kind:candidate.kind});removed+=frames/rate;}
 }
 if(!cuts.length)return{samples,timing,removedSeconds:0,cuts:[]};
 const output=new Float32Array(samples.length-Math.round(removed*rate));let source=0,target=0;
 for(const cut of cuts){const from=Math.round(cut.from*rate),to=Math.round(cut.to*rate);output.set(samples.subarray(source,from),target);target+=from-source;source=to;}output.set(samples.subarray(source),target);
 const map=time=>time-cuts.reduce((sum,c)=>sum+Math.max(0,Math.min(time,c.to)-c.from),0),word=w=>({...w,start:map(w.start),end:map(w.end)});
 return{samples:output,removedSeconds:removed,cuts,timing:{...timing,words:timing.words.map(word),cues:timing.cues.map(c=>({...c,start:map(c.start),end:map(c.end),words:c.words.map(word)})),beatStarts:timing.beatStarts.map(map),speechEnd:map(timing.speechEnd)}};
}
