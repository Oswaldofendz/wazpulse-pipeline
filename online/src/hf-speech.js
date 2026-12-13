import{Buffer}from'node:buffer';
import{readBounded,ServiceError}from'./io.js';
import{hfSpaceHeaders}from'./hf-images.js';
export const CPU_SPEECH_SPACE='https://leonelhs-kokoro-tts-spanish.hf.space';
export const SPEECH_SPACE='https://qwen-qwen3-tts.hf.space';
export const VOICE_STYLE_VERSION='conversational-es-v2';
export const MAX_SPEECH_BYTES=2800000;
export const VOICE_DIRECTION='A native Latin American Spanish man in his early thirties, speaking in his own relaxed everyday voice. He is showing a news article to a friend and explaining what happened, with a lightly curious, matter-of-fact delivery. Clear mid-range voice, connected phrases, varied intonation and brief breaths at sentence boundaries. A brisk but comfortable conversational pace around 170 words per minute. Read exactly the supplied words as one continuous explanation. No news-anchor performance, theatrical suspense, whispering, singing or extra words. An original synthetic speaker, not an impersonation.';
export function audioMime(bytes){return Buffer.from(bytes.subarray(0,4)).toString()==='RIFF'?'audio/wav':'audio/mpeg';}
export function validSpeech(bytes){return bytes instanceof Uint8Array&&bytes.length>=100&&bytes.length<=MAX_SPEECH_BYTES&&(Buffer.from(bytes.subarray(0,3)).toString()==='ID3'||bytes[0]===255&&(bytes[1]&224)===224||Buffer.from(bytes.subarray(0,4)).toString()==='RIFF'&&Buffer.from(bytes.subarray(8,12)).toString()==='WAVE');}
export async function submitSpeech(text,{fetcher=fetch,token,backend='qwen',voice='em_alex'}={}){
 if(!['qwen','kokoro-cpu'].includes(backend)||typeof text!=='string'||text.length<15||text.length>1100)throw Error('voice-input');
 const cpu=backend==='kokoro-cpu';if(cpu&&!['em_alex','ef_dora'].includes(voice))throw Error('voice-input');const origin=cpu?CPU_SPEECH_SPACE:SPEECH_SPACE,api=cpu?'predict':'generate_voice_design';
 const r=await fetcher(origin+'/gradio_api/call/'+api,{method:'POST',headers:{...hfSpaceHeaders(cpu?undefined:token),'Content-Type':'application/json'},body:JSON.stringify({data:cpu?[text,voice,1]:[text,'Spanish',VOICE_DIRECTION]}),redirect:'manual',signal:AbortSignal.timeout(15000)});if(!r.ok)throw new ServiceError('speech-submit',r.status);const data=JSON.parse(await readBounded(r,8000));if(!/^[a-f0-9]{32}$/.test(data.event_id||''))throw Error('speech-event');const replica=r.headers.get('x-proxied-replica');return{eventId:data.event_id,...(cpu?{provider:'kokoro-cpu',voice}:{}),...(/^[a-zA-Z0-9-]{1,100}$/.test(replica||'')?{replica}:{})};
}
export async function pollSpeech(request,{fetcher=fetch,token}={}){
 if(!/^[a-f0-9]{32}$/.test(request?.eventId||'')||request.replica&&!/^[a-zA-Z0-9-]{1,100}$/.test(request.replica))throw Error('speech-event');
 const cpu=request.provider==='kokoro-cpu',origin=cpu?CPU_SPEECH_SPACE:SPEECH_SPACE,api=cpu?'predict':'generate_voice_design';
 if(request.provider&&!cpu)throw Error('speech-provider');
 const headers=hfSpaceHeaders(cpu?undefined:token);
 const base=origin+(request.replica?'/--replicas/'+request.replica:'');let events;
 for(let i=0;i<4;i++){const r=await fetcher(base+'/gradio_api/call/'+api+'/'+request.eventId,{headers,redirect:'manual',signal:AbortSignal.timeout(90000)});if([403,404].includes(r.status)){await r.body?.cancel();continue;}if(!r.ok)throw new ServiceError('speech-poll',r.status);events=await readBounded(r,40000);if(/404:\s*Not Found/.test(events)){events=null;continue;}break;}
 if(!events)return{state:'pending'};const error=/event:\s*error\s+data:\s*([^\n]*)/.exec(events);if(error)return{state:'failed',reason:/quota|exceed.{0,30}limit|GPU.{0,30}limit/i.test(error[1])?'free-speech-quota':'speech-provider-error',detail:error[1].slice(0,240)};
 const complete=/event:\s*complete\s+data:\s*([^\n]+)/.exec(events);if(!complete)return{state:'pending'};const result=JSON.parse(complete[1]);if(!result?.[0]?.url)return{state:'failed',reason:'speech-provider-error'};
 const url=new URL(result[0].url),path=url.pathname.replace(/^\/--replicas\/[a-zA-Z0-9-]+/,'');if(url.origin!==origin||url.search||url.hash||url.username||url.password||!/^\/gradio_api\/file=\/tmp\/gradio\/[a-f0-9]{64}\/[a-zA-Z0-9_.-]+\.wav$/.test(path))throw Error('speech-file-url');
 for(let i=0;i<4;i++){const r=await fetcher(base+path,{headers,redirect:'manual',signal:AbortSignal.timeout(20000)});if([403,404].includes(r.status)){await r.body?.cancel();continue;}if(!r.ok)throw new ServiceError('speech-file',r.status);const reader=r.body.getReader(),parts=[];let size=0;try{while(true){const p=await reader.read();if(p.done)break;size+=p.value.length;if(size>MAX_SPEECH_BYTES){await reader.cancel();throw Error('speech-size');}parts.push(p.value);}}finally{reader.releaseLock();}const bytes=new Uint8Array(Buffer.concat(parts,size));if(!validSpeech(bytes))throw Error('speech-format');return{state:'ready',bytes};}
 return{state:'pending'};
}
