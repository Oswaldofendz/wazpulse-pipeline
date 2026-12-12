import {Buffer} from 'node:buffer';
import {store} from './store.js';
import{BALANCED_JORGE}from'../assets/voice-profiles.js';
import {EDGE_PUBLIC_CLIENT,EDGE_CLIENT_VERSION,edgeClientToken} from './vendor/edge-client-v2.js';

export const EDGE_JORGE_SPEAKER='edge-jorge-es-mx';
// Separate synthesis identity prevents a cached +0% recording from masquerading
// as the continuous native-rate version. Both share the same service/circuit.
export const EDGE_JORGE_FLOW_SPEAKER='edge-jorge-flow-es-mx';
export const EDGE_JORGE_BALANCED_SPEAKER=BALANCED_JORGE.speaker;
export const EDGE_ALVARO_SPEAKER='edge-alvaro-es-es';
const VOICES={
 [EDGE_JORGE_BALANCED_SPEAKER]:{...BALANCED_JORGE,name:'Jorge',locale:'es-MX',routeId:'edge-speech-jorge',service:'Microsoft Server Speech Text to Speech Voice (es-MX, JorgeNeural)',shortName:'es-MX-JorgeNeural'},
 [EDGE_JORGE_SPEAKER]:{name:'Jorge',locale:'es-MX',routeId:'edge-speech-jorge',service:'Microsoft Server Speech Text to Speech Voice (es-MX, JorgeNeural)',shortName:'es-MX-JorgeNeural'},
 [EDGE_JORGE_FLOW_SPEAKER]:{name:'Jorge',locale:'es-MX',routeId:'edge-speech-jorge',service:'Microsoft Server Speech Text to Speech Voice (es-MX, JorgeNeural)',shortName:'es-MX-JorgeNeural',rate:'+20%'},
 [EDGE_ALVARO_SPEAKER]:{name:'Álvaro',locale:'es-ES',routeId:'edge-speech-alvaro',service:'Microsoft Server Speech Text to Speech Voice (es-ES, AlvaroNeural)',shortName:'es-ES-AlvaroNeural'}
};
export const isEdgeSpeaker=speaker=>Object.hasOwn(VOICES,speaker);
export const edgeVoicePreference=env=>{const preferred=isEdgeSpeaker(env.EDGE_VOICE_SPEAKER)?env.EDGE_VOICE_SPEAKER:EDGE_JORGE_SPEAKER,speaker=env.VIDEO_VOICE_BALANCED_ENABLED==='true'&&[EDGE_JORGE_SPEAKER,EDGE_JORGE_FLOW_SPEAKER].includes(preferred)?EDGE_JORGE_BALANCED_SPEAKER:preferred;return{speaker,...VOICES[speaker]};};
export const edgeSpeechEnabled=env=>env.EDGE_VOICE_ENABLED==='true'&&env.EDGE_VOICE_CLOUD_VERIFIED==='true';
const failure=(reason,{status,sent=false,retryAt,canFallback=true}={})=>Object.assign(Error(reason),{provider:'edge-speech',canFallback,sent,...(status?{status}:{}),...(retryAt?{retryAt}:{})});
const escape=value=>value.replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&apos;'}[c]));
const validText=text=>typeof text==='string'&&text.trim().length>=15&&text.length<=1100&&!/[\u0000-\u0008\u000b\u000c\u000e-\u001f]/.test(text);
export function edgeSsml(text,speaker=EDGE_JORGE_SPEAKER){
 if(!validText(text)||!isEdgeSpeaker(speaker))throw Error('voice-input');
 return "<speak version='1.0' xmlns='http://www.w3.org/2001/10/synthesis' xml:lang='"+(VOICES[speaker].xmlLang||'en-US')+"'><voice name='"+VOICES[speaker].service+"'><prosody pitch='"+(VOICES[speaker].pitch||'+0Hz')+"' rate='"+(VOICES[speaker].rate||'+0%')+"' volume='"+(VOICES[speaker].volume||'+0%')+"'>"+escape(text)+'</prosody></voice></speak>';
}
const timestamp=now=>{const d=new Date(now),parts=d.toUTCString().split(' ');return parts[0].slice(0,-1)+' '+parts[2]+' '+parts[1]+' '+parts[3]+' '+parts[4]+' GMT+0000 (Coordinated Universal Time)';};
const header=(raw,name)=>new RegExp('(?:^|\\r\\n)'+name+':([^\\r\\n]*)','i').exec(raw)?.[1]?.trim();
export async function requestEdgeAudio(text,{speaker=EDGE_JORGE_SPEAKER,fetcher=fetch,now=Date.now,timeoutMs=25000,id=()=>crypto.randomUUID().replaceAll('-','')}={}){
 const ssml=edgeSsml(text,speaker),instant=now(),connectionId=id(),requestId=id();
 const url='https://speech.platform.bing.com/consumer/speech/synthesize/readaloud/edge/v1?TrustedClientToken='+EDGE_PUBLIC_CLIENT+'&ConnectionId='+connectionId+'&Sec-MS-GEC='+edgeClientToken(instant)+'&Sec-MS-GEC-Version=2-'+EDGE_CLIENT_VERSION;
 let response;
 try{response=await fetcher(url,{headers:{Upgrade:'websocket','User-Agent':'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/143.0.0.0 Safari/537.36 Edg/143.0.0.0',Origin:'chrome-extension://jdiccldimpdaibmpdkjnbmckianbfold','Cache-Control':'no-cache',Pragma:'no-cache','Sec-WebSocket-Version':'13',Cookie:'muid='+id().toUpperCase()+';'},redirect:'manual',signal:AbortSignal.timeout(10000)});}
 catch{throw failure('edge-voice-connect');}
 if(response.status!==101||!response.webSocket){await response.body?.cancel();throw failure('edge-voice-http-'+response.status,{status:response.status});}
 const ws=response.webSocket;ws.binaryType='arraybuffer';
 return new Promise((resolve,reject)=>{
  let done=false,sent=false,size=0;const parts=[],words=[];
  const finish=(error,result)=>{if(done)return;done=true;clearTimeout(timer);ws.removeEventListener('message',onMessage);ws.removeEventListener('close',onClose);ws.removeEventListener('error',onError);try{ws.close(1000);}catch{}error?reject(error):resolve(result);};
  const fail=reason=>finish(failure(reason,{sent}));
  const onClose=()=>fail(size?'edge-voice-incomplete':'edge-voice-empty');
  const onError=()=>fail('edge-voice-network');
  const onMessage=event=>{
   if(done)return;
   try{
    if(typeof event.data==='string'){
     if(event.data.length>100000)return fail('edge-voice-metadata-size');
     const split=event.data.indexOf('\r\n\r\n'),head=split<0?event.data:event.data.slice(0,split),path=header(head,'Path');
     if(path==='turn.end'){
      const bytes=new Uint8Array(Buffer.concat(parts,size));
      if(size<100||!(Buffer.from(bytes.subarray(0,3)).toString()==='ID3'||bytes[0]===255&&(bytes[1]&224)===224))return fail('edge-voice-format');
      return finish(null,{bytes,transcript:words.length?{results:{channels:[{alternatives:[{words}]}]}}:null});
     }
     if(path==='audio.metadata'){
      if(split<0)return fail('edge-voice-metadata');
      const body=JSON.parse(event.data.slice(split+4));
      if(!Array.isArray(body.Metadata)||body.Metadata.length>500)return fail('edge-voice-metadata');
      for(const m of body.Metadata){if(m.Type!=='WordBoundary')continue;const d=m.Data,start=d?.Offset/10000000,end=(d?.Offset+d?.Duration)/10000000,word=d?.text?.Text;
       if(typeof word!=='string'||word.length>200||!Number.isFinite(start)||!Number.isFinite(end)||start<0||end<=start||end>120||words.length>=600)return fail('edge-voice-metadata');
       words.push({word,start,end});
      }
     }else if(!['response','turn.start'].includes(path))return fail('edge-voice-protocol');
    }else{
     const bytes=event.data instanceof ArrayBuffer?new Uint8Array(event.data):ArrayBuffer.isView(event.data)?new Uint8Array(event.data.buffer,event.data.byteOffset,event.data.byteLength):null;
     if(!bytes||bytes.length<2)return fail('edge-voice-frame');
     const length=bytes[0]*256+bytes[1];if(length+2>bytes.length||length>8000)return fail('edge-voice-frame');
     const head=new TextDecoder().decode(bytes.subarray(2,2+length)),audio=bytes.subarray(2+length),type=header(head,'Content-Type');
     if(header(head,'Path')!=='audio'||type&&type!=='audio/mpeg'||!type&&audio.length)return fail('edge-voice-frame');
     if(!audio.length)return;
     size+=audio.length;if(size>1000000)return fail('edge-voice-size');parts.push(audio.slice());
    }
   }catch{fail('edge-voice-protocol');}
  };
  const timer=setTimeout(()=>fail('edge-voice-timeout'),timeoutMs);
  ws.addEventListener('message',onMessage);ws.addEventListener('close',onClose);ws.addEventListener('error',onError);
  try{
   ws.accept();const stamp=timestamp(instant);
   ws.send('X-Timestamp:'+stamp+'\r\nContent-Type:application/json; charset=utf-8\r\nPath:speech.config\r\n\r\n'+JSON.stringify({context:{synthesis:{audio:{metadataoptions:{sentenceBoundaryEnabled:'false',wordBoundaryEnabled:'true'},outputFormat:'audio-24khz-48kbitrate-mono-mp3'}}}})+'\r\n');
   sent=true;ws.send('X-RequestId:'+requestId+'\r\nContent-Type:application/ssml+xml\r\nX-Timestamp:'+stamp+'Z\r\nPath:ssml\r\n\r\n'+ssml);
  }catch{fail('edge-voice-network');}
 });
}
export async function edgeSpeechStatus(env,instant=Date.now()){
 const saved=await store(env.DB).first('SELECT value FROM runtime WHERE key=?','edge_voice_circuit'),circuit=saved?JSON.parse(saved.value):null;
 return{enabled:edgeSpeechEnabled(env),cloudVerified:env.EDGE_VOICE_CLOUD_VERIFIED==='true',accountRequired:false,officialAzureApi:false,remaining:null,remainingStatus:'consumer-service-balance-not-published',minimumIntervalSeconds:15,circuit:circuit?.until>instant?circuit:null};
}
export async function synthesizeEdgeSpeech(env,text,{speaker=edgeVoicePreference(env).speaker,fetcher=fetch,now=Date.now,onProvider,onTranscript,attemptId}={}){
 if(!edgeSpeechEnabled(env))throw failure('edge-voice-disabled');if(!validText(text)||!isEdgeSpeaker(speaker))throw Error('voice-input');
 const db=store(env.DB),instant=now(),saved=await db.first('SELECT value FROM runtime WHERE key=?','edge_voice_circuit'),circuit=saved?JSON.parse(saved.value):null;
 if(circuit?.until>instant)throw failure(circuit.reason,{retryAt:circuit.until});
 if(attemptId){if(!/^[a-f0-9]{32}$/.test(attemptId))throw Error('voice-input');const previous=await db.first('SELECT value FROM runtime WHERE key=?','edge_voice_request:'+attemptId);if(previous&&JSON.parse(previous.value).until>instant)throw failure('edge-voice-unconfirmed',{retryAt:JSON.parse(previous.value).until});}
 const slot=await db.first("INSERT INTO runtime(key,value) VALUES(?,CAST(? AS TEXT)) ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE CAST(runtime.value AS INTEGER)<=? RETURNING value",'edge_voice_next_slot',instant+15000,instant);
 if(!slot)throw failure('edge-voice-throttle',{retryAt:instant+15000,canFallback:false});
 if(attemptId)await db.set('edge_voice_request:'+attemptId,{state:'calling',until:instant+86400000});
 let result;
 try{result=await requestEdgeAudio(text,{speaker,fetcher,now});}
 catch(error){
  const reason=error.provider==='edge-speech'?error.message:'edge-voice-unavailable',until=instant+([403,429].includes(error.status)?300000:60000);
  await db.set('edge_voice_circuit',{reason,until,observedAt:instant});
  if(attemptId)await db.set('edge_voice_request:'+attemptId,{state:error.sent?'uncertain':'rejected',until:error.sent?instant+86400000:until});
  throw failure(reason,{status:error.status,sent:error.sent,retryAt:until});
 }
 if(attemptId)await db.set('edge_voice_request:'+attemptId,{state:'complete',until:instant+86400000}).catch(()=>{});
 if(result.transcript)await onTranscript?.(result.transcript);
 await onProvider?.(speaker);return result.bytes;
}
