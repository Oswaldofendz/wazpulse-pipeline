import {Buffer} from 'node:buffer';
import {store} from './store.js';

export const JORGE_SPEAKER='azure-jorge-es-mx';
export const AZURE_RESERVED_CHARACTER_LIMIT=450000;
export function azureSpeechEnabled(env){
 return env.AZURE_SPEECH_ENABLED==='true'&&env.AZURE_SPEECH_F0_VERIFIED==='true'&&env.AZURE_SPEECH_SKU==='F0'&&typeof env.AZURE_SPEECH_KEY==='string'&&env.AZURE_SPEECH_KEY.length>=20&&/^[a-z][a-z0-9]{2,30}$/.test(env.AZURE_SPEECH_REGION||'');
}
const monthFor=now=>new Date(now).toISOString().slice(0,7);
const resetFor=now=>{const d=new Date(now);return Date.UTC(d.getUTCFullYear(),d.getUTCMonth()+1,1);};
const failure=(reason,{retryAt,canFallback=true,status}={})=>Object.assign(Error(reason),{provider:'azure-speech',retryAt,canFallback,...(status?{status}:{})});
const escape=value=>value.replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&apos;'}[c]));
export function jorgeSsml(text){
 if(typeof text!=='string'||text.trim().length<15||text.length>1100||/[\u0000-\u0008\u000b\u000c\u000e-\u001f]/.test(text))throw Error('voice-input');
 // Match the approved default voice. Apply 1.25x once in the encoder, after
 // alignment; changing the provider's prosody as well would double the speed.
 return '<speak version="1.0" xmlns="http://www.w3.org/2001/10/synthesis" xml:lang="es-MX"><voice name="es-MX-JorgeNeural">'+escape(text)+'</voice></speak>';
}
export async function azureSpeechStatus(env,now=Date.now()){
 const db=store(env.DB),month=monthFor(now),budget=await db.first('SELECT value FROM runtime WHERE key=?','azure_speech_reserved:'+month),circuit=await db.first('SELECT value FROM runtime WHERE key=?','azure_speech_circuit');
 const saved=circuit?JSON.parse(circuit.value):null;
 return {enabled:azureSpeechEnabled(env),accountConfigured:Boolean(env.AZURE_SPEECH_KEY),freeTierVerified:env.AZURE_SPEECH_F0_VERIFIED==='true'&&env.AZURE_SPEECH_SKU==='F0',month,reservedCharacters:Number(budget?.value||0),localReservationLimit:AZURE_RESERVED_CHARACTER_LIMIT,publishedMonthlyFreeCharacters:500000,remaining:null,remainingStatus:'provider-balance-not-measured',resetAt:new Date(resetFor(now)).toISOString(),circuit:saved?.until>now?saved:null};
}
export async function synthesizeAzureSpeech(env,text,{fetcher=fetch,now=Date.now,onProvider}={}){
 const ssml=jorgeSsml(text),instant=now();
 if(!azureSpeechEnabled(env))throw failure('azure-voice-not-configured');
 const db=store(env.DB),saved=await db.first('SELECT value FROM runtime WHERE key=?','azure_speech_circuit'),circuit=saved?JSON.parse(saved.value):null;
 if(circuit?.until>instant)throw failure(circuit.reason,{retryAt:circuit.until});
 // Reserve the entire XML length, conservatively including markup. Reservations
 // are atomic, persist through uncertain requests, and are not an Azure balance.
 const reserved=await db.first("INSERT INTO runtime(key,value) VALUES(?,CAST(? AS TEXT)) ON CONFLICT(key) DO UPDATE SET value=CAST(CAST(runtime.value AS INTEGER)+? AS TEXT) WHERE CAST(runtime.value AS INTEGER)+?<=? RETURNING value",'azure_speech_reserved:'+monthFor(instant),ssml.length,ssml.length,ssml.length,AZURE_RESERVED_CHARACTER_LIMIT);
 if(!reserved)throw failure('azure-voice-reserved-quota',{retryAt:resetFor(instant)});
 const block=async(reason,until)=>db.set('azure_speech_circuit',{reason,until,observedAt:instant});
 let response;
 try{response=await fetcher('https://'+env.AZURE_SPEECH_REGION+'.tts.speech.microsoft.com/cognitiveservices/v1',{method:'POST',headers:{'Ocp-Apim-Subscription-Key':env.AZURE_SPEECH_KEY,'Content-Type':'application/ssml+xml','X-Microsoft-OutputFormat':'audio-24khz-96kbitrate-mono-mp3','User-Agent':'WaCapital'},body:ssml,redirect:'manual',signal:AbortSignal.timeout(20000)});}
 catch{await block('azure-voice-network',instant+120000);throw failure('azure-voice-unconfirmed',{canFallback:false,retryAt:instant+86400000});}
 if(!response.ok){
  const status=response.status,header=response.headers.get('retry-after'),seconds=header&&/^\d+$/.test(header)?Number(header):null,date=header?Date.parse(header):NaN;
  const until=instant+Math.min(86400000,Math.max(30000,seconds!==null?seconds*1000:Number.isFinite(date)?date-instant:status===401||status===403?3600000:60000));
  await response.body?.cancel();await block('azure-voice-http-'+status,until);
  throw failure('azure-voice-http-'+status,{status,retryAt:until});
 }
 const reader=response.body?.getReader(),parts=[];let size=0;
 if(!reader)throw failure('azure-voice-format');
 try{while(true){const {done,value}=await reader.read();if(done)break;size+=value.length;if(size>1000000){await reader.cancel();throw failure('azure-voice-size');}parts.push(value);}}
 catch(error){if(error.provider==='azure-speech')throw error;await block('azure-voice-network',instant+120000);throw failure('azure-voice-unconfirmed',{canFallback:false,retryAt:instant+86400000});}
 finally{reader.releaseLock();}
 const bytes=new Uint8Array(Buffer.concat(parts,size));
 if(size<100||!(Buffer.from(bytes.subarray(0,3)).toString()==='ID3'||bytes[0]===255&&(bytes[1]&224)===224))throw failure('azure-voice-format');
 await onProvider?.(JORGE_SPEAKER);return bytes;
}
