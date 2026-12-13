import{BALANCED_JORGE}from'../assets/voice-profiles.js';
import {digest} from './domain.js';
import {store} from './store.js';
import {validSpeech,VOICE_DIRECTION} from './hf-speech.js';
import {STORAGE_LIMIT_BYTES} from './storage.js';

const schema=`CREATE TABLE IF NOT EXISTS narration_cache(cache_key TEXT PRIMARY KEY,speaker TEXT NOT NULL,audio BLOB NOT NULL,timing TEXT NOT NULL,created_at INTEGER NOT NULL,expires_at INTEGER NOT NULL)`;
const initialized=new WeakMap();
export async function ensureNarrationCache(binding){
 if(!initialized.has(binding))initialized.set(binding,binding.prepare(schema).bind().run().catch(e=>{initialized.delete(binding);throw e;}));
 await initialized.get(binding);
}
const keyFor=async(script,speaker)=>digest(JSON.stringify({version:'voice-alignment-v1',speaker,direction:speaker===BALANCED_JORGE.speaker?BALANCED_JORGE:speaker==='qwen-natural-es'?VOICE_DIRECTION:null,text:script.text,beats:script.beats.map(b=>b.voice)}));
function validTiming(timing,script){
 if(timing?.kind!=='asr-aligned'||!Array.isArray(timing.words)||!Array.isArray(timing.cues)||!Array.isArray(timing.beatStarts)||timing.beatStarts.length!==script.beats.length||!Number.isFinite(timing.speechEnd)||timing.speechEnd<=0||timing.speechEnd>55)return false;
 const words=script.beats.flatMap((b,beat)=>b.voice.trim().replace(/([\p{L}\p{N}])$/u,'$1.').split(/\s+/).map(text=>({text,beat})));
 const flat=timing.cues.flatMap(c=>Array.isArray(c.words)?c.words:[]);
 return words.length===timing.words.length&&timing.words.every((w,i)=>w.text===words[i].text&&w.beat===words[i].beat&&Number.isFinite(w.start)&&Number.isFinite(w.end)&&w.start>=0&&w.end>w.start&&w.end<=45)&&flat.length===words.length&&flat.every((w,i)=>w.text===timing.words[i].text&&w.start===timing.words[i].start&&w.end===timing.words[i].end&&w.beat===timing.words[i].beat)&&timing.cues.every(c=>Number.isFinite(c.start)&&Number.isFinite(c.end)&&c.end>c.start)&&timing.beatStarts.every(n=>Number.isFinite(n)&&n>=0&&n<=45);
}
export function narrationCache(env,{now=Date.now}={}){
 const db=store(env.DB);
 return {
  async get(script,speaker){
   await ensureNarrationCache(env.DB);const key=await keyFor(script,speaker),row=await db.first('SELECT speaker,timing,hex(audio) AS audio_hex FROM narration_cache WHERE cache_key=? AND expires_at>?',key,now());if(!row)return null;
   try{const bytes=Buffer.from(row.audio_hex,'hex'),timing=JSON.parse(row.timing);if(!validSpeech(bytes)||!validTiming(timing,script))throw Error('invalid-cache');return{bytes,timing,speaker:row.speaker};}
   catch{await db.run('DELETE FROM narration_cache WHERE cache_key=?',key);return null;}
  },
  async put(script,requestedSpeaker,actualSpeaker,bytes,timing){
   if(bytes.length>1800000||!validSpeech(bytes)||!validTiming(timing,script))return false;
   const probe=await env.DB.prepare('SELECT 1 AS storage_probe').bind().all(),size=probe.meta?.size_after;
   if(!Number.isSafeInteger(size)||size+bytes.length+2000000>=STORAGE_LIMIT_BYTES)return false;
   await ensureNarrationCache(env.DB);const key=await keyFor(script,requestedSpeaker),instant=now(),ttl=requestedSpeaker===actualSpeaker?86400000:1800000;
   // Two complete narrations at most (3.6 MB maximum). A temporary fallback
   // expires sooner so it cannot replace the expressive primary indefinitely.
   await env.DB.batch([
    env.DB.prepare('DELETE FROM narration_cache WHERE expires_at<=?').bind(instant),
    env.DB.prepare('INSERT OR REPLACE INTO narration_cache(cache_key,speaker,audio,timing,created_at,expires_at) VALUES(?,?,?,?,?,?)').bind(key,actualSpeaker,bytes.buffer.slice(bytes.byteOffset,bytes.byteOffset+bytes.byteLength),JSON.stringify(timing),instant,instant+ttl),
    env.DB.prepare('DELETE FROM narration_cache WHERE cache_key NOT IN (SELECT cache_key FROM narration_cache ORDER BY created_at DESC,cache_key LIMIT 2)').bind()
   ]);return true;
  }
 };
}
