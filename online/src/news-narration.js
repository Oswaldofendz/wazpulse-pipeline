import{Buffer}from'node:buffer';
import{store}from'./store.js';
import{generateNarrative,alignNarrative,validateNarrative}from'./news-narrative.js';
const DAY=86400000;
const schemas=[`CREATE TABLE IF NOT EXISTS news_narration(story_id TEXT PRIMARY KEY REFERENCES stories(id),state TEXT NOT NULL DEFAULT 'script',script TEXT,mp3 BLOB,timing TEXT,speaker TEXT NOT NULL DEFAULT 'aquila',day TEXT,error TEXT,updated_at INTEGER NOT NULL)`,`CREATE TABLE IF NOT EXISTS narration_budget(day TEXT PRIMARY KEY,scripts INTEGER NOT NULL DEFAULT 0,voice_calls INTEGER NOT NULL DEFAULT 0,characters INTEGER NOT NULL DEFAULT 0,alignments INTEGER NOT NULL DEFAULT 0)`];
const initialized=new WeakMap();
export async function ensureNarrationSchema(binding){if(!initialized.has(binding))initialized.set(binding,binding.batch(schemas.map(s=>binding.prepare(s).bind())).catch(e=>{initialized.delete(binding);throw e;}));await initialized.get(binding);}
const timeout=async(task,ms)=>{let t;try{return await Promise.race([task,new Promise((_,reject)=>{t=setTimeout(()=>reject(Error('narration-timeout')),ms);})]);}finally{clearTimeout(t);}};
export async function synthesizeNarration(env,text,speaker='aquila'){
 if(!['aquila','estrella','selena','javier','diana','sirio','nestor','alvaro','carina','celeste'].includes(speaker)||typeof text!=='string'||text.length>420)throw Error('voice-input');
 const result=await env.AI.run('@cf/deepgram/aura-2-es',{text,speaker,encoding:'mp3'});let response;
 if(result?.getReader)response=new Response(result);else if(result instanceof Uint8Array||result instanceof ArrayBuffer)response=new Response(result);else if(typeof result?.audio==='string')response=new Response(Buffer.from(result.audio,'base64'));else throw Error('voice-response');
 const reader=response.body.getReader(),parts=[];let size=0;try{while(true){const x=await reader.read();if(x.done)break;size+=x.value.length;if(size>500000){await reader.cancel();throw Error('voice-size');}parts.push(x.value);}}finally{reader.releaseLock();}
 const bytes=new Uint8Array(Buffer.concat(parts,size));if(bytes.length<100||!(Buffer.from(bytes.subarray(0,3)).toString()==='ID3'||bytes[0]===255&&(bytes[1]&224)===224))throw Error('voice-format');return bytes;
}
export function createNarration(env,{now=Date.now,script=generateNarrative,speak=synthesizeNarration,transcribe}={}){
 const db=store(env.DB);
 async function next(id,story,plan){
  await ensureNarrationSchema(env.DB);const instant=now(),day=new Date(instant).toISOString().slice(0,10),speaker=plan.voice||'aquila';
  await db.run('INSERT OR IGNORE INTO news_narration(story_id,speaker,updated_at) VALUES(?,?,?)',id,speaker,instant);
  let row=await db.first('SELECT * FROM news_narration WHERE story_id=?',id);if(row.state==='ready')return{state:'ready',script:JSON.parse(row.script),timing:JSON.parse(row.timing),audio:Buffer.from(row.mp3).toString('base64'),speaker:row.speaker};
  if(/calling|wait/.test(row.state)&&row.day===day)return{state:'wait',reason:row.error||'narration-unconfirmed',until:row.updated_at+DAY};
  await db.run('INSERT OR IGNORE INTO narration_budget(day) VALUES(?)',day);
  const stage=row.mp3?'align':row.script?'voice':'script';
  try{
   if(stage==='script'){
    if(!await db.first('UPDATE narration_budget SET scripts=scripts+1 WHERE day=? AND scripts<6 RETURNING scripts',day))return{state:'wait',reason:'script-budget',until:instant+DAY};
    await db.run("UPDATE news_narration SET state='script-calling',day=?,updated_at=? WHERE story_id=?",day,instant,id);
    const value=await timeout(script(env,story,plan),16000);await db.run("UPDATE news_narration SET state='voice',script=?,error=NULL WHERE story_id=?",JSON.stringify(value),id);return{state:'script-ready'};
   }
   const narration=JSON.parse(row.script);
   if(stage==='voice'){
    if(!await db.first('UPDATE narration_budget SET voice_calls=voice_calls+1,characters=characters+? WHERE day=? AND voice_calls<4 AND characters+?<=1200 RETURNING voice_calls',narration.text.length,day,narration.text.length))return{state:'wait',reason:'voice-budget',until:instant+DAY};
    await db.run("UPDATE news_narration SET state='voice-calling',day=?,updated_at=? WHERE story_id=?",day,instant,id);
    const bytes=await timeout(speak(env,narration.text,speaker),25000);await db.run("UPDATE news_narration SET state='align',mp3=?,error=NULL WHERE story_id=?",bytes.buffer.slice(bytes.byteOffset,bytes.byteOffset+bytes.byteLength),id);return{state:'voice-ready'};
   }
   if(!await db.first('UPDATE narration_budget SET alignments=alignments+1 WHERE day=? AND alignments<4 RETURNING alignments',day))return{state:'wait',reason:'alignment-budget',until:instant+DAY};
   await db.run("UPDATE news_narration SET state='align-calling',day=?,updated_at=? WHERE story_id=?",day,instant,id);
   const audio=new Uint8Array(row.mp3),raw=await timeout(transcribe?transcribe(audio):env.AI.run('@cf/deepgram/nova-3',{audio:{body:new Response(audio).body,contentType:'audio/mpeg'},language:'es',punctuate:true,numerals:false}),25000),timing=alignNarrative(narration,raw);
   await db.run("UPDATE news_narration SET state='ready',timing=?,error=NULL WHERE story_id=?",JSON.stringify(timing),id);return{state:'alignment-ready'};
  }catch(error){const reason=String(error?.message||'unavailable').replace(/hf_[a-zA-Z0-9]+/g,'[redacted]').slice(0,180);
   // A confirmed invalid text response may be corrected within the same small
   // daily text budget. An uncertain voice request is never submitted twice.
   const repair=stage==='script'&&/^script-/.test(reason);
   await db.run("UPDATE news_narration SET state=?,error=?,day=?,updated_at=? WHERE story_id=?",repair?'script':stage+'-wait',reason,day,instant,id);return repair?{state:'script-retry',reason}:{state:'wait',reason,until:instant+DAY};}
 }
 async function material(id){await ensureNarrationSchema(env.DB);const row=await db.first('SELECT state,script,timing,speaker,error,mp3 FROM news_narration WHERE story_id=?',id);return row?{...row,script:row.script?JSON.parse(row.script):null,timing:row.timing?JSON.parse(row.timing):null}:null;}
 async function editScript(id,value){
  await ensureNarrationSchema(env.DB);const job=await db.first("SELECT j.plan,s.title,s.snippet FROM video_jobs j JOIN motion_sources m ON m.story_id=j.story_id JOIN stories s ON s.id=m.parent_id WHERE j.story_id=? AND j.state='motion-narration' AND j.message_id IS NULL AND j.file_id IS NULL AND j.approved_at IS NULL AND s.state='approved'",id);if(!job)return{state:'not-editable'};
  if(value?.action==='draft'){
   const day=new Date(now()).toISOString().slice(0,10);await db.run('INSERT OR IGNORE INTO narration_budget(day) VALUES(?)',day);
   if(!await db.first('UPDATE narration_budget SET scripts=scripts+1 WHERE day=? AND scripts<6 RETURNING scripts',day))return{state:'script-budget'};
   try{return{state:'candidate',script:await timeout(script(env,job,JSON.parse(job.plan)),16000)};}catch(e){return{state:'invalid-candidate',reason:String(e.message).slice(0,180)};}
  }
  const row=await db.first('SELECT state,script,mp3 FROM news_narration WHERE story_id=?',id);if(!row||!/^(script|script-wait|ready)$/.test(row.state))return{state:'not-editable'};
  let validated;try{validated=validateNarrative(job,JSON.parse(job.plan),value);}catch{return{state:'invalid-script'};}
  if(row.mp3){if(validated.text!==JSON.parse(row.script).text)return{state:'voice-already-generated'};await db.run('UPDATE news_narration SET script=? WHERE story_id=?',JSON.stringify(validated),id);return{state:'headlines-updated'};}
  await env.DB.batch([env.DB.prepare("UPDATE news_narration SET script=?,state='voice',error=NULL WHERE story_id=?").bind(JSON.stringify(validated),id),env.DB.prepare('UPDATE video_jobs SET lease_until=0,error=NULL WHERE story_id=?').bind(id)]);return{state:'script-ready'};
 }
 return{next,material,editScript};
}
