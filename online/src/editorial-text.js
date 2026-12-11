import{store}from'./store.js';
import{readBounded}from'./io.js';
import{SCRIPT_MODEL}from'./editorial-models.js';

export const GROQ_SCRIPT_MODEL='openai/gpt-oss-120b';
export const groqTextEnabled=env=>Boolean(env.GROQ_API_KEY)&&env.GROQ_FREE_VERIFIED==='true';
// Cloudflare remains the configured route until a separate free account has
// actually been connected and verified. Never interpret another model as quota.
export function editorialTextStatus(env){return{routes:[...(groqTextEnabled(env)?['groq-free']:[]),'cloudflare'],groq:{configured:Boolean(env.GROQ_API_KEY),freeAccountVerified:env.GROQ_FREE_VERIFIED==='true',enabled:groqTextEnabled(env),model:GROQ_SCRIPT_MODEL},independentOfVoice:true};}

export async function independentTextReady(env,instant){
 if(!groqTextEnabled(env))return false;
 const row=await store(env.DB).first('SELECT value FROM runtime WHERE key=?','editorial_text_circuit:groq');
 return !row||JSON.parse(row.value).until<=instant;
}
// Reconsider only unsubmitted scripts waiting for Cloudflare when a genuinely
// independent route is available. Voice requests and provider quotas survive.
export async function resumeIndependentScripts(env,instant){
 if(!await independentTextReady(env,instant))return false;
 const db=store(env.DB),row=await db.first("SELECT j.story_id FROM video_jobs j JOIN news_narration n ON n.story_id=j.story_id WHERE j.state='motion-narration' AND j.delivery='sent' AND j.error='cloudflare-shared-neuron-quota' AND j.lease_until>? AND j.approved_at IS NULL AND j.file_id IS NULL AND j.message_id IS NULL AND n.state='script-wait' AND n.script IS NULL AND n.mp3 IS NULL AND NOT EXISTS(SELECT 1 FROM narration_requests r WHERE r.story_id=j.story_id AND r.state='generating') ORDER BY j.created_at LIMIT 1",instant);
 if(!row)return false;
 await db.run("UPDATE video_jobs SET lease_until=0 WHERE story_id=? AND state='motion-narration' AND error='cloudflare-shared-neuron-quota'",row.story_id);
 await db.run('DELETE FROM runtime WHERE key=?','narration_retry:'+row.story_id);
 return true;
}

function groqWait(response,instant){
 const value=response.headers.get('retry-after'),seconds=Number(value);
 const until=value?(Number.isFinite(seconds)?instant+seconds*1000:Date.parse(value)):instant+60000;
 return Math.min(instant+86400000,Math.max(instant+1000,Number.isFinite(until)?until:instant+60000));
}
export async function generateEditorialText(env,args,{fetcher=fetch,now=Date.now,validateResponse}={}){
 const db=env.DB?store(env.DB):null,instant=now(),waits=[];
 if(groqTextEnabled(env)){
  const saved=await db?.first('SELECT value FROM runtime WHERE key=?','editorial_text_circuit:groq'),circuit=saved?JSON.parse(saved.value):null;
  if(circuit?.until>instant)waits.push(circuit.until);
  else try{
   const response=await fetcher('https://api.groq.com/openai/v1/chat/completions',{method:'POST',redirect:'error',headers:{Authorization:'Bearer '+env.GROQ_API_KEY,'Content-Type':'application/json'},body:JSON.stringify({model:GROQ_SCRIPT_MODEL,messages:[...args.messages,{role:'user',content:'Devuelve únicamente el objeto JSON de este esquema: '+JSON.stringify(args.response_format.json_schema)}],response_format:{type:'json_object'},reasoning_effort:'low',temperature:args.temperature,max_completion_tokens:2600}),signal:AbortSignal.timeout(25000)});
   if(!response.ok){const error=Error(response.status===429?'groq-text-rate-limit':[401,403].includes(response.status)?'groq-text-connection':'groq-text-unavailable');error.retryAt=response.status===429?groqWait(response,instant):instant+([400,401,403,404].includes(response.status)?86400000:90000);await response.body?.cancel();throw error;}
   const result=JSON.parse(await readBounded(response,50000)),content=result.choices?.[0]?.message?.content;
   if(result.choices?.[0]?.finish_reason!=='stop'||typeof content!=='string'||content.length>8500)throw Error('groq-text-incomplete');
   const value={response:content,provider:'groq-free',model:GROQ_SCRIPT_MODEL},validated=validateResponse?.(value);
   if(db)await db.run('DELETE FROM runtime WHERE key=?','editorial_text_circuit:groq');
   return{...value,...(validateResponse?{validated}:{})};
  }catch(error){const until=error.retryAt||instant+60000;waits.push(until);await db?.set('editorial_text_circuit:groq',{until,reason:/^groq-text-/.test(error.message)?error.message:/^script-/.test(error.message)?'groq-text-invalid-response':'groq-text-transport'});}
 }
 try{const result={...await env.AI.run(SCRIPT_MODEL,args),provider:'cloudflare',model:SCRIPT_MODEL};return{...result,...(validateResponse?{validated:validateResponse(result)}:{})};}
 catch(error){if(!waits.length||/^script-/.test(error.message))throw error;const earliest=Math.min(...waits,...(error.retryAt?[error.retryAt]:[]));throw Object.assign(Error('editorial-text-providers-wait'),{retryAt:earliest});}
}
