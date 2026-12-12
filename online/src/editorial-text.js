import{groqPayload}from'./groq-structured.js';
import{store}from'./store.js';
import{readBounded}from'./io.js';
import{SCRIPT_MODEL}from'./editorial-models.js';

export const GROQ_SCRIPT_MODEL='openai/gpt-oss-120b';
export const groqTextEnabled=env=>Boolean(env.GROQ_API_KEY)&&env.GROQ_FREE_VERIFIED==='true';
// Cloudflare remains the configured route until a separate free account has
// actually been connected and verified. Never interpret another model as quota.
export function editorialTextStatus(env){return{routes:[...(groqTextEnabled(env)?['groq-free']:[]),'cloudflare'],groq:{configured:Boolean(env.GROQ_API_KEY),freeAccountVerified:env.GROQ_FREE_VERIFIED==='true',enabled:groqTextEnabled(env),model:GROQ_SCRIPT_MODEL},independentOfVoice:true};}
export async function editorialTextState(env,instant=Date.now()){
 const status=editorialTextStatus(env);if(!env.DB)return status;
 const db=store(env.DB),rows=await db.all('SELECT key,value FROM runtime WHERE key IN (?,?)','editorial_text_circuit:groq','editorial_text_usage:groq');
 const circuit=rows.find(r=>r.key==='editorial_text_circuit:groq'),usage=rows.find(r=>r.key==='editorial_text_usage:groq');
 let waiting=[];try{waiting=await db.all("SELECT j.story_id AS id,j.delivery,j.approved_at AS approvedAt,j.lease_until AS retryAt,n.state AS stage,n.script IS NOT NULL AS hasScript,n.mp3 IS NOT NULL AS hasAudio,j.file_id IS NOT NULL AS hasDeliveredFile,j.message_id IS NOT NULL AS hasFinalMessage,EXISTS(SELECT 1 FROM narration_requests r WHERE r.story_id=j.story_id AND r.state='generating') AS acceptedVoiceRequest FROM video_jobs j JOIN news_narration n ON n.story_id=j.story_id WHERE j.state='motion-narration' AND j.error='cloudflare-shared-neuron-quota' ORDER BY j.created_at LIMIT 3");}catch(e){if(!/no such table/i.test(e.message))throw e;}
 return{...status,waitingForCloudflare:waiting,groq:{...status.groq,circuit:circuit&&JSON.parse(circuit.value).until>instant?JSON.parse(circuit.value):null,lastObserved:usage?JSON.parse(usage.value):null}};
}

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
function transportKind(error){
 const message=String(error?.message||'');
 if(/fetcher is not a function|not callable/i.test(message))return'request-client';
 if(/Illegal invocation|does not implement interface/i.test(message))return'fetch-binding';
 if(/redirect/i.test(message))return'redirect-compatibility';
 if(/D1_|SQLITE|database/i.test(message))return'database';
 if(/Too many (?:subrequests|API requests)|query limit/i.test(message))return'worker-request-limit';
 if(['TimeoutError','AbortError'].includes(error?.name))return'timeout';
 return'network-or-runtime';
}
export async function generateEditorialText(env,args,{fetcher=fetch,now=Date.now,validateResponse,structured=false,preferCloudflare=false}={}){
 const db=env.DB?store(env.DB):null,instant=now(),waits=[];let rejected,cloudFailure;
 if(preferCloudflare){try{if(cloudFailure)throw cloudFailure;const result={...await env.AI.run(SCRIPT_MODEL,args),provider:'cloudflare',model:SCRIPT_MODEL};return{...result,...(validateResponse?{validated:validateResponse(result)}:{})};}catch(e){cloudFailure=e;}}
 if(groqTextEnabled(env)){
  const saved=await db?.first('SELECT value FROM runtime WHERE key=?','editorial_text_circuit:groq'),circuit=saved?JSON.parse(saved.value):null;
  if(circuit?.until>instant)waits.push(circuit.until);
  else try{
   const strict=structured&&env.GROQ_STRUCTURED_OUTPUT_ENABLED==='true',request=body=>fetcher('https://api.groq.com/openai/v1/chat/completions',{method:'POST',redirect:'manual',headers:{Authorization:'Bearer '+env.GROQ_API_KEY,'Content-Type':'application/json'},body:JSON.stringify(body),signal:AbortSignal.timeout(25000)});
   let usedStrict=strict,response=await request(groqPayload(args,{structured,strict}));
   if(strict&&response.status===400){usedStrict=false;await response.body?.cancel();response=await request(groqPayload(args,{structured,strict:false}));}

   if(db){const remaining=name=>{const h=response.headers.get(name),n=Number(h);return h!==null&&Number.isFinite(n)&&n>=0?n:null;};await db.set('editorial_text_usage:groq',{at:instant,status:response.status,remainingRequests:remaining('x-ratelimit-remaining-requests'),remainingTokens:remaining('x-ratelimit-remaining-tokens'),scope:'organization-header-observation',remainingIsCurrentBalance:false});}
   if(!response.ok){const error=Error(response.status===429?'groq-text-rate-limit':[401,403].includes(response.status)?'groq-text-connection':'groq-text-unavailable');error.retryAt=response.status===429?groqWait(response,instant):instant+([400,401,403,404].includes(response.status)?86400000:90000);await response.body?.cancel();throw error;}
   const result=JSON.parse(await readBounded(response,50000)),content=result.choices?.[0]?.message?.content;
   if(result.choices?.[0]?.finish_reason!=='stop'||typeof content!=='string'||content.length>8500)throw Error('groq-text-incomplete');
   const value={response:content,provider:'groq-free',model:GROQ_SCRIPT_MODEL,structuredMode:usedStrict?'strict-json-schema':'json-object'},validated=validateResponse?.(value);
   if(db)await db.run('DELETE FROM runtime WHERE key=?','editorial_text_circuit:groq');
   return{...value,...(validateResponse?{validated}:{})};
  }catch(error){if(/^script-/.test(error.message)){rejected=error;}else{const until=error.retryAt||instant+60000;waits.push(until);await db?.set('editorial_text_circuit:groq',{until,reason:/^groq-text-/.test(error.message)?error.message:/^script-/.test(error.message)?'groq-text-invalid-response':'groq-text-transport',...(!/^groq-text-|^script-/.test(error.message)?{failureKind:transportKind(error),errorType:['TypeError','Error','AbortError','TimeoutError','SyntaxError'].includes(error.name)?error.name:'Error'}:{})});}}
 }
 try{const result={...await env.AI.run(SCRIPT_MODEL,args),provider:'cloudflare',model:SCRIPT_MODEL};return{...result,...(validateResponse?{validated:validateResponse(result)}:{})};}
 catch(error){if(/^script-/.test(error.message))throw error;if(rejected)throw rejected;if(!waits.length)throw error;const earliest=Math.min(...waits,...(error.retryAt?[error.retryAt]:[]));throw Object.assign(Error('editorial-text-providers-wait'),{retryAt:earliest});}
}
