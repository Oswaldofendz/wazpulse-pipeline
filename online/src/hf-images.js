import {Buffer} from 'node:buffer';
import {readBounded,ServiceError} from './io.js';
import {digest} from './domain.js';
import {store} from './store.js';
import {HF_SPACE,HF_ZSPACE} from './hf-endpoints.js';
export {HF_SPACE,HF_ZSPACE};

// The model author's public Gradio API. This is ZeroGPU, not the paid
// Inference Providers API. Anonymous usage cannot spend account credits.
const eventPattern=/^([a-f0-9]{32})(?::([a-zA-Z0-9-]{1,100}))?$/;
// Match the official Gradio client's Space authentication. Hub identity
// requests still use Authorization; the Space proxy uses x-hf-authorization.
export const hfSpaceHeaders=token=>token?{'x-hf-authorization':'Bearer '+token}:{};
export async function hfAccount(env,fetcher=fetch,instant=Date.now()){
  if(!env.HF_SPACES_TOKEN)return {configured:false,usable:false,identity:'anonymous'};
  const db=store(env.DB),hash=await digest(env.HF_SPACES_TOKEN),saved=await db.first("SELECT value FROM runtime WHERE key='hf_account_check'");
  if(saved){const cached=JSON.parse(saved.value);if(cached.hash===hash&&instant<(cached.expiresAt||cached.checkedAt+86400000)){const {hash:_,...publicState}=cached;return publicState;}}
  let freeAccount=false,verified=false;
  try{const response=await fetcher('https://huggingface.co/api/whoami-v2',{headers:{Authorization:'Bearer '+env.HF_SPACES_TOKEN},redirect:'manual',signal:AbortSignal.timeout(10000)});if(response.ok){const user=JSON.parse(await readBounded(response,100000));verified=true;freeAccount=user.type==='user'&&user.isPro===false;}}catch{}
  // Never change to anonymous identity when a configured account cannot be
  // verified. An outage is not permission to consume a second quota pool.
  const result={configured:true,usable:freeAccount,freeAccount,identity:'account',checkedAt:instant,expiresAt:instant+(verified?86400000:300000),...(!verified?{reason:'verification-unavailable'}:{})};
  await db.set('hf_account_check',{...result,hash});return result;
}
export async function submitHfImage(brief,fetcher=fetch,model='flux',token){
  const seed=crypto.getRandomValues(new Uint32Array(1))[0]%2147483647;
  const z=model==='z-image-turbo',origin=z?HF_ZSPACE:HF_SPACE,api=z?'generate_image':'infer';
  const width=brief.width===576&&brief.height===1024?576:768,height=width===576?1024:768;
  const response=await fetcher(origin+'/gradio_api/call/'+api,{method:'POST',headers:{'Content-Type':'application/json',...hfSpaceHeaders(token)},body:JSON.stringify({data:z?[brief.prompt,height,width,9,seed,false]:[brief.prompt,seed,false,width,height,4]}),redirect:'manual',signal:AbortSignal.timeout(15000)});
  if(!response.ok)throw new ServiceError('hf-submit',response.status);
  const data=JSON.parse(await readBounded(response,8000));
  if(!/^[a-f0-9]{32}$/.test(data.event_id||''))throw new ServiceError('hf-event');
  const replica=response.headers.get('x-proxied-replica');
  return (z?'z|':'')+data.event_id+(replica&&/^[a-zA-Z0-9-]{1,100}$/.test(replica)?':'+replica:'');
}
export async function pollHfImage(eventId,fetcher=fetch,token){
  const z=String(eventId).startsWith('z|');if(z)eventId=eventId.slice(2);
  if(!eventPattern.test(eventId||''))throw new ServiceError('hf-event');
  const origin=z?HF_ZSPACE:HF_SPACE,api=z?'generate_image':'infer';
  const [,id,replica]=eventPattern.exec(eventId),prefix=replica?'/--replicas/'+replica:'',base=origin+prefix;
  let events;
  for(let attempt=0;attempt<4;attempt++){
    try{
      const response=await fetcher(base+'/gradio_api/call/'+api+'/'+id,{headers:hfSpaceHeaders(token),redirect:'manual',signal:AbortSignal.timeout(8000)});
      if([403,404].includes(response.status)){await response.body?.cancel();continue;}if([502,503].includes(response.status))return {state:'pending'};
      if(!response.ok)throw new ServiceError('hf-poll',response.status);events=await readBounded(response,50000);
    }catch(error){if(['AbortError','TimeoutError'].includes(error?.name))return {state:'pending'};if(error?.name==='TypeError'||/Failed to fetch/i.test(error?.message||''))continue;throw error;}
    const error=/event:\s*error\s+data:\s*([^\n]*)/.exec(events);
    if(error){if(/404:\s*Not Found|session.not.found/i.test(error[1])){events=null;continue;}return {state:'failed',quota:/quota|exceed|GPU.*(?:limit|duration)/i.test(error[1]),reason:error[1].replace(/[\u0000-\u001f<>]/g,' ').slice(0,240)};}
    break;
  }
  if(!events)return {state:'pending'};
  const complete=/event:\s*complete\s+data:\s*([^\n]+)/.exec(events);
  if(!complete)return {state:'pending'};
  const file=JSON.parse(complete[1])?.[0],url=new URL(file?.url||'',origin);
  const path=prefix&&url.pathname.startsWith(prefix+'/')?url.pathname.slice(prefix.length):url.pathname;
  if(url.origin!==origin||url.username||url.password||url.search||url.hash||!/^\/gradio_api\/file=\/tmp\/gradio\/[a-f0-9]{64}\/[a-zA-Z0-9_.-]+\.(?:png|webp|jpe?g)$/.test(path))throw new ServiceError('hf-image-url');
  let response;
  for(let attempt=0;attempt<4;attempt++){
    try{response=await fetcher(base+path,{headers:hfSpaceHeaders(token),redirect:'manual',signal:AbortSignal.timeout(15000)});}catch(error){if(error?.name==='TypeError'||/Failed to fetch/i.test(error?.message||''))continue;throw error;}
    if([403,404].includes(response.status)){await response.body?.cancel();response=null;continue;}if([502,503].includes(response.status))return {state:'pending'};
    if(!response.ok)throw new ServiceError('hf-image',response.status);break;
  }
  if(!response)return {state:'pending'};
  const reader=response.body?.getReader();if(!reader)throw new ServiceError('hf-image');
  let size=0;const chunks=[];
  try{while(true){const part=await reader.read();if(part.done)break;size+=part.value.length;if(size>1250000){await reader.cancel();throw new ServiceError('hf-image-size');}chunks.push(part.value);}}
  finally{reader.releaseLock();}
  return {state:'ready',image:Buffer.concat(chunks,size).toString('base64')};
}
