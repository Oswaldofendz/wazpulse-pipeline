import {Buffer} from 'node:buffer';
import {store} from './store.js';
import {digest} from './domain.js';
import {nextUtcDay} from './media-quota.js';

export const CLASSIC_IMAGE_ORIGIN='https://image.pollinations.ai';
export const classicLimit=env=>/^\d{1,2}$/.test(String(env.DAILY_POLLINATIONS_CLASSIC_LIMIT))?Math.min(20,Number(env.DAILY_POLLINATIONS_CLASSIC_LIMIT)):12;
const healthKey='image_health:pollinations-classic',slotKey='pollinations_classic_slot';
const decode=row=>row?JSON.parse(row.value):null;

export async function classicImage(env,id,brief,{fetcher=fetch,now=Date.now,onReady}={}){
 if(env.POLLINATIONS_CLASSIC_ENABLED!=='true'||!classicLimit(env))return{state:'disabled'};
 const db=store(env.DB),instant=now(),day=new Date(instant).toISOString().slice(0,10),key='image_attempt:'+id+':pollinations-classic:'+day;
 const [prior,health]=await Promise.all([db.first('SELECT value FROM runtime WHERE key=?',key),db.first('SELECT value FROM runtime WHERE key=?',healthKey)]);
 const old=decode(prior),known=decode(health);
 if(known?.until>instant)return{state:'waiting',retryAt:known.until,reason:known.reason};
 if(old?.attempts>=3)return{state:'waiting',retryAt:nextUtcDay(instant),reason:'image-attempt-cap'};
 if(old?.retryAt>instant)return{state:'waiting',retryAt:old.retryAt,reason:'attempt-cooldown'};
 // One anonymous request at a time, then at least 45 seconds between requests.
 // The owner prevents a late invocation from releasing another one's lease.
 const owner=crypto.randomUUID();
 const slot=await db.first("INSERT INTO runtime(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE json_extract(runtime.value,'$.until')<=? RETURNING key",slotKey,JSON.stringify({owner,until:instant+90000}),instant);
 if(!slot)return{state:'waiting',retryAt:instant+45000,reason:'shared-ip-slot'};
 let attempt,contacted=false,reason=null,status=0,retry=instant+300000;
 try{
  await db.run("INSERT OR IGNORE INTO image_provider_budget(day,provider,used) VALUES(?,'pollinations-classic',0)",day);
  if(!await db.first("UPDATE image_provider_budget SET used=used+1 WHERE day=? AND provider='pollinations-classic' AND used<? RETURNING used",day,classicLimit(env)))return{state:'waiting',retryAt:nextUtcDay(instant),reason:'internal-cap'};
  attempt={at:instant,attempts:(old?.attempts||0)+1,retryAt:instant+300000,state:'calling'};await db.set(key,attempt);
  const seed=parseInt((await digest(id+'|'+brief.prompt)).slice(0,8),16)%2147483647,url=new URL(CLASSIC_IMAGE_ORIGIN+'/prompt/'+encodeURIComponent(brief.prompt.slice(0,2048)));
  const portrait=brief.width&&brief.height&&brief.height>brief.width;url.searchParams.set('width',portrait?'576':'768');url.searchParams.set('height',portrait?'1024':'768');url.searchParams.set('seed',String(seed));url.searchParams.set('safe','true');
  url.searchParams.set('model','flux');url.searchParams.set('enhance','false');
  // This separate anonymous service keeps its watermark. Never send account
  // keys, follow redirects to the paid gen API or answer payment challenges.
  contacted=true;
  const response=await fetcher(url.href,{headers:{Accept:'image/jpeg'},redirect:'manual',signal:AbortSignal.timeout(75000)});status=response.status;
  const raw=response.headers.get('Retry-After'),seconds=raw===null?NaN:Number(raw),date=Date.parse(raw||''),delay=Number.isFinite(seconds)&&seconds>=0?seconds*1000:Number.isFinite(date)?date-now():300000;
  retry=now()+Math.max(45000,Math.min(3600000,delay));
  // A real 503 response is a valid JPEG error card. Validate HTTP status first.
  if(!response.ok){await response.body?.cancel();reason=[402,429].includes(status)?'free-slot-unavailable':'provider-unavailable';return{state:'waiting',reason,retryAt:retry,status};}
  if(!/^image\/jpeg(?:;|$)/i.test(response.headers.get('Content-Type')||'')){await response.body?.cancel();reason='invalid-output';return{state:'waiting',reason,retryAt:retry,status};}
  const reader=response.body?.getReader();if(!reader)throw Error('empty-output');const chunks=[];let size=0;
  try{while(true){const part=await reader.read();if(part.done)break;size+=part.value.length;if(size>1250000){await reader.cancel();throw Error('image-size');}chunks.push(part.value);}}finally{reader.releaseLock();}
  const bytes=Buffer.concat(chunks,size);if(size<4096||bytes[0]!==255||bytes[1]!==216||bytes[2]!==255)throw Error('invalid-output');
  const result={state:'ready',image:bytes.toString('base64'),provider:'pollinations-classic',watermark:'pollinations'};
  // Persist the artifact first. Optional telemetry must not repeat generation.
  await onReady?.(result.image);reason=null;
  try{await db.set(key,{...attempt,state:'ready'});await db.set(healthKey,{state:'healthy',until:0,lastSuccess:now(),status});}catch{}
  return result;
 }catch{
  reason='generation-unconfirmed';return{state:'waiting',reason,retryAt:retry,status};
 }finally{
  try{
   await db.run("UPDATE runtime SET value=? WHERE key=? AND json_extract(value,'$.owner')=?",JSON.stringify({owner,until:contacted?now()+45000:instant}),slotKey,owner);
   if(reason&&attempt){await db.set(key,{...attempt,state:'failed',retryAt:retry,reason,status});await db.set(healthKey,{state:'unavailable',until:retry,reason,status,...(known?.lastSuccess?{lastSuccess:known.lastSuccess}:{})});}
  }catch{}
 }
}
