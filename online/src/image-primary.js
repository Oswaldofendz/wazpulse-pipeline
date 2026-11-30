import {store} from './store.js';
import {nextUtcDay,cloudflareQuotaError} from './media-quota.js';
export {cloudflareQuotaError};

export const PRIMARY_TIMEOUT=45000,PRIMARY_ATTEMPTS=3,UNCERTAIN_COOLDOWN=600000;
export function primaryFailure(error,now){
 const text=String(error?.message||'');
 if(cloudflareQuotaError(error))return{kind:'provider-quota',retryAt:nextUtcDay(now)};
 if(/content.{0,15}filter|safety.{0,15}filter|content.rejected/i.test(text))return{kind:'content-rejected',retryAt:nextUtcDay(now)};
 if(/binding|invalid model|paid plan|\b5035\b|\b3042\b/i.test(text))return{kind:'configuration',retryAt:now+3600000};
 if(error?.status===429||/\b3040\b|capacity temporarily exceeded|rate.limit|too many requests/i.test(text))return{kind:'provider-busy',retryAt:now+120000};
 if(/timeout|timed.out|aborted/i.test(text))return{kind:'generation-timeout',retryAt:now+UNCERTAIN_COOLDOWN};
 if(/invalid.image|ai-image/i.test(text))return{kind:'invalid-output',retryAt:now+300000};
 return{kind:'generation-unconfirmed',retryAt:now+UNCERTAIN_COOLDOWN};
}

// One durable path for covers, carousel images and video references. A lost
// synchronous result can retry after cooldown, bounded by both image and day.
// Existing asynchronous jobs are polled by their provider instead.
export async function primaryImage(env,id,brief,{now,generate,valid,previous,onClaim,onReady}={}){
 const db=store(env.DB),day=new Date(now).toISOString().slice(0,10),key='image_primary:'+id+':'+day;
 const flux=brief.model==='@cf/black-forest-labs/flux-1-schnell',inputVersion=flux?'flux-schnell-prompt-steps-v1':'generic-image-v1';
 const cap=/^\d{1,2}$/.test(String(env.DAILY_VISUAL_LIMIT))?Math.min(30,Number(env.DAILY_VISUAL_LIMIT)):3;
 if(!cap)return{state:'skipped',kind:'primary-disabled',retryAt:nextUtcDay(now)};
 const blocked=await db.first('SELECT value FROM runtime WHERE key=?','cloudflare_exhausted:'+day);
 if(blocked)return{state:'deferred',kind:'provider-quota',retryAt:nextUtcDay(now)};
 let old=await db.first('SELECT value FROM runtime WHERE key=?',key);
 // Conservative migration: old fallback rows already tried the primary path.
 if(!old&&previous&&previous.state!=='new'&&previous.created_at&&new Date(previous.created_at).toISOString().slice(0,10)===day){
  const legacy=await db.first('SELECT value FROM runtime WHERE key=?','image_attempt:'+id+':cloudflare');
  const at=legacy?JSON.parse(legacy.value).at:previous.created_at;
  await db.run('INSERT OR IGNORE INTO runtime(key,value) VALUES(?,?)',key,JSON.stringify({attempts:1,at,retryAt:at+UNCERTAIN_COOLDOWN,kind:'generation-unconfirmed',state:'legacy'}));
  old=await db.first('SELECT value FROM runtime WHERE key=?',key);
 }
 const last=old?JSON.parse(old.value):null;
 if(flux&&brief.width&&brief.height&&last?.state==='failed'&&last.kind==='generation-unconfirmed'&&!last.inputVersion){
  // Old portrait requests used unsupported Flux fields. Permit one corrected
  // input retry while preserving every spent attempt and daily reservation.
  last.retryAt=now;last.inputVersion=inputVersion;last.state='input-corrected';await db.set(key,last);
 }
 if(last?.state==='ready'&&previous?.state==='new'&&!previous.image){last.retryAt=now;await db.set(key,{...last,state:'released'});}
 if(last?.attempts>=PRIMARY_ATTEMPTS)return{state:'deferred',kind:'image-attempt-cap',retryAt:nextUtcDay(now)};
 if(last?.retryAt>now)return{state:'deferred',kind:last.kind||'generation-unconfirmed',retryAt:last.retryAt};
 const claim={attempts:(last?.attempts||0)+1,at:now,retryAt:now+UNCERTAIN_COOLDOWN,kind:'generation-unconfirmed',state:'calling',inputVersion};
 if(!await db.first("INSERT INTO runtime(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE json_extract(runtime.value,'$.retryAt')<=? AND json_extract(runtime.value,'$.attempts')<? RETURNING key",key,JSON.stringify(claim),now,PRIMARY_ATTEMPTS))return{state:'deferred',kind:'generation-unconfirmed',retryAt:now+UNCERTAIN_COOLDOWN};
 const reserved=await db.first('INSERT INTO visual_budget(day,used) VALUES(?,1) ON CONFLICT(day) DO UPDATE SET used=used+1 WHERE used<? RETURNING used',day,cap);
 if(!reserved){await db.set(key,{...claim,attempts:claim.attempts-1,state:'skipped',kind:'daily-image-cap',retryAt:nextUtcDay(now)});return{state:'deferred',kind:'daily-image-cap',retryAt:nextUtcDay(now)};}
 let timer;
 try{
  await onClaim?.();
  if(!env.AI&&!generate)throw Error('ai-binding');
  const task=generate?generate(brief):Promise.resolve(env.AI.run(brief.model,{prompt:brief.prompt,steps:brief.steps||4,...(!flux&&brief.width&&brief.height?{width:brief.width,height:brief.height}:{})})).then(r=>r.image);
  const image=await Promise.race([task,new Promise((_,reject)=>{timer=setTimeout(()=>reject(Error('cloudflare-timeout')),PRIMARY_TIMEOUT);})]);
  if(!valid(image))throw Error('invalid-image');
  await onReady?.(image);
  await db.set(key,{...claim,state:'ready',kind:null});return{state:'ready',image,provider:'cloudflare'};
 }catch(error){const failure=primaryFailure(error,now);await db.set(key,{...claim,state:'failed',...failure});if(failure.kind==='provider-quota')await db.set('cloudflare_exhausted:'+day,true);return{state:'failed',...failure};}
 finally{clearTimeout(timer);}
}
