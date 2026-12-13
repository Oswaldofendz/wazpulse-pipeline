import{store}from'./store.js';
import{nextUtcDay,cloudflareQuotaError}from'./media-quota.js';
// Counts are telemetry, never an allowance shared between unrelated providers.
// A bad job cannot repeatedly spend the day's resources or hold the whole queue.
export async function reserveNarrationAttempt(env,id,stage,now){
 const db=store(env.DB),key='narration_attempt:'+id+':'+stage;
 const saved=await db.first('SELECT value FROM runtime WHERE key=?',key),old=saved?JSON.parse(saved.value):{},fresh=!old.at||now-old.at>=3600000,attempts=fresh?0:old.attempts;
 if(attempts>=3)return{allowed:false,until:old.at+3600000,reason:stage+'-retry-cooldown'};
 await db.set(key,{at:fresh?now:old.at,attempts:attempts+1});return{allowed:true};
}
export function narrationRetry(error,stage,now,{active=false}={}){
 if(active)return now+30000;
 if(Number.isFinite(error.retryAt))return Math.max(now+30000,error.retryAt);
 if(cloudflareQuotaError(error))return nextUtcDay(now);
 // An explicit capacity/HTTP rejection is confirmed, unlike a lost POST.
 if(Number(error.code)===3040||/\b3040\b|capacity temporarily exceeded|rate.limit|too many requests/i.test(error.message||'')||Number.isInteger(error.status)&&error.status>=400)return now+60000;
 // A lost voice POST is not safe to resubmit without a request ID.
 if(stage==='voice'&&!/^speech-submit:(?:403|429|5\d\d)$/.test(error.message||'')&&!/voice-format|speech-format/.test(error.message||''))return now+86400000;
 return now+60000;
}
