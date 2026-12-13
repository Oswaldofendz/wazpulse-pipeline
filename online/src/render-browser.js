import{store}from'./store.js';
const probe=async env=>(await import('@cloudflare/playwright')).limits(env.BROWSER);
export function browserCapacity(limits){
 if(!limits)return null;
 if(Number.isFinite(limits.usedBrowserTimeSeconds)&&limits.usedBrowserTimeSeconds>=600)return'browser time limit exceeded for today';
 if(limits.activeSessions?.length>=limits.maxConcurrentSessions)return'browser concurrent session limit';
 // The SDK defines 1 as allowed and 0 as denied. The wait clock is only a
 // fallback when that flag is absent; it must not override an explicit yes.
 if(limits.allowedBrowserAcquisitions===0||!Number.isFinite(limits.allowedBrowserAcquisitions)&&limits.timeUntilNextAllowedBrowserAcquisition>0)return'browser acquisition throttled';
 return null;
}
export async function browserRunStatus(env,{getLimits=probe,now=Date.now}={}){
 const base={id:'cloudflare-browser',unit:'browser-seconds',sharedBy:['final-video-assembly','missing-static-resource-preparation','image-layouts'],dailyFreeAllocation:600,independentFinalRenderers:env.BROWSER?1:0,independentFallbackConnected:false};
 if(!env.BROWSER)return{...base,configured:false,status:'not-configured',remaining:null};
 let limits;try{limits=await getLimits(env);}catch{return{...base,configured:true,status:'unavailable',remaining:null,remainingStatus:'provider-query-failed'};}
 const used=Number.isFinite(limits?.usedBrowserTimeSeconds)&&limits.usedBrowserTimeSeconds>=0?limits.usedBrowserTimeSeconds:null,reason=browserCapacity(limits),at=now();
 return{...base,configured:true,status:used===null?'unknown':reason?.includes('today')?'daily-limit':reason?.includes('concurrent')?'concurrency-wait':reason?'acquisition-wait':'available',used,remaining:used===null?null:Math.max(0,600-used),remainingStatus:used===null?'not-reported':'provider-account-snapshot',observedAt:new Date(at).toISOString(),resetAt:new Date(Math.floor(at/86400000)*86400000+86400000).toISOString(),activeSessions:limits?.activeSessions?.length??null,maxConcurrentSessions:limits?.maxConcurrentSessions??null,nextAcquisitionSeconds:limits?.timeUntilNextAllowedBrowserAcquisition??null};
}
export async function openRenderBrowser(env,options,{getLimits=probe,launch,wait=ms=>new Promise(r=>setTimeout(r,ms))}={}){
 let limits=await getLimits(env).catch(()=>null),hold=browserCapacity(limits);
 // Avoid turning a one-second acquisition delay into a minute-long queue
 // hold. Recheck once, then honour the provider's actual capacity and quota.
 if(hold==='browser acquisition throttled'&&limits.timeUntilNextAllowedBrowserAcquisition>0&&limits.timeUntilNextAllowedBrowserAcquisition<=3){await wait(limits.timeUntilNextAllowedBrowserAcquisition*1000+100);limits=await getLimits(env).catch(()=>null);hold=browserCapacity(limits);}
 if(hold)throw Error(hold);
 const acquire=launch||(await import('@cloudflare/playwright')).launch;return acquire(env.BROWSER,options);
}
// Reconsider each unapproved legacy hold once, against live acquisition limits.
// Does not reset a provider balance, a render attempt or a daily quota counter.
export async function resumeLegacyBrowserWait(env,job,{getLimits=probe}={}){
 if(!env.BROWSER||!job||job.error!=='browser-provider-quota'||!['motion-clips','motion-wait','motion-encoding'].includes(job.state)||job.file_id||job.message_id||job.approved_at)return false;
 const plan=JSON.parse(job.plan);if(plan.browserWaitPolicy)return false;
 const limits=await getLimits(env).catch(()=>null);if(!limits||limits.allowedBrowserAcquisitions<1||!Number.isFinite(limits.allowedBrowserAcquisitions)||browserCapacity(limits))return false;
 plan.browserWaitPolicy='typed-v1';await store(env.DB).run("UPDATE video_jobs SET lease_until=0,error=NULL,plan=? WHERE story_id=? AND error='browser-provider-quota'",JSON.stringify(plan),job.story_id);job.lease_until=0;job.error=null;job.plan=JSON.stringify(plan);return true;
}
