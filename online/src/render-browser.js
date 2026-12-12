import{store}from'./store.js';
const probe=async env=>(await import('@cloudflare/playwright')).limits(env.BROWSER);
export function browserCapacity(limits){
 if(!limits)return null;
 if(Number.isFinite(limits.usedBrowserTimeSeconds)&&limits.usedBrowserTimeSeconds>=600)return'browser time limit exceeded for today';
 if(limits.activeSessions?.length>=limits.maxConcurrentSessions)return'browser concurrent session limit';
 if(limits.allowedBrowserAcquisitions===0||limits.timeUntilNextAllowedBrowserAcquisition>0)return'browser acquisition throttled';
 return null;
}
export async function openRenderBrowser(env,options){
 const sdk=await import('@cloudflare/playwright'),limits=await probe(env).catch(()=>null);
 const hold=browserCapacity(limits);if(hold)throw Error(hold);
 return sdk.launch(env.BROWSER,options);
}
// Reconsider each unapproved legacy hold once, against live acquisition limits.
// Does not reset a provider balance, a render attempt or a daily quota counter.
export async function resumeLegacyBrowserWait(env,job,{getLimits=probe}={}){
 if(!env.BROWSER||!job||job.error!=='browser-provider-quota'||!['motion-clips','motion-wait','motion-encoding'].includes(job.state)||job.file_id||job.message_id||job.approved_at)return false;
 const plan=JSON.parse(job.plan);if(plan.browserWaitPolicy)return false;
 const limits=await getLimits(env).catch(()=>null);if(!limits||limits.allowedBrowserAcquisitions<1||!Number.isFinite(limits.allowedBrowserAcquisitions)||browserCapacity(limits))return false;
 plan.browserWaitPolicy='typed-v1';await store(env.DB).run("UPDATE video_jobs SET lease_until=0,error=NULL,plan=? WHERE story_id=? AND error='browser-provider-quota'",JSON.stringify(plan),job.story_id);job.lease_until=0;job.error=null;job.plan=JSON.stringify(plan);return true;
}
