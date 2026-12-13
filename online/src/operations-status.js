import{store}from'./store.js';
import{telegram,network}from'./io.js';
import{NEWS_CADENCE}from'./news-delivery.js';
import{TRANSLATION_LIMITS}from'./fast-editorial.js';
import{queryCosts}from'./query-cost.js';

// Owner-only, fixed queries. No raw updates, credentials or arbitrary SQL.
export async function operationsStatus(env,{fetcher=fetch,now=Date.now}={}){
 const db=store(env.DB),instant=now();
 const optionalImages=async()=>{try{return await db.all('SELECT image_id,parent_id,plan_id,position,state,provider,error,updated_at,CASE WHEN image IS NULL THEN 0 ELSE 1 END AS hasImage FROM carousel_images ORDER BY updated_at DESC LIMIT 8');}catch(error){if(/no such table/.test(error.message))return[];throw error;}};
 const [inbox,updates,stories,eligibility,locks,briefBudget,briefLast,images,primaryAttempts]=await Promise.all([
  db.all('SELECT state,COUNT(*) AS count FROM inbox GROUP BY state'),
  db.all("SELECT update_id,state,attempts,created_at,lease_until,json_extract(payload,'$.callback_query.data') AS action FROM inbox ORDER BY created_at DESC,update_id DESC LIMIT 12"),
  db.all('SELECT id,title,source,published_at,created_at,state,notification,priority,attempts,retry_at FROM stories ORDER BY created_at DESC LIMIT 12'),
  db.first("SELECT MAX(published_at) AS newestPublished,MAX(created_at) AS newestImported,SUM(CASE WHEN state='new' AND published_at>=? AND attempts<3 AND retry_at<=? THEN 1 ELSE 0 END) AS eligibleForAnalysis,SUM(CASE WHEN state='ready' AND notification='new' AND published_at>=? THEN 1 ELSE 0 END) AS waitingNotification FROM stories",instant-21600000,instant,instant-86400000),
  db.all('SELECT name,until_ms FROM job_lock WHERE until_ms>?',instant),
  db.first('SELECT used FROM daily_budget WHERE day=?','source-brief:'+new Date(instant).toISOString().slice(0,10)),
  db.first("SELECT value FROM runtime WHERE key='source_brief_last'"),optionalImages(),
  db.all("SELECT key,json_extract(value,'$.state') AS state,json_extract(value,'$.kind') AS kind,json_extract(value,'$.attempts') AS attempts,json_extract(value,'$.retryAt') AS retryAt FROM runtime WHERE key GLOB 'image_primary:*' ORDER BY rowid DESC LIMIT 8")
 ]);
 let webhook={configured:Boolean(env.TELEGRAM_BOT_TOKEN&&env.TELEGRAM_CHAT_ID),checked:false};
 if(webhook.configured){try{
  const info=await telegram(env,network(fetcher)).webhookInfo(),url=info.url?new URL(info.url):null;
  webhook={...webhook,checked:true,hasUrl:Boolean(url),pathMatches:url?.pathname==='/telegram/webhook',pendingUpdates:info.pending_update_count||0,lastErrorAt:info.last_error_date?new Date(info.last_error_date*1000).toISOString():null,lastError:String(info.last_error_message||'').replace(/https?:\/\/\S+/g,'[url]').replace(/\b\d+:[A-Za-z0-9_-]{20,}/g,'[redacted]').slice(0,180)};
 }catch(error){webhook={...webhook,error:error.service||'unavailable',status:error.status||0};}}
 const translationBudgets=await db.all("SELECT day,used FROM daily_budget WHERE day IN (?,?)",'fast-translation:'+new Date(instant).toISOString().slice(0,10),'translation-chars:mymemory:'+new Date(instant).toISOString().slice(0,10));
 const translationRoutes=await db.all("SELECT key,value FROM runtime WHERE key GLOB 'translation_last:*' OR key GLOB 'translation_circuit:*'");
 const waiting=await db.first("SELECT COUNT(*) AS count FROM stories WHERE state IN ('ready','pending','approved') AND json_extract(editorial,'$.provider')='source-original'");
 return{at:new Date(instant).toISOString(),database:await queryCosts(env.DB),webhook,inbox,updates,stories,eligibility,locks,images,primaryAttempts,translation:{policy:'spanish-before-copy-and-media-v2',providers:['cloudflare','mymemory'],limits:TRANSLATION_LIMITS,budgets:translationBudgets,routes:translationRoutes.map(r=>({key:r.key,...JSON.parse(r.value)})),waiting:waiting.count},sourceBriefs:{enabled:env.FAST_ENABLED==='true'&&env.FAST_ALERTS_ENABLED==='true'&&env.SOURCE_BRIEFS_ENABLED!=='false',dailyLimit:null,minimumIntervalMinutes:NEWS_CADENCE.routineMinutes,urgentIntervalMinutes:NEWS_CADENCE.urgentMinutes,translationFallback:'independent-provider-then-durable-retry',reservedToday:briefBudget?.used||0,lastPrepared:briefLast?JSON.parse(briefLast.value):null}};
}
