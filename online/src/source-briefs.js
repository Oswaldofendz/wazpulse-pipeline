import{createNewsContext}from'./news-context.js';
import{store}from'./store.js';
import{publicSourceUrl}from'./domain.js';
import{fastEditorial,translateFastHeadline,originalHeadlineEditorial}from'./fast-editorial.js';
import{newsCandidates,rankNews}from'./content-selection.js';
import{newsDeliveryStatus}from'./news-delivery.js';

export const SOURCE_BRIEF_PROVIDER='source-brief-es';
export const eligibleSourceHeadline=title=>!(/\bopinion\b|\bforecast\b|\bprediction\b|\bpodcast\b|\bpreview\b|\bshould i\b|\bhow to\b|\bwhat is\b|\bwhy\b|\bexplicador\b|\bpredicci[oó]n\b|\bcould\b|\bmight\b|\bpodr[ií]a\b/i.test(title));
export function sourceBriefs(env,{now=Date.now,fetcher=fetch}={}){
 const db=store(env.DB);
 return{async prepare(){
  if(env.FAST_ENABLED!=='true'||env.FAST_ALERTS_ENABLED!=='true'||env.SOURCE_BRIEFS_ENABLED==='false')return{state:'disabled'};
  const instant=now(),day=new Date(instant).toISOString().slice(0,10),key='source-brief:'+day;
  const minimum=/^\d+$/.test(String(env.MIN_PRIORITY))?Number(env.MIN_PRIORITY):65;
  const rows=await newsCandidates(db,instant,instant-21600000,{minimum,sourceOnly:true});
  const candidates=rankNews(rows.filter(s=>publicSourceUrl(s.source_url)&&eligibleSourceHeadline(s.title)),{now:instant});
  if(!candidates.length)return{state:'no-current-source'};
  const pacing=await newsDeliveryStatus(db,instant,candidates[0].priority>=95);if(!pacing.ready)return{state:'cooldown',retryAt:pacing.retryAt};
  let story,resolved;for(const candidate of candidates.slice(0,3)){resolved=await createNewsContext(env,{fetcher,now}).prepare(candidate);if(resolved.state==='ready'){story=resolved.story;break;}}if(!story)return{state:'context-recovery-pending'};
  const cadence=await newsDeliveryStatus(db,instant,story.priority>=95);if(!cadence.ready)return{state:'cooldown',retryAt:cadence.retryAt};
  const cacheKey='source_brief_headline:'+story.id,saved=await db.first('SELECT value FROM runtime WHERE key=?',cacheKey);
  const headline=resolved.editorial?.headline||(saved?JSON.parse(saved.value):story.source==='BBC Mundo'?story.title:await translateFastHeadline(env,db,story.title,instant,{fetcher}));
  if(!headline){await db.run("UPDATE stories SET retry_at=? WHERE id=? AND state IN ('new','failed')",instant+300000,story.id);return{state:'translation-pending',retryAt:instant+300000};}
  if(headline&&!saved)await db.set(cacheKey,headline);
  const claimed=await db.first("UPDATE stories SET state='processing',lease_until=? WHERE id=? AND state IN ('new','failed') AND editorial IS NULL AND notification='new' RETURNING id",instant+120000,story.id);if(!claimed)return{state:'claimed-elsewhere'};
  const editorial=resolved.editorial||(headline?{...fastEditorial(headline,story.source),provider:SOURCE_BRIEF_PROVIDER,strength:null,reasoning:'Titular de la fuente original. No incluye una valoración editorial de IA.'}:originalHeadlineEditorial(story,instant));
  // Observability only: source delivery has no per-day message ceiling.
  await db.run('INSERT INTO daily_budget(day,used) VALUES(?,1) ON CONFLICT(day) DO UPDATE SET used=used+1',key);
  if(resolved.editorial)await db.run('UPDATE stories SET snippet=? WHERE id=?',story.snippet,story.id);
  await db.ready(story.id,editorial);await db.set('source_brief_last',{at:instant,id:story.id});
  return{state:'ready',id:story.id,language:headline?'es':'original',selection:story.audienceFit};
 },async repair(){
  if(env.FAST_ENABLED!=='true'||env.FAST_ALERTS_ENABLED!=='true'||env.SOURCE_BRIEFS_ENABLED==='false')return{state:'disabled'};
  const instant=now(),story=await db.first("SELECT * FROM stories s WHERE state='pending' AND notification='sent' AND published_at>=? AND json_valid(editorial) AND (json_extract(editorial,'$.provider')='source-original' OR json_extract(editorial,'$.translationNoticePending')=1) AND COALESCE(json_extract(editorial,'$.translationRetryAt'),0)<=? AND NOT EXISTS(SELECT 1 FROM channel_jobs j WHERE j.story_id=s.id) ORDER BY published_at LIMIT 1",instant-86400000,instant);
  if(!story)return{state:'idle'};
  const prior=JSON.parse(story.editorial),retryAt=instant+15*60000;
  if(prior.translationNoticePending){const row=await db.first("UPDATE stories SET editorial=json_set(editorial,'$.translationRetryAt',?) WHERE id=? AND state='pending' AND editorial=? RETURNING *",retryAt,story.id,story.editorial);return row?{state:'edit-pending',story:row}:{state:'not-editable'};}
  const headline=await translateFastHeadline(env,db,story.title,instant,{fetcher});
  if(!headline){await db.run("UPDATE stories SET editorial=json_set(editorial,'$.translationRetryAt',?) WHERE id=? AND state='pending' AND editorial=?",retryAt,story.id,story.editorial);return{state:'translation-unavailable'};}
  const editorial={...fastEditorial(headline,story.source),provider:SOURCE_BRIEF_PROVIDER,strength:null,headlineLanguage:'es',translationState:'complete',translationNoticePending:true,translationRetryAt:retryAt};
  const updated=await db.first("UPDATE stories SET editorial=? WHERE id=? AND state='pending' AND notification='sent' AND editorial=? AND NOT EXISTS(SELECT 1 FROM channel_jobs j WHERE j.story_id=stories.id) RETURNING *",JSON.stringify(editorial),story.id,story.editorial);
  return updated?{state:'translated',story:updated}:{state:'not-editable'};
 }};
}
