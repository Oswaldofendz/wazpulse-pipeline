import{store}from'./store.js';
import{publicSourceUrl}from'./domain.js';
import{fastEditorial,translateFastHeadline}from'./fast-editorial.js';
import{newsCandidates,rankNews}from'./content-selection.js';

export const SOURCE_BRIEF_PROVIDER='source-brief-es';
const INTERVAL=7200000;
const eligible=title=>!(/\bopinion\b|\bforecast\b|\bprediction\b|\bpodcast\b|\bpreview\b|\bshould i\b|\bhow to\b|\bwhat is\b|\bwhy\b|\bexplicador\b|\bpredicci[oó]n\b|\bcould\b|\bmight\b|\bpodr[ií]a\b/i.test(title));
export function sourceBriefs(env,{now=Date.now}={}){
 const db=store(env.DB);
 return{async prepare(){
  if(env.FAST_ENABLED!=='true'||env.SOURCE_BRIEFS_ENABLED==='false')return{state:'disabled'};
  const instant=now(),day=new Date(instant).toISOString().slice(0,10),key='source-brief:'+day;
  const [last,used,global]=await Promise.all([db.first("SELECT value FROM runtime WHERE key='source_brief_last'"),db.first('SELECT used FROM daily_budget WHERE day=?',key),db.first('SELECT alerts_used FROM fast_budget WHERE day=?',day)]);
  if(last&&instant-JSON.parse(last.value).at<INTERVAL)return{state:'cooldown'};
  const globalCap=/^\d+$/.test(String(env.DAILY_FAST_LIMIT))&&Number(env.DAILY_FAST_LIMIT)<=24?Number(env.DAILY_FAST_LIMIT):12;
  if((used?.used||0)>=4||(global?.alerts_used||0)>=globalCap)return{state:'daily-limit'};
  const minimum=/^\d+$/.test(String(env.MIN_PRIORITY))?Number(env.MIN_PRIORITY):65;
  const rows=await newsCandidates(db,instant,instant-21600000,{minimum});
  const candidates=rankNews(rows.filter(s=>publicSourceUrl(s.source_url)&&eligible(s.title)),{now:instant});
  if(!candidates.length)return{state:'no-current-source'};
  const retries=await db.all('SELECT key,value FROM runtime WHERE key IN ('+candidates.map(()=>'?').join(',')+')',...candidates.map(s=>'source_brief_retry:'+s.id));
  const cooldowns=new Map(retries.map(r=>[r.key,JSON.parse(r.value)])),story=candidates.find(s=>(cooldowns.get('source_brief_retry:'+s.id)||0)<=instant);
  if(!story)return{state:'translation-wait'};
  const retryKey='source_brief_retry:'+story.id;
  const cacheKey='source_brief_headline:'+story.id,saved=await db.first('SELECT value FROM runtime WHERE key=?',cacheKey);
  const headline=saved?JSON.parse(saved.value):story.source==='BBC Mundo'?story.title:await translateFastHeadline(env,db,story.title,instant);
  if(!headline){await db.set(retryKey,instant+900000);return{state:'translation-wait'};}
  if(!saved)await db.set(cacheKey,headline);
  // Keep both the four-brief limit and the existing shared alert ceiling.
  // A conservative lost reservation cannot create extra sends.
  if(!await db.reserve(key,4))return{state:'daily-limit'};
  await db.run('INSERT OR IGNORE INTO fast_budget(day) VALUES(?)',day);
  if(!await db.first('UPDATE fast_budget SET alerts_used=alerts_used+1 WHERE day=? AND alerts_used<? RETURNING alerts_used',day,globalCap))return{state:'daily-limit'};
  const claimed=await db.claim(story.id,instant);if(!claimed)return{state:'claimed-elsewhere'};
  const editorial={...fastEditorial(headline,story.source),provider:SOURCE_BRIEF_PROVIDER,strength:null,reasoning:'Titular de la fuente original. No incluye una valoración editorial de IA.'};
  await db.ready(story.id,editorial);await db.set('source_brief_last',{at:instant,id:story.id});
  return{state:'ready',id:story.id,selection:story.audienceFit};
 }};
}
