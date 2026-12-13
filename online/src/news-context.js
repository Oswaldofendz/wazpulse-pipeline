import{entityPyramid}from'./entity-pyramid.js';
import{store}from'./store.js';
import{createArticleContext}from'./article-context.js';
import{fastEditorial,translateFastHeadline}from'./fast-editorial.js';
import{prepareSpanishStory}from'./story-language.js';
import{isSpanishNews}from'./headline-language.js';
export const NEWS_CONTEXT_VERSION='complete-news-v1';
const clean=s=>String(s||'').replace(/<[^>]*>/g,' ').replace(/\s+/g,' ').trim();
const open=/\b(?:our top|top\s+\d+|\d+\s+(?:things|stocks|reasons|cosas|claves|razones)|here(?:[’']s| is) (?:what|why|how)|what (?:you need|to know|made)|everything you need|aqu[ií] (?:est[aá]|tienes)|esto es lo que|lo que (?:debes|necesitas) saber)\b/i;
export const needsNewsContext=story=>open.test(clean(story.title))||open.test(clean(typeof story.editorial==='string'?JSON.parse(story.editorial||'{}').headline:story.editorial?.headline));
export function concreteNewsFacts(value){
 return [...new Intl.Segmenter('en',{granularity:'sentence'}).segment(clean(value))].map(x=>x.segment.trim()).filter(s=>s.length>=35&&s.length<=500&&!open.test(s)&&!/(?:…|\.{2,})$/.test(s)&&!/(?:click|read more|subscribe|newsletter|sign up|investing club|watch live|here is|here are|we look at)/i.test(s));
}
export function contextEditorial(story,translated,evidence){
 if(!isSpanishNews(translated))throw Error('context-language');
 const numbers=s=>(String(s).match(/\d+(?:[.,]\d+)*/g)||[]).join('|'),sourceEntities=entityPyramid({title:evidence,snippet:''}).ranked.filter(n=>n.type!=='country'),targetEntities=new Set(entityPyramid({title:translated,snippet:''}).ranked.map(n=>n.id));if(numbers(translated)!==numbers(evidence)||sourceEntities.some(n=>!targetEntities.has(n.id)))throw Error('context-evidence-mismatch');
 const parts=concreteNewsFacts(translated);if(!parts.length)throw Error('context-incomplete');const title=parts[0],all=parts.slice(0,3).join(' '),editorial=fastEditorial(title,story.source);
 return{...editorial,provider:'source-context-es',strength:null,tweet:all+' Fuente: '+story.source+'.',instagram:all+'\n\nFuente: '+story.source_url,contextPolicy:NEWS_CONTEXT_VERSION,contextEvidence:evidence,contextCoverage:'focused-summary',reasoning:'Resumen de hechos explícitos de la fuente; no promete una lista que no contiene.'};
}
export function createNewsContext(env,{fetcher=fetch,now=Date.now}={}){
 const db=store(env.DB),reader=createArticleContext(env,{fetcher,now});
 return{async prepare(story){
  if(!needsNewsContext(story))return prepareSpanishStory(env,story,{fetcher,now});
  const existing=typeof story.editorial==='string'?JSON.parse(story.editorial):story.editorial;if(existing?.contextPolicy===NEWS_CONTEXT_VERSION)return{state:'ready',story,editorial:existing};
  const key='news_context:'+NEWS_CONTEXT_VERSION+':'+story.id,saved=await db.first('SELECT value FROM runtime WHERE key=?',key),cached=saved&&JSON.parse(saved.value);if(cached?.state==='ready'||cached?.until>now())return cached;
  const source={...story,source_url:story.source_url||story.url},article=await reader.load(source),body=article.state==='ready'?article.context.snippet:story.snippet;
  const facts=[...new Set(concreteNewsFacts(body))].slice(0,3),evidence=facts.join(' ');if(!evidence){const r={state:'waiting',reason:'source-facts-missing',until:now()+900000};await db.set(key,r);return r;}
  // Translate only verified sentences, not a request to invent the missing list.
  const selected=[];let size=0;for(const fact of facts){if(size+fact.length>490)break;selected.push(fact);size+=fact.length+1;}const text=selected.join(' '),translated=story.source==='BBC Mundo'?text:await translateFastHeadline(env,db,text,now(),{fetcher});
  if(!translated){const r={state:'waiting',reason:'context-translation-unavailable',until:now()+900000};await db.set(key,r);return r;}
  const editorial=contextEditorial(source,translated,text),result={state:'ready',editorial,story:{...source,snippet:body,editorial:JSON.stringify(editorial)},basis:article.state==='ready'?'public-article':'source-excerpt'};await db.set(key,result);return result;
 }};
}
