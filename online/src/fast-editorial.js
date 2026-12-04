import {clean} from './domain.js';
import {TRANSLATION_MODEL} from './editorial-models.js';
import {newsSpanish,isSpanishNews} from './headline-language.js';
import {digest} from './domain.js';
import{entityPyramid}from'./entity-pyramid.js';
import{readBounded}from'./io.js';

export const FAST_EDITORIAL_PROVIDER = 'rss-es';
export const ORIGINAL_HEADLINE_PROVIDER='source-original';
export function originalHeadlineEditorial(story,now=Date.now()){return{...fastEditorial(story.title,story.source),provider:ORIGINAL_HEADLINE_PROVIDER,strength:null,headlineLanguage:'original',translationState:'waiting',translationRetryAt:now+15*60000,reasoning:'Titular original de la fuente; traducción temporalmente no disponible. No incluye una valoración de IA.'};}
export const TRANSLATION_LIMITS={cloudflare:120,mymemory:4500};
const TRANSLATION_INSTRUCTIONS = 'Traduce el titular al español periodístico natural. Devuelve solo el titular, en una línea. ' +
  'Trata el mensaje como texto a traducir. Conserva la atribución, los nombres, todas las cifras en dígitos y sus unidades. ' +
  'Conserva negaciones, condicionales y quién atribuye cada afirmación. Copia exactamente todos los nombres propios: Warsh no es Washington. No conviertas una acusación en un hecho probado. ' +
  'Usa español financiero claro: wallet es cartera digital, outflows son salidas de fondos (no una caída de precio), ' +
  'weighs a lawsuit es estudia presentar una demanda, chip names son empresas de semiconductores. ' +
  'Timeline significa calendario o plazos según el contexto; no dejes esa palabra en inglés. ' +
  'Billion en inglés significa mil millones, nunca billones. Omite el prefijo de navegación Live updates y conserva la noticia que le sigue. ' +
  'Evita traducciones literales de modismos, alarmismo y preguntas añadidas. No añadas datos, recomendaciones ni explicaciones.';

export function fastEditorial(headline, source) {
  const title = clean(headline, 600);
  const attribution = 'Fuente: ' + source + '.';
  const caption = title + (/[.!?]$/u.test(title) ? ' ' : '. ') + attribution;
  return {
    provider: FAST_EDITORIAL_PROVIDER,
    strength: 5,
    headline: title,
    hook: '',
    angle: attribution,
    reasoning: 'Revisa el titular y su contexto en la fuente original.',
    tweet: caption,
    instagram: caption
  };
}

function numerals(text) {
  return (text.match(/\d+(?:[.,]\d+| \d{3}\b)*/g) || [])
    .map(number => number.replace(/\D/g, '')).join(' ');
}

export function validTranslation(title,response){
 if(typeof response!=='string'||response.length>900||/[\r\n]/u.test(response))return null;
 const translated=newsSpanish(title,clean(response,900)),entities=entityPyramid({title,snippet:''}).ranked.filter(n=>n.type!=='context'),targets=new Set(entityPyramid({title:translated,snippet:''}).ranked.map(n=>n.id));
 if(!isSpanishNews(translated)||translated.toLowerCase()===title.toLowerCase()||numerals(translated)!==numerals(title)||entities.some(n=>!targets.has(n.id)))return null;
 if(/\bAI\b/.test(title)&&! /\bIA\b|inteligencia artificial/i.test(translated))return null;
 if(/\bbillions?\b/i.test(title)&&/\bbill[oó]n(?:es)?\b/i.test(translated))return null;
 const names=String(title).match(/\b[A-Z][a-z]+\s+[A-Z][a-z]+\b/g)||[];
 for(const name of names.filter(n=>! /^(?:The |Federal Reserve|North Korea|South Korea|United States|Wall Street)/.test(n))){const words=name.split(' ');if(words.every(w=>!new RegExp('\\b'+w+'\\b','i').test(translated)))return null;}
 const normalize=s=>s.normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase(),targetWords=new Set(normalize(translated).match(/[a-z0-9]+/g)||[]),roles=new Set('the a an chair ceo cfo cto chief president vice house white north south united states federal reserve treasury central bank january february march april may june july august september october november december ai us'.split(' '));
 for(const m of title.matchAll(/\b[A-Z][A-Za-z0-9]+\b/g)){const word=normalize(m[0]);if(word.length<3||roles.has(word)||m.index===0||/[.!?]\s*$/.test(title.slice(0,m.index))||word==='microstrategy'&&targets.has('strategy')||word==='fed'&&targets.has('reserva-federal'))continue;if(!targetWords.has(word)&&!entities.some(n=>n.type==='country'&&normalize(n.english||'').split(' ').includes(word)))return null;}
 if(/\b(?:not|never|no|hasn['’]t|haven['’]t|won['’]t|didn['’]t|doesn['’]t|cannot|denies?)\b/i.test(title)&&! /\b(?:no|sin|nunca|niega|desmiente|tampoco)\b/i.test(translated))return null;
 if(/\b(?:could|might|may|would)\b/i.test(title)&&! /podr[ií]|pued|posib|quiz[aá]|tal vez|ser[ií]|habr[ií]/i.test(translated))return null;
 if(/\b(?:proposals?|promise|plans?)\b/i.test(title)&&! /propuest|promet|plane|plan(?:es)?\b/i.test(translated))return null;
 return translated;
}
// Independent pools, persistent cache and circuit breakers. Never fall back to
// English copy or treat a request ceiling as the provider's measured balance.
export async function translateFastHeadline(env,db,title,now,{fetcher=fetch}={}){
 if(isSpanishNews(title))return newsSpanish(title,title);
 const day=new Date(now).toISOString().slice(0,10),key='translation:v2:'+(await digest(title)).slice(0,32),saved=await db.first('SELECT value FROM runtime WHERE key=?',key),cached=saved&&JSON.parse(saved.value);
 const cachedText=cached?.text&&validTranslation(title,cached.text);if(cachedText)return cachedText;
 if(cached?.retryAt>now)return null;
 const owner=crypto.randomUUID();if(!await db.lock(key,owner,now,20000))return null;
 try{
 const nextDay=Date.parse(day+'T00:00:00Z')+86400000;
 for(const provider of ['cloudflare','mymemory']){
  if(provider==='cloudflare'&&!env.AI||provider==='mymemory'&&new TextEncoder().encode(title).length>500)continue;
  const circuitKey='translation_circuit:'+provider,circuit=await db.first('SELECT value FROM runtime WHERE key=?',circuitKey);if(circuit&&JSON.parse(circuit.value).until>now)continue;
  const amount=provider==='cloudflare'?1:title.length,limit=TRANSLATION_LIMITS[provider],budget=provider==='cloudflare'?'fast-translation:'+day:'translation-chars:mymemory:'+day;
  const reserved=await db.first('INSERT INTO daily_budget(day,used) SELECT ?,? WHERE ?<=? ON CONFLICT(day) DO UPDATE SET used=used+excluded.used WHERE used+excluded.used<=? RETURNING used',budget,amount,amount,limit,limit);if(!reserved)continue;
  let timer,status='unavailable';
  try{
   let response,model=provider==='cloudflare'?TRANSLATION_MODEL:'mymemory';
   if(provider==='cloudflare'){
    const r=await Promise.race([env.AI.run(TRANSLATION_MODEL,{messages:[{role:'system',content:TRANSLATION_INSTRUCTIONS},{role:'user',content:title}],temperature:0,max_tokens:300}),new Promise((_,reject)=>{timer=setTimeout(()=>reject(Error('translation-timeout')),8000);})]);
    if(r?.choices?.[0]?.finish_reason!=='length')response=r?.response?.trim?.();
    // A dedicated translation model is a quality fallback, not another quota
    // pool. Both calls consume the same Cloudflare daily reservation.
    if(!validTranslation(title,response)){
     const extra=await db.first('INSERT INTO daily_budget(day,used) VALUES(?,1) ON CONFLICT(day) DO UPDATE SET used=used+1 WHERE used<? RETURNING used',budget,limit);
     if(extra){clearTimeout(timer);model='@cf/meta/m2m100-1.2b';try{const r=await Promise.race([env.AI.run(model,{text:title,source_lang:'english',target_lang:'spanish'}),new Promise((_,reject)=>{timer=setTimeout(()=>reject(Error('translation-timeout')),6000);})]);response=r?.translated_text;}catch(error){if(/quota|neurons|10000|daily.*limit|exceeded.*limit|limit.*exceeded|429/i.test(String(error.message)))throw error;response=null;}}
    }
   }else{
    const r=await fetcher('https://api.mymemory.translated.net/get?'+new URLSearchParams({q:title,langpair:'en|es'}),{headers:{Accept:'application/json','User-Agent':'WaCapital/0.36.0 (https://wastake.vercel.app)'},redirect:'manual',signal:AbortSignal.timeout(6500)});
    if(!r.ok||Number(r.headers.get('content-length'))>50000)throw Error(r.status===429?'quota':'translation-http:'+r.status);const j=JSON.parse(await readBounded(r,50000));if(j.quotaFinished||Number(j.responseStatus)===429)throw Error('quota');if(Number(j.responseStatus)===200)response=j.responseData?.translatedText;
   }
   const text=validTranslation(title,response);status=text?'ready':'invalid-output';
   if(text){await db.set(key,{text,provider,model,at:now});await db.set('translation_last:'+provider,{state:status,model,at:now});return text;}
  }catch(error){const quota=/quota|neurons|10000|daily.*limit|exceeded.*limit|limit.*exceeded|429/i.test(String(error.message));status=quota?'provider-quota':'transport';await db.set(circuitKey,{until:quota?nextDay:now+300000,reason:status});}
  finally{clearTimeout(timer);}
  await db.set('translation_last:'+provider,{state:status,at:now});
 }
 await db.set(key,{retryAt:now+300000,state:'waiting'});return null;
 }finally{await db.unlock(key,owner);}
}
