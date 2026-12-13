import{publicSourceUrl}from'./domain.js';
import{store}from'./store.js';
const MAX_BYTES=1200000,VERSION='public-article-v2';
const decode=s=>String(s||'').replace(/&#(x[0-9a-f]+|\d+);/gi,(_,v)=>{const n=/^x/i.test(v)?parseInt(v.slice(1),16):Number(v);return n>0&&n<=0x10ffff?String.fromCodePoint(n):' ';}).replace(/&(?:amp|lt|gt|quot|apos|nbsp);/g,v=>({'&amp;':'&','&lt;':'<','&gt;':'>','&quot;':'"','&apos;':"'",'&nbsp;':' '})[v]);
const clean=s=>decode(String(s||'').replace(/<script\b[^>]*>[\s\S]*?<\/script>/gi,' ').replace(/<style\b[^>]*>[\s\S]*?<\/style>/gi,' ').replace(/<[^>]*>/g,' ')).replace(/[\u0000-\u001f]/g,' ').replace(/\s+/g,' ').trim();
const norm=s=>clean(s).normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
const attr=(tag,name)=>decode(new RegExp('(?:^|\\s)'+name+'\\s*=\\s*(?:"([^"]*)"|\u0027([^\u0027]*)\u0027)','i').exec(tag)?.slice(1).find(v=>v!==undefined)||'');
const identity=url=>{const safe=publicSourceUrl(url);if(!safe)return null;const u=new URL(safe);return u.origin+u.pathname.replace(/\/$/,'');};
const related=(a,b)=>{const terms=s=>new Set(norm(s).match(/[\p{L}\p{N}]{3,}/gu)||[]),aa=terms(a),bb=terms(b);return aa.size>=3&&[...aa].filter(t=>bb.has(t)).length/Math.max(aa.size,bb.size)>=.65;};
const useful=s=>s.length>=35&&!/subscribe|sign up|newsletter|create free account|investing club|suscr[ií]b|reg[ií]strate|accept cookies|access denied/i.test(s);
function boundedParagraphs(html){
 // Only explicit article containers, never arbitrary page paragraphs (ads,
 // related stories and navigation are not evidence for the selected story).
 const match=/<(article|div|section)\b[^>]*(?:itemprop=["']articleBody["']|class=["'][^"']*ArticleBody-articleBody[^"']*["'])[^>]*>|<article\b[^>]*>/i.exec(html);if(!match)return[];
 const tag=match[1]||'article',rest=html.slice(match.index+match[0].length,match.index+match[0].length+150000),tags=new RegExp('<(/?)'+tag+'\\b[^>]*>','gi');let depth=1,end=rest.length;
 for(const t of rest.matchAll(tags)){depth+=t[1]?-1:1;if(!depth){end=t.index;break;}}
 return[...rest.slice(0,end).replace(/<script\b[^>]*>[\s\S]*?<\/script>/gi,' ').matchAll(/<p\b[^>]*>([\s\S]*?)<\/p>/gi)].slice(0,20).map(m=>clean(m[1])).filter(useful);
}
export function extractArticleContext(html,story,{at=Date.now(),url=story.source_url}={}){
 if(typeof html!=='string'||html.length>MAX_BYTES||!identity(story.source_url))throw Error('article-source-invalid');
 const meta=new Map();for(const m of html.matchAll(/<meta\b[^>]*>/gi)){const key=attr(m[0],'property')||attr(m[0],'name');if(key&&!meta.has(key))meta.set(key,attr(m[0],'content'));}
 const canonical=[...html.matchAll(/<link\b[^>]*>/gi)].find(m=>attr(m[0],'rel').split(/\s+/).includes('canonical'));
 const pageUrl=meta.get('og:url')||(canonical&&attr(canonical[0],'href'));
 if(pageUrl&&identity(pageUrl)!==identity(story.source_url))throw Error('article-identity-mismatch');
 const articles=[];const visit=(v,depth=0)=>{if(!v||depth>5)return;if(Array.isArray(v)){for(const n of v.slice(0,30))visit(n,depth+1);return;}if(typeof v!=='object')return;const types=Array.isArray(v['@type'])?v['@type']:[v['@type']];if(types.some(t=>/^(?:NewsArticle|Article|ReportageNewsArticle)$/.test(t)))articles.push(v);if(v['@graph'])visit(v['@graph'],depth+1);};
 for(const m of html.matchAll(/<script\b[^>]*type=["']application\/ld\+json["'][^>]*>([\s\S]*?)<\/script>/gi)){if(m[1].length>300000)continue;try{visit(JSON.parse(m[1]));}catch{}}
 const articleUrl=a=>a.url||a.mainEntityOfPage?.['@id']||(typeof a.mainEntityOfPage==='string'?a.mainEntityOfPage:null);
 const article=articles.find(a=>identity(articleUrl(a))===identity(story.source_url))||articles.find(a=>!articleUrl(a)&&related(a.headline,story.title));
 const headline=clean(article?.headline||meta.get('og:title')||html.match(/<title\b[^>]*>([\s\S]*?)<\/title>/i)?.[1]);
 if(!headline||headline.length>500||!related(headline,story.title)||!article&&!pageUrl)throw Error('article-identity-mismatch');
 const modified=Date.parse(article?.dateModified||article?.datePublished||'');if(Number.isFinite(modified)&&modified>at+300000)throw Error('article-date-invalid');
 const description=clean(article?.description||meta.get('og:description')||meta.get('description'));
 const body=article?.articleBody?clean(article.articleBody).split(/(?<=[.!?])\s+/u):boundedParagraphs(html);
 // Metadata usually repeats the lead. Prefer the actual article when present;
 // otherwise the script receives the same claim twice as separate evidence.
 const prose=body.filter(useful),paragraphs=[...new Set(prose.length?prose:[description].filter(useful))],selected=[];let size=0;
 for(const paragraph of paragraphs){if(paragraph.length>1600)continue;if(size+paragraph.length+1>1800)break;if(selected.some(p=>norm(p).includes(norm(paragraph))))continue;selected.push(paragraph);size+=paragraph.length+1;}
 const snippet=selected.join(' ');if(snippet.length<35||(headline+' '+snippet).split(/\s+/).length<24)throw Error('article-source-insufficient');
 return{version:VERSION,title:headline,snippet,url:publicSourceUrl(url),fetchedAt:at,modifiedAt:Number.isFinite(modified)?modified:null,basis:body.length?'public-article-text':'public-article-description'};
}
async function readBounded(response){
 if(Number(response.headers.get('content-length')||0)>MAX_BYTES)throw Error('article-size');
 const reader=response.body?.getReader();if(!reader)throw Error('article-empty');const chunks=[];let size=0;
 try{for(;;){const{done,value}=await reader.read();if(done)break;size+=value.byteLength;if(size>MAX_BYTES)throw Error('article-size');chunks.push(value);}}catch(e){await reader.cancel().catch(()=>{});throw e;}finally{reader.releaseLock();}
 const bytes=new Uint8Array(size);let offset=0;for(const c of chunks){bytes.set(c,offset);offset+=c.length;}return new TextDecoder().decode(bytes);
}
export function createArticleContext(env,{fetcher=fetch,now=Date.now}={}){
 const db=store(env.DB);
 return{async load(story){
  const url=publicSourceUrl(story.source_url);if(!url)return{state:'unavailable',reason:'article-source-url'};
  const key='article_context:'+VERSION+':'+story.id,instant=now(),saved=await db.first('SELECT value FROM runtime WHERE key=?',key),cached=saved?JSON.parse(saved.value):null;
  if(cached?.until>instant)return cached;
  const owner=crypto.randomUUID();if(!await db.lock('source:'+story.id,owner,instant,30000))return{state:'waiting',reason:'article-source-busy',until:instant+30000};
  try{
   let target=url,response;const signal=AbortSignal.timeout(12000);
   for(let redirects=0;redirects<3;redirects++){
    response=await fetcher(target,{redirect:'manual',signal,headers:{'User-Agent':'WaCapital/1.0 (public news context)','Accept':'text/html'}});
    if(![301,302,303,307,308].includes(response.status))break;
    const next=publicSourceUrl(new URL(response.headers.get('location')||'',target).href);await response.body?.cancel();
    if(!next||identity(next)!==identity(url))throw Error('article-redirect-rejected');target=next;
   }
   if(!response?.ok)throw Error('article-http-'+response?.status);
   if(!/text\/html|application\/xhtml/i.test(response.headers.get('content-type')||''))throw Error('article-content-type');
   const context=extractArticleContext(await readBounded(response),story,{at:now(),url:target}),result={state:'ready',until:instant+900000,context};await db.set(key,result);return result;
  }catch(e){const reason=/^article-[a-z0-9-]+$/.test(e.message)?e.message:'article-fetch-unavailable',result={state:'waiting',reason,until:instant+300000};await db.set(key,result);return result;}
  finally{await db.unlock('source:'+story.id,owner);}
 }};
}
