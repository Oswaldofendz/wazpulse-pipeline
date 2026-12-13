import{editorialFiller}from'./social-content.js';
import{createArticleContext}from'./article-context.js';
const clean=value=>String(value||'').replace(/<[^>]*>/g,' ').replace(/[\u0000-\u001f]/g,' ').replace(/\s+/g,' ').trim();
const norm=value=>clean(value).normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();

// A carousel's text layout is not a prerequisite for a narrated video. Use the
// original source as evidence, never turn generic carousel filler into facts.
export function creatorSourceKit(story,kit){
 if(kit.quality?.ready!==false&&Array.isArray(kit.slides)&&kit.slides.length>=2)return kit;
 const title=clean(story.title),excerpt=clean(story.snippet),words=(title+' '+excerpt).split(/\s+/).length;
 if(title.length<25||excerpt.length<35||words<24||title.length>500||excerpt.length>2000||norm(title)===norm(excerpt)||editorialFiller(excerpt)||/subscribe|sign up|every weekday|investing club|newsletter|suscr[ií]b|reg[ií]strate/i.test(excerpt))throw Error('video-source-insufficient');
 const parts=[...new Intl.Segmenter('en',{granularity:'sentence'}).segment(excerpt)].map(p=>p.segment.trim());
 const detail=parts.find(p=>p.length>=35&&p.length<=500);if(!detail)throw Error('video-source-insufficient');
 const e=typeof story.editorial==='string'?JSON.parse(story.editorial):story.editorial;
 return{...kit,title:clean(e?.headline||title),quality:{ready:true,issues:[]},videoEvidence:{version:'source-video-v1',basis:'original-headline-and-excerpt',carouselIssues:kit.quality?.issues||[]},
  source:kit.source||{name:story.source,url:story.source_url,publishedAt:new Date(story.published_at).toISOString()},
  // These are reference inputs. Short Spanish on-screen labels come from the
  // validated narration; the source itself remains available in full.
  slides:[{title,body:title},{title,body:detail}]};
}

export function videoSourceSnapshot(parent,kit){
 const source=kit.videoSource;if(!source||!['public-article-v1','public-article-v2'].includes(source.version)||source.url!==parent.source_url)return parent;
 // Never change a reviewed social post to reflect an updated article. A video
 // owns its evidence snapshot, used throughout scripting, images and motion.
 return{...parent,title:source.title,snippet:source.snippet,editorial:{headline:source.title}};
}
export function createVideoSource(env,options={}){
 const articles=createArticleContext(env,options);
 return{async prepare(story,kit){
  let brief;try{brief={state:'ready',story,kit:creatorSourceKit(story,kit)};}catch(e){if(e.message!=='video-source-insufficient')throw e;}
  if(brief&&(clean(story.snippet).split(/\s+/).length>=90||kit.videoSource))return brief;
  const result=await articles.load(story);if(result.state!=='ready')return brief||result;
  const context=result.context,base={title:context.title,quality:{ready:false,issues:['source-enriched']},slides:[],tiktok:{caption:context.title+'\n\nFuente: '+story.source_url},source:{name:story.source,url:story.source_url,publishedAt:new Date(story.published_at).toISOString(),basis:context.basis,checkedAt:context.fetchedAt},videoSource:{...context,url:story.source_url}};
  const enriched=videoSourceSnapshot(story,base);
  try{const sourceKit=creatorSourceKit(enriched,base);sourceKit.videoEvidence.basis=context.basis;return{state:'ready',story:enriched,kit:sourceKit};}catch{return brief||{state:'waiting',reason:'article-source-insufficient',until:(options.now||Date.now)()+900000};}
 }};
}
