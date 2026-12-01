import{editorialFiller}from'./social-content.js';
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
