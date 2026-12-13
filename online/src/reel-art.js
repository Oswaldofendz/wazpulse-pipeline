import{Buffer}from'node:buffer';import{entityPyramid}from'./entity-pyramid.js';import{headlineMovement}from'./news-subject.js';import{entityIdentities}from'../assets/entity-identities.js';import{newsPortraits}from'../assets/news-portraits.js';import{trump,vance}from'../assets/portraits.js';import{validImage}from'./image-providers.js';
const portraits={...newsPortraits,trump:{name:'Donald Trump',image:trump,author:'Daniel Torok',license:'Public domain'},vance:{name:'JD Vance',image:vance,author:'Daniel Torok',license:'Public domain'}};
export const STORY_REEL='editorial-story-reel-v1';
export function storyReelArt(story){
 const p=entityPyramid(story),hero=p.ranked.find(n=>n.portrait&&portraits[n.portrait]||entityIdentities[n.id]),movement=headlineMovement(story.title),negative=/\b(?:falls?|plunges?|crash|drops?|cae|baja|hack|breach|robo|desplom\w*)\b/i.test(story.title);
 const second=p.ranked.find(n=>n.id!==hero?.id&&n.type!=='context'&&entityIdentities[n.id]&&n.mentions.some(m=>m.field==='title'));
 return{version:2,subject:hero?.name||p.primary?.name||'',identity:hero&&entityIdentities[hero.id]?hero.id:null,portrait:hero?.portrait&&portraits[hero.portrait]?hero.portrait:null,secondary:second?{identity:second.id,subject:second.name,theme:entityIdentities[second.id].panel}:null,accent:movement?.direction==='up'?'#59eda6':movement?.direction==='down'||negative?'#ff3e53':'#66dbff',direction:movement?.direction||null};
}
export async function storyReelAssets(env,plan){
 const art=plan.reelArt||{},mark=entityIdentities[art.identity],photo=portraits[art.portrait];let hero=mark?.image||null,credit=null;
 if(photo){let bytes;if(photo.image)bytes=Buffer.from(photo.image,'base64');else if(photo.localPath&&env.ASSETS){const r=await env.ASSETS.fetch(new Request('https://assets.local'+photo.localPath));if(r.ok)bytes=Buffer.from(await r.arrayBuffer());}
  if(!bytes)for(const url of[photo.url,photo.fallbackUrl])try{if(!url)continue;const u=new URL(url);if(u.protocol!=='https:'||!['upload.wikimedia.org','thumb.wikimedia.org'].includes(u.hostname))continue;const r=await fetch(u,{redirect:'manual',signal:AbortSignal.timeout(8000)});if(!r.ok||Number(r.headers.get('content-length'))>1700000){await r.body?.cancel();continue;}const parts=[],reader=r.body.getReader();let size=0;try{for(;;){const x=await reader.read();if(x.done)break;size+=x.value.length;if(size>1700000){await reader.cancel();throw Error('portrait-size');}parts.push(x.value);}}finally{reader.releaseLock();}bytes=Buffer.concat(parts,size);if(validImage(bytes.toString('base64')))break;bytes=null;}catch{}
  if(bytes&&bytes.length<=1700000&&validImage(bytes.toString('base64'))){const encoded=bytes.toString('base64');hero='data:'+(encoded.startsWith('iVBOR')?'image/png':'image/jpeg')+';base64,'+encoded;credit={author:photo.author,license:photo.license,licenseUrl:photo.licenseUrl};}
 }
 let font=null;if(env.ASSETS){const r=await env.ASSETS.fetch(new Request('https://assets.local/fonts/Montserrat-Variable.ttf'));if(r.ok){const b=Buffer.from(await r.arrayBuffer());if(b.length<1500000)font=b.toString('base64');}}
 return{hero,font,credit,secondaryHero:entityIdentities[art.secondary?.identity]?.image||null,kind:credit?'portrait':hero?'identity':'graphic',theme:mark?.panel||{background:'#101e30'}};
}
// Every highlight is copied literally from validated spoken copy. No external
// prices, extrapolated returns or numbers synthesized by the renderer.
export function storyReelMoment(beat){
 const text=String(beat?.voice||'');
 const date=text.match(/\b(?:enero|febrero|marzo|abril|mayo|junio|julio|agosto|septiembre|octubre|noviembre|diciembre)(?:\s+de)?\s+20\d{2}\b/i);
 const amount=text.match(/(?:[$€]\s*)?\b\d+(?:[.,]\d+)*(?:\s*(?:%|por ciento|mil millones|millones|mill[oó]n|mil|d[oó]lares|euros|paneles|kilovatios|vatios|kW|MW|lanzamientos|semanas|meses|a[nñ]os))?/i);
 const metric=date?.[0]||amount?.[0]||'';
 const focus=String(beat?.headline||'');return{metric:metric.length<=34?metric:'',focus:focus.length<=32?focus:'',basis:'validated-spoken-copy',layout:metric?'metric':'proof'};
}
