import twitterText from'twitter-text';
import{countryMentions}from'./news-visual-context.js';
export const X_COPY_STYLE='newswire-es-v1';
export function withoutSourceFooter(value){return String(value||'').replace(/(?:^|(?<=[.!?])\s+|\n+)(?:Fuente|Source)\s*:[\s\S]*$/iu,'').trim();}
export function xNewsPrefix(story,{now=Date.now()}={}){
 const text=String(story.title+' '+story.snippet),age=now-Number(story.published_at),fresh=Number.isFinite(age)&&age>=0&&age<=1800000;
 const forecast=/\b(?:predicts?|expects?|forecast|could|might|opinion|analysis|pronostica|prev[eé]|podr[ií]a|an[aá]lisis|cree)\b/i.test(story.title);
 const flow=/\betfs?\b/i.test(text)&&/inflows?|outflows?|entradas|salidas|flujos/i.test(text);
 const followup=/\b(?:updates?|updated|revises?|revisi[oó]n|actualizaci[oó]n|ampl[ií]a|reanuda|reopens?)\b/i.test(story.title);
 const whale=/\b(?:whale|ballena)\b/i.test(text)&&/\b(?:transfers?|moves?|mueve|transfiere|compra|vende)\b/i.test(story.title);
 const actualMove=story.editorial&&((typeof story.editorial==='string'?JSON.parse(story.editorial):story.editorial).marketSnapshot);
 let label=forecast?'INSIGHT':Number.isFinite(age)&&age>86400000?'CONTEXT':flow?'ETF FLOWS':whale?'WHALE ALERT':followup?'UPDATE':actualMove&&fresh?'ALERT':fresh&&Number(story.priority)>=85?'JUST IN':'NEW';
 const countries=countryMentions(story.title),country=countries.length===1?countries[0]:null,flag=country?.english==='United States'?'🇺🇸':country?.english==='China'?'🇨🇳':null;
 const emoji=flag||(/INSIGHT|CONTEXT/.test(label)?'⚡':label==='WHALE ALERT'?'🐋':label==='UPDATE'?'🔥':'🚨');return emoji+' '+label+': ';
}
export function newswireXCopy(story,value,options={}){
 const prefix=xNewsPrefix(story,options),body=withoutSourceFooter(value).replace(/^(?:[\p{Extended_Pictographic}\p{Regional_Indicator}\uFE0F\u200D\s]+)?(?:NEW|LATEST|JUST IN|NOW|TODAY|UPDATE|INSIGHT|ALERT|WHALE ALERT|ETF FLOWS|CONTEXT)\s*:\s*/iu,'').trim();
 const fits=s=>twitterText.parseTweet(s).valid;
 if(fits(prefix+body))return prefix+body;
 const parts=[...new Intl.Segmenter('es',{granularity:'sentence'}).segment(body)].map(s=>s.segment.trim());let selected='';for(const part of parts){const next=selected?selected+' '+part:part;if(!fits(prefix+next))break;selected=next;}
 if(selected)return prefix+selected;
 const e=typeof story.editorial==='string'?JSON.parse(story.editorial):story.editorial,headline=withoutSourceFooter(e?.headline||'');return headline&&fits(prefix+headline)?prefix+headline:null;
}
