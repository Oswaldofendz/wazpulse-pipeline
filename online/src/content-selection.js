const HOUR=3600000;
export const CONTENT_POLICY_VERSION='audience-fit-v1';
const clean=s=>String(s||'').replace(/<[^>]*>/g,' ').replace(/[\u0000-\u001f]/g,' ').replace(/\s+/g,' ').trim();
const norm=s=>clean(s).normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
const stop=new Set('the a an to of on in for with from and after as is are by at el la los las un una de del por para con en tras ante que y se su sus it its new mas'.split(' '));
const tokens=s=>new Set((norm(s).match(/[a-z0-9]+/g)||[]).filter(w=>w.length>2&&!stop.has(w)));
const digits=s=>(norm(s).match(/\d+(?:[.,]\d+)*/g)||[]).map(n=>n.replace(',','.')).sort().join('|');
export function newsTopic(story){
 const text=norm(story.title);
 const topics=[['bitcoin',/\bbitcoin\b|\bbtc\b/],['ethereum',/\bethereum\b|\bether\b/],['central-banks',/\bfed\b|fomc|federal reserve|reserva federal|\bbce\b|central bank/],['inflation',/inflation|inflacion|\bcpi\b|\bpce\b|\bipc\b/],['jobs',/employment|payroll|jobless|unemployment|empleo|nominas/],['stocks',/nasdaq|s&p|dow jones|stocks?|shares?|acciones|bolsa/],['security',/hack|breach|cyber|ciber|phishing|filtracion/],['trade',/tariff|arancel|trade|comercio/],['energy',/\boil\b|petroleo|energy|energia|opec|crude/],['crypto',/crypto|cripto|solana|defi|stablecoin/],['companies',/nvidia|tesla|apple|microsoft|\bspacex\b|\bstarlink\b|\bblue origin\b|\bopenai\b|\banthropic\b|earnings|beneficios|results|resultados/],['rates',/treasury|yields?|bonds?|rendimientos|bonos|rates?|tasas/]];
 return topics.find(([,p])=>p.test(text))?.[0]||(/dollar|euro|yen|dolar|currenc|divisa/.test(text)?'currencies':/\bgold\b|\bsilver\b|\boro\b|commodit/.test(text)?'commodities':'general');
}
function duplicate(a,b){
 if(a.id===b.id)return false;
 const left=norm(a.title),right=norm(b.title);if(left===right)return true;
 if(digits(left)!==digits(right))return false;
 const stance=s=>[/(?:\bnot\b|\bno\b|won.t|never|deny|denies|reject|niega|rechaza)/.test(s),/(?:\brise[sn]?\b|\brose\b|\bsurge\w*|\braise\w*|\bgains?\b|\bsube\b|\baument\w*)/.test(s),/(?:\bfall\w*|\bfell\b|\bdrop\w*|\bcut[st]?\b|\bcae\b|\breduc\w*)/.test(s)].join('|');
 if(stance(left)!==stance(right))return false;
 const x=tokens(left),y=tokens(right),common=[...x].filter(t=>y.has(t)).length;
 return Math.min(x.size,y.size)>=6&&common/Math.max(x.size,y.size)>=.85;
}
export function audienceFit(story,{now=Date.now(),recent=[]}={}){
 const published=Number(story.published_at),age=now-published,topic=newsTopic(story),priority=Number(story.priority)||0,reasons=[];
 if(!Number.isFinite(published)||age<0)return{eligible:false,score:0,topic,reasons:['invalid-or-future-date'],version:CONTENT_POLICY_VERSION};
 const history=recent.filter(r=>Number(r.published_at)<=now&&now-Number(r.published_at)<=24*HOUR);
 const repeated=history.some(r=>duplicate(story,r));
 if(repeated&&priority<95)return{eligible:false,score:0,topic,reasons:['same-reported-event'],version:CONTENT_POLICY_VERSION};
 const freshness=Math.max(0,24-age/HOUR*3),relevance=topic==='general'?0:22;
 if(relevance)reasons.push('audience-topic');if(age<=2*HOUR)reasons.push('recent');
 const concrete=/\d|announc|approv|report|launch|raise|cut|fall|rose|drop|surge|acuerd|anunci|aprueb|public|cae|sube/i.test(story.title)?8:0;
 if(concrete)reasons.push('concrete-development');
 const speculative=/\b(?:could|might|forecast|prediction|opinion|podria|pronostico|prediccion)\b/.test(norm(story.title))?18:0;
 if(speculative)reasons.push('speculative-headline');
 const sameTopic=topic==='general'?0:history.filter(r=>newsTopic(r)===topic&&now-Number(r.published_at)<=4*HOUR).length;
 const repetition=Math.min(18,sameTopic*6);if(repetition)reasons.push('topic-recently-covered');
 // Editorial ordering only. This is not measured search demand, an algorithm
 // weight of a social network or a probability of becoming viral.
 const score=Math.round(freshness+relevance+concrete+Math.max(0,Math.min(25,(priority-60)*.6))-speculative-repetition);
 if(priority>=95)reasons.push('urgent-priority-preserved');
 return{eligible:true,score,topic,reasons,version:CONTENT_POLICY_VERSION};
}
export function rankNews(rows,{now=Date.now(),recent}={}){
 let context=recent;
 if(!context){try{context=JSON.parse(rows[0]?.recent_context||'[]');}catch{context=[];}}
 return rows.map(row=>{const{recent_context,...story}=row;return{...story,audienceFit:audienceFit(story,{now,recent:context})};}).filter(s=>s.audienceFit.eligible).sort((a,b)=>Number(b.priority>=95)-Number(a.priority>=95)||(a.priority>=95&&b.priority>=95?b.priority-a.priority:0)||b.audienceFit.score-a.audienceFit.score||b.published_at-a.published_at);
}
// One database query includes a bounded history. No extra AI call or lookup of
// social trends is needed, and the scheduled request budget remains unchanged.
export const newsCandidatesSql=`SELECT s.*,
 (SELECT json_group_array(json_object('id',r.id,'title',r.title,'published_at',r.published_at,'event_key',r.event_key)) FROM
  (SELECT id,title,published_at,event_key FROM stories WHERE notification='sent' AND state IN ('pending','approved') AND published_at>=? ORDER BY published_at DESC LIMIT 12) r) AS recent_context
 FROM stories s WHERE (s.state='new' OR (?=1 AND s.state='failed') OR (?=1 AND s.state='processing' AND s.lease_until<=?)) AND (?=1 OR s.retry_at<=?) AND s.published_at>=? AND s.published_at<=? AND (?=1 OR s.attempts<3) AND s.priority>=?
 ORDER BY s.priority DESC,s.published_at DESC LIMIT 16`;
export async function newsCandidates(db,now,cutoff,{processing=false,minimum=0,sourceOnly=false}={}){
 return db.all(newsCandidatesSql,now-24*HOUR,sourceOnly?1:0,processing?1:0,now,sourceOnly?1:0,now,cutoff,now,sourceOnly?1:0,minimum);
}
