import{newsSubjects}from'./news-subject.js';
import{countryMentions}from'./news-visual-context.js';
export const ENTITY_PYRAMID_VERSION='event-entities-v4';
const clean=s=>String(s||'').replace(/<[^>]*>/g,' ').replace(/[\u0000-\u001f]/g,' ').replace(/\s+/g,' ').trim();
const norm=s=>clean(s).normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
const people=[
 ['saylor','Michael Saylor',/\bmichael(?: j\.?)? saylor\b|\bsaylor\b/,'strategy|microstrategy|bitcoin'],
 ['musk','Elon Musk',/\belon musk\b|(?<!maye |kimbal |tosca |errol )\bmusk\b/,'spacex|tesla|elon'],
 ['teng','Richard Teng',/\brichard teng\b|\bteng\b/,'binance'],
 ['huang','Jensen Huang',/\b(?:jensen|jen-hsun) huang\b/],['buffett','Warren Buffett',/\bwarren buffett\b/],
 ['sanders','Bernie Sanders',/\b(?:bernie|bernard) sanders\b/],['powell','Jerome Powell',/\b(?:jerome(?: h\.?)?|jay) powell\b|(?<!colin )\bpowell\b/,'fed|federal reserve|interest rates|reserva federal|tasas'],
 ['trump','Donald Trump',/\bdonald trump\b|(?<!melania |barron |eric |ivanka |lara |tiffany )\btrump\b(?!\s+jr)/],['vance','JD Vance',/\b(?:jd|j\.d\.) vance\b|(?<!usha )\bvance\b/]
];
const cyber=/\bhack\w*\b|\bbreach\b|\bciberataque\b|\brobo\b/;
const background=/\b(?:previously|last year|in comparison|unlike|meanwhile|anteriormente|el ano pasado|a diferencia de|por su parte|mientras tanto)\b/;
const stop=new Set('the this that with from into after before about while company new says said announces announced report reports el los las una unos unas sobre para desde tras ante como mientras empresa nuevo nueva anuncia dice dijo'.split(' '));
const tokens=value=>new Set((norm(value).match(/[a-z0-9]+/g)||[]).filter(t=>t.length>=4&&!stop.has(t)));
const affiliations={saylor:['Strategy','Bitcoin'],musk:['SpaceX','Tesla'],teng:['Binance'],huang:['Nvidia'],powell:['Reserva Federal']};
// A cause can be the second subject even when it is not a proper name. Keep
// these concrete and evidenced; never infer a cause from a price direction.
const contexts=[
 ['quantum-security','Computación cuántica',/\bquantum\b|\b(?:pos|post)?cuantic[ao]s?\b/,'A close documentary photograph of the physical interior of a quantum-computing dilution refrigerator in a laboratory: suspended gold-colored cooling plates, fine coaxial wiring and cryogenic hardware. This represents the technology behind the reported concern, not proof of a successful attack. No cryptocurrency coin, market display, stock chart, person, humanoid robot or padlock.'],
 ['trade-tariffs','Comercio y aranceles',/\btariffs?\b|\barancel\w*\b/,'A documentary photograph of a commercial container terminal with cargo cranes and stacked shipping containers. No politician, trading chart or readable invented tariff figure.'],
 ['cyber-investigation','Investigación de seguridad',/\bforensic\b|\bforense\w*\b|\bcyberattack\b|\bciberataque\b/,'A close documentary photograph of physical digital-forensics equipment and storage drives in a security laboratory. No masked criminal, invented face, bank card or assertion of a new attack.']
];

// Editorial importance, never a social-network weight or a viral probability.
// The original title outranks background text; event roles break ties between
// the company affected, a spokesperson and another named participant.
export function entityPyramid(story){
 const title=clean(story.title).slice(0,500),excerpt=clean(story.snippet).slice(0,1800),nodes=new Map();
 const sources=[{field:'title',text:title},...excerpt.split(/(?<=[.!?])\s+/u).slice(0,10).map(text=>({field:'excerpt',text}))];
 function add(entity,source,index){
  const key=entity.id||norm(entity.name).replace(/[^a-z0-9]+/g,'-'),old=nodes.get(key),mention={field:source.field,index,evidence:source.text.slice(0,240),background:source.field==='excerpt'&&background.test(norm(source.text))};
  if(old){old.mentions.push(mention);return;}nodes.set(key,{...entity,id:key,mentions:[mention]});
 }
 for(const source of sources){const text=norm(source.text);
  for(const s of newsSubjects(source.text,32))if(s.kind!=='politics')add({...s,type:s.kind==='coin'?'asset':s.kind==='market'?'market':'organization'},source,s.index);
  for(const c of countryMentions(source.text))add({...c,type:'country'},source,c.index);
  for(const[id,name,pattern,context]of people){const index=text.search(pattern);if(index>=0&&(!context||new RegExp(context).test(norm(title+' '+excerpt))||text.includes(norm(name))))add({id,name,type:'person',portrait:id},source,index);}
  for(const[id,name,pattern,direction]of contexts){const index=text.search(pattern);if(index>=0)add({id,name,type:'context',direction},source,index);}
 }
 const values=[...nodes.values()],cyberStory=cyber.test(norm(title));
 const titleTokens=tokens(title),titleNames=new Set(values.filter(n=>n.mentions.some(m=>m.field==='title')).map(n=>n.name));
 for(const node of values)for(const mention of node.mentions)if(mention.field==='excerpt'&&!mention.background){
  const textTokens=tokens(mention.evidence),shared=[...textTokens].some(t=>titleTokens.has(t)),associated=(affiliations[node.id]||[]).some(name=>titleNames.has(name));
  if(!shared&&!associated)mention.background=true;
 }
 const firms=values.filter(n=>n.type==='organization'&&n.mentions.some(m=>m.field==='title'));
 const explicitVictims=firms.filter(n=>{const name=norm(n.name),text=norm(title);return new RegExp('(?:hack(?:eo)?|breach|robo)(?: of| at| de| a)?[^.!?]{0,24}\\b'+name+'\\b|\\b'+name+'(?:[’\u0027]s)? (?:hack|breach|suffers|sufre|robado)').test(text);});
 const victims=cyberStory?(explicitVictims.length?explicitVictims:firms.length===1?firms:[]):[];
 for(const node of values){
  const headline=node.mentions.find(m=>m.field==='title'),direct=node.mentions.find(m=>!m.background),first=node.mentions[0];
  node.reasons=[headline?'named-in-title':direct?'named-in-paragraph':'background-mention'];
  node.level=headline?1:direct?2:3;node.score=(headline?100:direct?38:10)+Math.min(8,(node.mentions.length-1)*4);
  if(node.id==='strategy'&&headline&&/\bsaylor\b/i.test(title)){node.score+=15;node.reasons.push('named-person-company');}
  if(node.id==='saylor'&&headline){node.score+=25;node.reasons.push('named-person-central-to-story');}
  if(node.type==='context'){node.score-=25;node.reasons.push('explicit-physical-context');}
  if(headline&&headline.index===Math.min(...values.flatMap(n=>n.mentions.filter(m=>m.field==='title').map(m=>m.index)))){node.score+=12;node.reasons.push('headline-subject');}
  if(victims.includes(node)){node.score+=45;node.role='affected-entity';node.reasons.push('entity-affected-by-event');}
  else if(cyberStory&&node.type==='country'&&headline){node.score+=20;node.role='named-counterpart';node.reasons.push('country-linked-in-title');}
  else if(cyberStory&&node.type==='person'&&victims.length){node.score-=35;node.role='spokesperson';node.reasons.push('spokesperson-below-affected-entity');}
  else node.role=headline?'headline-participant':direct?'paragraph-participant':'background';
  // An incidental location or an ownership modifier must not replace the two
  // participants actually involved in the event.
  const local=norm((headline||first).evidence),at=(headline||first).index;
  // "en EE.UU." locates the event; it should not displace a named opponent
  // or another direct actor. Attribution (e.g. "by North Korea") is not a
  // location and keeps the country's importance.
  if(node.type==='country'&&headline&&/(?:\ben|\bin)\s+(?:los\s+|the\s+)?$/.test(local.slice(Math.max(0,at-16),at))){node.score-=22;node.reasons.push('event-location');}
  if(/(?:-linked| linked| vinculado| vinculada)/.test(local.slice(at+norm(node.name).length,at+norm(node.name).length+18))){node.score-=35;node.reasons.push('ownership-modifier');}
  if(!headline&&node.mentions.every(m=>m.background)){node.reasons.push('background-only');node.level=3;}
 }
 const ranked=values.sort((a,b)=>b.score-a.score||(a.mentions[0].index-b.mentions[0].index)||a.id.localeCompare(b.id));
 const primary=ranked[0]||null,secondary=ranked.find(n=>n.id!==primary?.id&&n.level<3)||null;
 return{version:ENTITY_PYRAMID_VERSION,primary,secondary,ranked:ranked.slice(0,12)};
}
