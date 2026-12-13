const norm=value=>String(value||'').normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
// Countries are visual entities, not evidence that a country committed an act.
// Keep ambiguous bare words such as "us" and "Korean" out of the aliases.
const countries=[
 ['Corea del Norte','North Korea',/\bnorth korea(?:n)?\b|\bcorea del norte\b|\bdprk\b|\brpdc\b|\bpyongyang\b/,'blue horizontal edges, thin white stripes, a wide red middle band and a red five-pointed star in a white disc near the hoist'],
 ['Corea del Sur','South Korea',/\bsouth korea(?:n)?\b|\bcorea del sur\b/],
 ['Estados Unidos','United States',/\bunited states\b|\bu\.s\.(?:a\.)?|\bee\.\s*uu\.|\bestados unidos\b|\busa\b/],
 ['China','China',/\bchina\b|\bchinese\b|\bchino[as]?\b/],['Rusia','Russia',/\brussia(?:n)?\b|\brusi[ao]\b/],['Ucrania','Ukraine',/\bukrain(?:e|ian)\b|\bucrania\b/],
 ['Irán','Iran',/\biran(?:ian)?\b/],['Israel','Israel',/\bisrael(?:i)?\b/],['Arabia Saudita','Saudi Arabia',/\bsaudi(?: arabia)?\b|\barabia saudita\b/],
 ['Japón','Japan',/\bjapan(?:ese)?\b|\bjapon\b/],['India','India',/\bindia(?:n)?\b/],['Taiwán','Taiwan',/\btaiwan(?:ese)?\b/],
 ['Reino Unido','United Kingdom',/\bunited kingdom\b|\breino unido\b|\bbritain\b|\bbritish\b|\buk\b/],
 ['Alemania','Germany',/\bgerman(?:y)?\b|\balemania\b/],['Francia','France',/\bfrance\b|\bfrench\b|\bfrancia\b/],['España','Spain',/\bspain\b|\bspanish\b|\bespana\b/],
 ['Dinamarca','Denmark',/\bdenmark\b|\bdanish\b|\bdinamarca\b/],['Brasil','Brazil',/\bbrazil(?:ian)?\b|\bbrasil\b/],['México','Mexico',/\bmexico\b|\bmexican\b/],
 ['Canadá','Canada',/\bcanada\b|\bcanadian\b/],['Turquía','Türkiye',/\bturkiye\b|\bturquia\b|\bturkish\b/]
];
export function newsVisualCountries(story){
 const headline=norm(story.title),excerpt=norm(story.snippet);
 const find=text=>countries.map(([name,english,pattern,flag])=>({name,english,flag,index:text.search(pattern)})).filter(c=>c.index>=0).sort((a,b)=>a.index-b.index);
 const direct=find(headline);return(direct.length?direct:find(excerpt)).slice(0,2);
}
export function countryMentions(value){const text=norm(value);return countries.map(([name,english,pattern,flag])=>({name,english,flag,index:text.search(pattern)})).filter(c=>c.index>=0).sort((a,b)=>a.index-b.index);}
export function countryContext(countries){
 if(!countries.length)return null;
 return{label:countries.map(c=>c.name).join(' · '),direction:'A photographic close-up of '+countries.map(c=>'the correctly identifiable national flag of '+c.english+(c.flag?' ('+c.flag+')':'')).join(' beside ')+' as the clear focal subject. Flags represent the countries mentioned in the news; do not depict an attack or assign guilt. No person, anonymous hacker, mask or generic office scene.'};
}
