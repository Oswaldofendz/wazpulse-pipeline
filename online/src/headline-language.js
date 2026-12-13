// Narrow translation repairs supported by the original English expression.
// Used only for fresh copy; stored/selected editions stay frozen.
export function newsSpanish(source, value) {
  let text = String(value || '');
  const casing=(original,replacement)=>/^\p{Lu}/u.test(original)?replacement[0].toUpperCase()+replacement.slice(1):replacement;
  if (/\bwallets?\b/i.test(source)) text = text
    .replace(/\b(del|al|el|un|los|unos)\s+(bolsos?)\b/giu,(phrase,article,word)=>casing(phrase,({del:'de la',al:'a la',el:'la',un:'una',los:'las',unos:'unas'}[article.toLowerCase()])+' '+(/s$/i.test(word)?'carteras digitales':'cartera digital')))
    .replace(/\bbolsos?\b/giu, word => casing(word,/s$/i.test(word) ? 'carteras digitales' : 'cartera digital'));
  if (/\bweighs?\b.{0,65}\b(?:lawsuit|suit|suing|litigation|legal action)\b/i.test(source)) text = text.replace(/\bpesa (?:una )?demanda\b/giu, 'estudia presentar una demanda');
  if (/\bchip names\b/i.test(source)) text = text.replace(/\blos nombres de los chips\b/giu, phrase=>casing(phrase,'las empresas de semiconductores'));
  if(/\bquantum (?:fix|security)|\bpost[- ]quantum\b/i.test(source))text=text.replace(/\b(?:soluci[oó]n|soluciones) para el quantum\b/gi,'seguridad poscuántica').replace(/\bquantum\b/gi,'riesgo cuántico');
  if(/\bcyber stocks\b/i.test(source))text=text.replace(/acciones de (?:las )?empresas de tecnolog[ií]a/gi,'acciones de empresas de ciberseguridad');
  if(/\bpermit reform law\b/i.test(source))text=text.replace(/ley que permite reformas/gi,'ley de reforma de permisos');
  if(/\bstrong orders\b/i.test(source))text=text.replace(/[oó]rdenes fuertes/gi,'pedidos sólidos');
  if (/^live updates?\s*[:|—–-]/i.test(source)) text = text.replace(/^(?:actualizaciones en (?:tiempo real|directo)|en directo|[uú]ltimas actualizaciones)\s*[:|—–-]\s*/iu, '');
  if (/\b(?:Michael Saylor|MicroStrategy)\b/i.test(source)&&/\bStrategy\b/.test(source))text=text.replace(/\b(?:la )?estrategia de Michael Saylor se (?:derrumba|desploma|hunde)\b/giu,'Las acciones de Strategy, la empresa de Michael Saylor, caen').replace(/\b(?:la )?estrategia de Michael Saylor\b/giu,'Strategy, la empresa de Michael Saylor,').replace(/\bMicroestrategia\b/giu,'Strategy');
  return text.trim();
}
// Names and product names may remain English. News sentences may not.
export function isSpanishNews(value){
 const text=String(value||'').replace(/https?:\/\/\S+/g,'').replace(/Fuente\s*:[^.]+\.?/gi,'').trim();
 const english=(text.match(/\b(?:the|is|are|has|have|hasn['’]t|haven['’]t|says?|said|will|would|could|might|amid|ahead|after|before|with|from|by|of|and|to|on|for|as|its|their|developers|proposals|stocks|shares|rises?|falls?|promise|hearing|takeaways|closing|above|price|reached|agreement|merger|new|up|down)\b/gi)||[]).length;
 const spanish=(text.match(/\b(?:el|la|los|las|un|una|de|del|en|tras|por|para|con|ante|desde|hasta|sin|sobre|y|que|se|su|sus|no|dice|afirma|sube|cae|prometen|propuestas|desarrolladores)\b/gi)||[]).length;
 return text.length>=8&&(/[áéíóúñ¿¡]/i.test(text)||spanish>=1)&&!(english>=2&&english>spanish);
}
export function spanishEditorialReady(story){const e=typeof story.editorial==='string'?JSON.parse(story.editorial||'{}'):story.editorial;return Boolean(e&&e.provider!=='source-original'&&e.translationState!=='waiting'&&isSpanishNews(e.headline)&&(!e.tweet||isSpanishNews(e.tweet)));}
