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
  if (/^live updates?\s*[:|—–-]/i.test(source)) text = text.replace(/^(?:actualizaciones en (?:tiempo real|directo)|en directo|[uú]ltimas actualizaciones)\s*[:|—–-]\s*/iu, '');
  if (/\b(?:Michael Saylor|MicroStrategy)\b/i.test(source)&&/\bStrategy\b/.test(source))text=text.replace(/\b(?:la )?estrategia de Michael Saylor se (?:derrumba|desploma|hunde)\b/giu,'Las acciones de Strategy, la empresa de Michael Saylor, caen').replace(/\b(?:la )?estrategia de Michael Saylor\b/giu,'Strategy, la empresa de Michael Saylor,').replace(/\bMicroestrategia\b/giu,'Strategy');
  return text.trim();
}
