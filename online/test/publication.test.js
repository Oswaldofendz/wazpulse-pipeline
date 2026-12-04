import test from 'node:test';
import assert from 'node:assert/strict';
import {coverSubtitle,xPublication,visualBrief} from '../src/publication.js';

const base={headline:'Binance reabre retiros tras hackeo de $6.3B',hook:'Binance reabre retiros tras un hackeo histórico de $6.3 mil millones.',
  angle:'Bitcoin lidera la primera fase de reapertura.',reasoning:'Revisa el alcance del anuncio.',tweet:'Binance reabre retiros por fases, empezando por Bitcoin.'};
const story=(editorial={})=>({id:'1'.repeat(32),title:'Binance reopens withdrawals',snippet:'Bitcoin leads the first phase.',source:'Fixture',
  source_url:'https://www.coindesk.com/markets/test',published_at:Date.parse('2026-11-02T12:00:00Z'),editorial:{...base,...editorial}});

test('cover keeps the headline and selects complementary approved context instead of repeating it',()=>{
  assert.equal(coverSubtitle(base),base.angle);
  const brief=visualBrief(story());
  assert.equal(brief.title,base.headline);
  assert.equal(brief.hook,base.angle);
  assert.equal(brief.slides[0].body,base.angle);
  assert.equal(coverSubtitle({...base,angle:base.hook,reasoning:base.hook}), '');
});

test('a non-redundant approved hook stays unchanged',()=>{
  assert.equal(coverSubtitle({...base,hook:'Comprueba qué servicios vuelven a estar disponibles.'}),'Comprueba qué servicios vuelven a estar disponibles.');
});

test('X keeps all copy when it fits without the source URL, including a complete closing sentence',()=>{
  const tweet='Binance reabre los retiros por fases, empezando por Bitcoin. El alcance de la reapertura debe contrastarse con el comunicado original antes de interpretar su efecto en el mercado.';
  const result=xPublication(story({tweet}));
  assert.equal(result.text,tweet);
  assert.equal(result.strategy,'full');
  assert.ok(result.weightedLength<=280);
  assert.equal(new URL(result.composeUrl).searchParams.get('text'),result.text);
});

test('oversize copy becomes a complete headline, never a fragment ending in ellipsis or dangling words',()=>{
  const result=xPublication(story({tweet:'🚨 $6.3 MIL MILLONES menos y el sistema aguanta. Binance acaba de abrir los retiros por fases, empezando por Bitcoin. La gran pregunta es si la liquidez resistirá la presión de venta masiva de los usuarios. '+ 'Contexto adicional. '.repeat(10)}));
  assert.ok(result.text.startsWith(base.headline));
  assert.ok(result.weightedLength<=280);
  assert.ok(!/…|\.\.\./.test(result.text));
  assert.ok(!result.text.includes('http'));
});

test('incomplete or wholly oversize copy requires editing without losing the original or opening X',()=>{
  const huge='Textoextenso'.repeat(80);
  const result=xPublication(story({headline:huge,tweet:huge}));
  assert.equal(result.text,huge);
  assert.equal(result.ready,false);
  assert.equal(result.composeUrl,null);
  const fragment=xPublication(story({headline:'Una noticia de los...',tweet:'Esto acaba de...'}));
  assert.equal(fragment.ready,false);
  assert.equal(fragment.composeUrl,null);
});

test('new X variants omit generic engagement questions and preserve complete approved context',async()=>{
 const{xDraftOptions}=await import('../src/publication.js');
 const s=story({headline:'Bitcoin cae un 5,02%',tweet:'Bitcoin cae un 5.02% antes del informe de inflación.',instagram:'Los inversores esperan la publicación del IPC estadounidense.',socialQuestion:'¿Qué nivel de Bitcoin estás siguiendo?'});
 const options=xDraftOptions(s);assert.ok(options[0].text.endsWith(s.editorial.tweet));assert.ok(options.some(o=>o.label==='Con contexto'));assert.ok(options.every(o=>!o.text.includes('estás siguiendo')));assert.ok(options.every(o=>xPublication(s,o.text).ready));
});
test('a specific source-related X question can be offered without forcing it into the default draft',async()=>{
 const{xDraftOptions}=await import('../src/publication.js');
 const s=story({headline:'Binance reabre los retiros de Bitcoin',tweet:'Binance reabre los retiros de Bitcoin por fases.',socialQuestion:'¿Qué retiros de Bitcoin incluye esta reapertura de Binance?'});
 const options=xDraftOptions(s);assert.ok(options.some(o=>o.label==='Pregunta específica'));assert.equal(options[0].text.includes('?'),false);
});
test('a generic empty opening yields to the source-bearing headline without invented figures',async()=>{
 const{xDraftOptions}=await import('../src/publication.js');
 const s=story({headline:'Nvidia publica sus resultados trimestrales',tweet:'Esto lo cambia todo. Las ventas se concentran en los centros de datos.'});
 const options=xDraftOptions(s);assert.match(options[0].text,/: Nvidia publica/);assert.doesNotMatch(options[0].text,/Esto lo cambia|\d/);assert.match(options[0].text,/centros de datos/);
});

test('new X copy removes a generic question and repeated claim while keeping the additional amount and attribution',async()=>{
 const{xDraftOptions}=await import('../src/publication.js');
 const headline='ETF de Bitcoin rozan récord de salidas con pérdidas del 25%',s=story({headline,tweet:headline+'. 🚨 $4.18 mil millones evaporados. Los ETF de Bitcoin acaban de registrar una de sus mayores rachas de salidas de la historia mientras los inversores afrontan pérdidas del 25%. ¿Pánico temporal o cambio de tendencia? Fuente: CoinDesk.'});
 const original=JSON.stringify(s),options=xDraftOptions(s),text=options[0].text;
 assert.match(text,/4\.18 mil millones/);assert.match(text,/25%/);assert.doesNotMatch(text,/Fuente:/);assert.doesNotMatch(text,/Pánico temporal|acaban de registrar/);assert.equal(JSON.stringify(s),original);assert.ok(options.every(v=>!/Pánico temporal|acaban de registrar/.test(v.text)&&xPublication(s,v.text).ready));
});

test('fresh language repairs leave the saved edition untouched and factual headline questions remain valid',async()=>{
 const{xDraftOptions}=await import('../src/publication.js');
 const s={...story({headline:'El administrador mueve $28 millones del bolso del atacante',tweet:'El administrador mueve $28 millones del bolso del atacante. Fuente: CoinDesk.'}),title:'Administrator moves $28 million from attacker wallet'};
 const frozen=s.editorial.tweet;assert.match(xDraftOptions(s)[0].text,/cartera digital/);assert.equal(s.editorial.tweet,frozen);
 const q=story({headline:'¿Qué cambia en los retiros de Bitcoin de Binance?',tweet:'¿Qué cambia en los retiros de Bitcoin de Binance? La reapertura será por fases.'});
 assert.ok(xDraftOptions(q)[0].text.endsWith(q.editorial.tweet));
});
