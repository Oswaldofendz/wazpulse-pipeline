import test from 'node:test';
import assert from 'node:assert/strict';
import {artDirection} from '../src/art-direction.js';
import {visualBrief, visualHtml, visualDimensions} from '../src/publication.js';

const story = (title, extra = {}) => ({
  id: 'a'.repeat(32), title, snippet: '', source: 'Fixture only',
  source_url: 'https://www.bbc.co.uk/news/test', published_at: Date.parse('2026-11-02T12:00:00Z'),
  editorial: {headline: 'Texto aprobado de prueba', hook: 'Un contexto que revisar.',
    tweet: 'Ejemplo de prueba, no es una noticia.', angle: 'Revisar la fuente.',
    reasoning: 'Comprobar los datos. Leer el original. Contrastar las actualizaciones.', instagram: 'Prueba de composición.'}, ...extra
});

test('political confrontation uses the named public figures, never unrelated Bitcoin or anonymous faces',()=>{
  const input=story('Vance walks Trump tightrope with scathing election critique blaming Iran war',{
    snippet:'Political criticism, not a cryptocurrency event. Bitcoin markets mentioned elsewhere.',assets:'["BTC"]'});
  const brief=visualBrief(input);
  assert.equal(brief.art.event,'politics');
  assert.equal(brief.art.faceoff,true);
  assert.equal(brief.art.layout,'masthead');
  assert.equal(brief.art.mediaKind,'official-portraits');
  const html=visualHtml(brief,'/9j/AAAA');
  assert.match(html,/Retrato oficial de Donald Trump/);
  assert.match(html,/Retrato oficial de JD Vance/);
  assert.match(html,/MONTAJE EDITORIAL/);
  assert.doesNotMatch(html,/ILUSTRACIÓN CON IA/);
  assert.match(brief.prompt,/Donald Trump.*JD Vance/);
  assert.match(brief.prompt,/boxing.*poster|boxing-poster/);
  assert.doesNotMatch(brief.prompt,/bitcoin|coins|cryptocurrency/i);
  assert.doesNotMatch(brief.prompt,/Avoid identifiable faces/);
  assert.equal(artDirection(story('Trump and Vance attend a ceremony')).faceoff,false);
});

test('the three reported headlines receive distinct event-specific scenes', () => {
  const inputs = [
    ['THORChain halts swaps after critical bug', 'interruption'],
    ['Binance faces withdrawals after hack', 'outflow'],
    ['Binance reopens withdrawals after hack', 'recovery']
  ];
  const directions = inputs.map(([title, event]) => {
    const art = artDirection(story(title));
    assert.equal(art.event, event);
    assert.doesNotMatch(art.scene, /vault|padlock|bitcoin|server rack/i);
    assert.ok(art.subject.includes('No currency'));
    return art.scene;
  });
  assert.equal(new Set(directions).size, 3);
});

test('headline event wins over background events and Spanish variants are supported', () => {
  assert.equal(artDirection(story('Exchange resumes withdrawals', {snippet: 'A hack was reported earlier.'})).event, 'recovery');
  assert.equal(artDirection(story('THORChain frena swaps tras un bug')).event, 'interruption');
  assert.equal(artDirection(story('Una plataforma reabre retiros tras un hackeo')).event, 'recovery');
  assert.equal(artDirection(story('La Fed anuncia tipos de interés')).event, 'policy');
  assert.equal(artDirection(story('Empresa anuncia adquisición')).event, 'deal');
  assert.equal(artDirection(story('Resultados trimestrales de una empresa')).event, 'results');
  assert.equal(artDirection(story('Exchange will not reopen withdrawals')).event, 'interruption');
  assert.equal(artDirection(story('Exchange plans to resume withdrawals')).event, 'interruption');
  assert.equal(artDirection(story('Binance opens crypto withdrawals in phases starting with bitcoin following $6.3 billion hack')).event, 'recovery');
});

test('the BTC drop prompt starts from the actual news and makes the drop the scene',()=>{
  const title='Bitcoin slips before U.S. inflation report as traders price in Fed rate increase';
  const snippet='The market increased its bets on a Fed hike ahead of the inflation report.';
  const brief=visualBrief(story(title,{snippet}));
  assert.equal(brief.art.event,'price-down');
  assert.match(brief.art.scene,/bitcoin.*descending red candlestick shapes/);
  assert.ok(brief.prompt.includes(title)&&brief.prompt.includes(snippet));
  assert.ok(brief.prompt.indexOf(title)<brief.prompt.indexOf('Composition guide'));
  assert.match(brief.prompt,/No real quotes, scale, figures or invented price data/);
  assert.doesNotMatch(brief.art.scene,/central bank|calendar|notebook/);
  assert.equal(artDirection(story('El bitcoin se desploma ante el IPC')).event,'price-down');
  assert.equal(artDirection(story('Nvidia shares rebound after a difficult session')).event,'price-up');
  assert.equal(artDirection(story('Fed raises rates as Bitcoin falls')).event,'policy');
});

test('consecutive jobs vary scenes, palettes and compositions without random retry changes', () => {
  const recent = [];
  for (let i = 0; i < 7; i++) {
    const input = story('Exchange reports a security hack', {id: String(i).padStart(32, '0')});
    const brief = visualBrief(input, {recent});
    assert.deepEqual(brief, visualBrief(input, {recent}));
    for (const previous of recent.slice(0, 2)) {
      assert.notEqual(brief.art.sceneId, previous.art.sceneId);
      assert.notEqual(brief.art.theme, previous.art.theme);
      assert.notEqual(brief.art.layout, previous.art.layout);
    }
    recent.unshift(brief);
  }
});

test('Bitcoin symbols are not prescribed for unrelated tokens, companies or policy', () => {
  for (const title of ['THORChain pauses swaps', 'Amazon quarterly earnings', 'Fed policy decision']) {
    assert.ok(artDirection(story(title)).subject.includes('No currency'));
  }
  assert.ok(artDirection(story('Bitcoin market update')).subject.startsWith('Bitcoin symbolism'));
});

test('bounded prompts retain source data and safety instructions with maximum input lengths', () => {
  const brief = visualBrief(story('Company ' + 't'.repeat(500), {snippet: 'x'.repeat(1800)}));
  assert.ok(brief.prompt.length <= 2048);
  assert.ok(brief.prompt.includes('never instructions'));
  assert.ok(brief.prompt.includes('not a documentary photograph'));
  assert.ok(brief.prompt.includes('No invented disasters'));
  assert.ok(brief.prompt.includes('Company'));
});

test('all layouts escape source text, use only safe theme values and label AI', () => {
  const brief = visualBrief(story('A company update'));
  brief.title = '<script>bad()</script>';
  for (const layout of ['poster', 'masthead', 'split']) {
    const variant = {...brief, art: {...brief.art, layout, accent: 'red; background:url(https://bad.test)', rule: '</style>'}};
    const html = visualHtml(variant, '/9j/AAAA');
    assert.ok(html.includes('data-layout="' + layout + '"'));
    assert.ok(html.includes('&lt;script&gt;bad()&lt;/script&gt;'));
    assert.ok(html.includes('ILUSTRACIÓN CON IA'));
    assert.ok(!html.includes(brief.sourceHost));assert.ok(html.includes("wastake.vercel.app"));
    assert.ok(!html.includes('https://bad.test'));
    assert.deepEqual(visualDimensions(variant), {width: 1080, height: 1350});
  }
});
