import test from'node:test';import assert from'node:assert/strict';
import{marketPanelSnapshot,heatmapPanelHtml}from'../src/market-panels.js';import{xPairPlan,xPairHtml,createXPairImages}from'../src/x-pair.js';import{setup,NOW}from'./helpers.js';
const story=(title,editorial={})=>({id:'b'.repeat(32),title,snippet:'',source:'Fixture',published_at:NOW,editorial});
const row=(symbol,change,extra={})=>({symbol,name:symbol,price:100+change,previous:100,dayChange:change,at:NOW,source:'Fixture',basis:'close',...extra});
const snapshot={version:1,at:NOW,trigger:{symbol:'^IXIC',period:'session',change:-3},rows:[row('^IXIC',-3),row('^GSPC',-2),row('NVDA',1)]};

test('verified logo pairs and directional price panels finish with no image-provider call even at zero allowance',async()=>{
 const s=setup({MEDIA_ENABLED:'true',DAILY_VISUAL_LIMIT:'0'}),images=createXPairImages(s.env,{now:()=>NOW,generate:async()=>{throw Error('No AI expected');},fetcher:async()=>{throw Error('No download expected');}});
 for(const [i,title]of['Bitcoin and Solana discuss network security','Nvidia and Apple announce collaboration','BlackRock discusses Bitcoin','Bitcoin falls 5%'].entries()){
  const result=await images.next({...story(title),id:String(i).repeat(32)});assert.equal(result.state,'ready');assert.equal(result.frames[0].provider,'identified-mark');assert.ok(['identified-mark','editorial-direction'].includes(result.frames[1].provider));
 }
 assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM carousel_images').get().n,0);
});
test('logo backgrounds use known brand palettes and the footer switches to readable dark ink on orange and green',()=>{
 for(const[id,color]of[['bitcoin','#F7931A'],['nvidia','#76B900'],['apple','#000000'],['solana','#000000']]){
  const html=xPairHtml(story('Fixture'),{kind:'identity',identity:id,label:id},0);assert.ok(html.includes('background:'+color));assert.match(html,/data-brand-panel=/);assert.doesNotMatch(html.match(/<section data-brand-panel[\s\S]*?<\/section>/)[0],/radial-gradient/);assert.doesNotMatch(html,/Ilustración con IA/);assert.ok(html.includes('color:'+(['bitcoin','nvidia'].includes(id)?'#101820':'#fff')));assert.match(html,/Instagram @wacapital/);
 }
});
test('the actual price movement of a named person’s company keeps the person and uses a red or green diagram',()=>{
 const p=xPairPlan(story('Michael Saylor’s Strategy $MSTR shares crash 15% pre-market'));assert.equal(p.frames[0].portrait,'saylor');assert.equal(p.frames[1].kind,'direction');assert.equal(p.frames[1].asset,'Strategy');assert.equal(p.frames[1].direction,'down');
});
test('a technology announcement or unconfirmed forecast never becomes a bullish arrow',()=>{
 const p=xPairPlan(story('Solana plans post-quantum security for its mainnet'));assert.equal(p.frames[0].identity,'solana');assert.equal(p.frames[1].label,'Computación cuántica');assert.equal(p.frames[1].illustrativeChart,false);
 for(const title of['Solana could rise after its upgrade','Strategy shares may crash tomorrow','Apple raises prices for its devices','Apple drops lawsuit'])assert.notEqual(xPairPlan(story(title)).frames[1].kind,'direction');
});
test('a broad market story selects a factual map; a single-asset story retains its measured price chart',()=>{
 assert.equal(xPairPlan(story('Nasdaq falls as US stock markets retreat',{marketSnapshot:snapshot})).frames[1].kind,'heatmap');
 const single={...snapshot,trigger:{symbol:'NVDA',period:'session',change:1}};assert.equal(xPairPlan(story('Nvidia rises 1%',{marketSnapshot:single})).frames[1].kind,'chart');
 const html=xPairHtml(story('Fixture'),{kind:'heatmap',snapshot},1);assert.match(html,/−3,00%/);assert.match(html,/\+1,00%/);assert.match(html,/áreas iguales, sin peso por capitalización/);assert.match(html,/2026-10-31 12:00 UTC/);assert.doesNotMatch(html.replace(/src="data:[^"]+"/g,''),/Ilustración con IA|undefined|NaN/);
});
test('maps reject stale, future, duplicate and inconsistent prices and cannot manufacture missing companies',()=>{
 const input=structuredClone(snapshot);input.rows.push(row('OLD',-4,{at:NOW-180001}),row('FUTURE',-4,{at:NOW+1}),row('BAD',5,{price:80}),row('NVDA',1));
 assert.deepEqual(marketPanelSnapshot(input).rows.map(r=>r.symbol),['^IXIC','^GSPC','NVDA']);
 const bad={...snapshot,rows:[row('^IXIC',-3,{price:110})]};assert.equal(marketPanelSnapshot(bad),null);assert.throws(()=>heatmapPanelHtml(bad),/Insufficient/);
 const missing={...snapshot,rows:snapshot.rows.slice(0,2)};assert.equal(xPairPlan(story('Nasdaq falls',{marketSnapshot:missing})).frames[1].kind,'chart');
});
test('fresh market news reuses monitor quotes without HTTP calls, preserves its text and freezes the cut for retries',async()=>{
 const s=setup({MEDIA_ENABLED:'true',DAILY_VISUAL_LIMIT:'0'}),input=story('Nasdaq falls as US stock markets retreat'),before=structuredClone(input);
 for(const r of snapshot.rows)s.db.native.prepare('INSERT INTO runtime(key,value) VALUES(?,?)').run('fast_quote:'+r.symbol,JSON.stringify({quote:r,history:[]}));
 const images=createXPairImages(s.env,{now:()=>NOW,fetcher:async()=>{throw Error('No external call');},generate:async()=>{throw Error('No image generation');}});
 const result=await images.next(input);assert.equal(result.state,'ready');assert.deepEqual(result.frames.map(f=>f.kind),['chart','heatmap']);assert.deepEqual(input,before);
 s.db.native.prepare("DELETE FROM runtime WHERE key GLOB 'fast_quote:*'").run();assert.equal((await images.next(input)).state,'ready');
 const old=await images.describe({...input,id:'d'.repeat(32),published_at:NOW-1800001});assert.notEqual(old.plan.frames[1].kind,'heatmap');
});
