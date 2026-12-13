import test from'node:test';import assert from'node:assert/strict';
import{entityPyramid}from'../src/entity-pyramid.js';import{xPairPlan,createXPairImages,xPairHtml}from'../src/x-pair.js';import{setup,NOW}from'./helpers.js';
import worker from'../src/worker.js';
const story=(title,snippet='')=>({id:'c'.repeat(32),title,snippet,source:'Fixture',source_url:'https://example.test/fixture',published_at:NOW,editorial:{headline:title}});

test('a geographical location does not displace a named opponent in a monetary-policy story',()=>{
 const p=entityPyramid(story('Por qué la Reserva Federal subió de nuevo las tasas de interés en EE.UU. pese a la firme oposición de Trump'));
 assert.deepEqual([p.primary.name,p.secondary.name],['Reserva Federal','Donald Trump']);assert.ok(p.ranked.find(n=>n.id==='estados-unidos').reasons.includes('event-location'));
});
test('a financial filing uses an identified financial resource instead of generating servers or a humanoid robot',()=>{
 const p=xPairPlan(story('Nvidia files delayed 10-Q report after missing last week’s deadline'));
 assert.equal(p.frames[0].identity,'nvidia');assert.equal(p.frames[1].kind,'archive');assert.equal(p.frames[1].archive,'financial');assert.equal(p.frames[1].credit.author,'Tima Miroshnichenko');assert.match(p.frames[1].credit.label,/no es el informe/);
 const other=xPairPlan(story('Nvidia unveils new computing chips'));assert.notEqual(other.frames[1].archive,'financial');
});
test('the event hierarchy records evidence and selects Binance plus North Korea above Teng',()=>{
 const p=entityPyramid(story('Binance CEO Teng apologizes for North Korea hack'));
 assert.deepEqual([p.primary.name,p.secondary.name],['Binance','Corea del Norte']);assert.equal(p.primary.role,'affected-entity');assert.equal(p.ranked.find(n=>n.id==='teng').role,'spokesperson');assert.match(p.primary.mentions[0].evidence,/Binance/);
});
test('SpaceX and Musk are distinct primary participants in both languages and surname order',()=>{
 for(const title of['SpaceX announces launch with Elon Musk','SpaceX anuncia un lanzamiento con Elon Musk','Elon Musk outlines SpaceX launch plan','SpaceX launch plan explained by Musk']){
  const p=xPairPlan(story(title));assert.deepEqual(new Set(p.frames.map(f=>f.label)),new Set(['SpaceX','Elon Musk']));assert.ok(p.frames.some(f=>f.identity==='spacex'));assert.ok(p.frames.some(f=>f.portrait==='musk'));
 }
});
test('a directly related paragraph participant outranks repeated incidental background mentions',()=>{
 const p=entityPyramid(story('SpaceX announces a new mission','Elon Musk explained the mission schedule. Previously Nvidia worked with Microsoft. Meanwhile Nvidia spoke about Nvidia and Tesla.'));
 assert.equal(p.primary.name,'SpaceX');assert.equal(p.secondary.name,'Elon Musk');assert.equal(p.ranked.find(n=>n.name==='Nvidia').level,3);
});
test('selection uses source entities and never substitutes an unrelated generated headline',()=>{
 const s=story('SpaceX announces a new mission','Elon Musk described the next steps.');s.editorial.headline='Bitcoin cae y Trump responde';const p=xPairPlan(s);assert.deepEqual(p.frames.map(f=>f.label),['SpaceX','Elon Musk']);
 const ambiguous=entityPyramid(story('Maye Musk meets Melania Trump','Colin Powell appears in an archive.'));assert.equal(ambiguous.ranked.some(n=>['musk','trump','powell'].includes(n.id)),false);
});
test('a company logo and identified portrait require no image AI and keep truthful labels and credits',async()=>{
 const s=setup({MEDIA_ENABLED:'true',DAILY_VISUAL_LIMIT:'0'}),input=story('SpaceX announces a mission with Elon Musk');let downloads=0;
 s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,editorial,created_at) VALUES(?,?,?,?,?,?,88,?,'approved',?,?)").run(input.id,input.id,input.title,input.source,input.source_url,NOW,input.snippet,JSON.stringify(input.editorial),NOW);
 const images=createXPairImages(s.env,{now:()=>NOW,generate:async()=>{throw Error('No AI expected');},fetcher:async url=>{downloads++;assert.ok(new URL(url).hostname.endsWith('wikimedia.org'));return new Response(Buffer.from('/9j/'+'A'.repeat(160),'base64'));}});
 const result=await images.next(input);assert.equal(result.state,'ready');assert.equal(result.frames[0].provider,'identified-mark');assert.equal(result.frames[1].provider,'licensed-portrait');assert.equal(downloads,1);const html=xPairHtml(input,result.frames[0],0);assert.match(html,/data:image\/svg\+xml;base64/);assert.match(html,/data-brand-panel="spacex"/);assert.match(html,/alt="SpaceX"/);assert.match(html,/wastake\.vercel\.app/);assert.doesNotMatch(html,/Ilustración con IA|base64,undefined/);assert.equal(result.frames[1].credit.author,'NASA/Kim Shiflett');assert.doesNotMatch(xPairHtml(input,result.frames[1],1),/NASA\/Kim Shiflett/);await images.next(input);assert.equal(downloads,1);
});
test('describing a source-only article spends nothing and honors an older frozen visual plan',async()=>{
 const s=setup(),input={...story('SpaceX launches a mission with Elon Musk'),editorial:null},images=createXPairImages(s.env,{now:()=>NOW,generate:async()=>{throw Error('No AI expected');}});
 const before=s.db.native.prepare('SELECT * FROM runtime').all(),r=await images.describe(input);assert.equal(r.state,'planned');assert.deepEqual(r.plan.frames.map(f=>f.label),['SpaceX','Elon Musk']);assert.deepEqual(s.db.native.prepare('SELECT * FROM runtime').all(),before);
 const frozen={version:'x-pair-v2',frames:[{kind:'portrait',label:'Richard Teng',portrait:'teng'},{kind:'ai',label:'Corea del Norte',prompt:'Saved fixture'}]};s.db.native.prepare('INSERT INTO runtime(key,value) VALUES(?,?)').run(r.key,JSON.stringify(frozen));assert.deepEqual((await images.describe(input)).plan,frozen);
 assert.equal((await worker.fetch(new Request('https://test/admin/x-pair/'+input.id+'/plan'),s.env,{})).status,401);
});
