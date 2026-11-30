import test from'node:test';import assert from'node:assert/strict';
import{setup,NOW,article}from'./helpers.js';import{normalizeStory}from'../src/domain.js';import{store}from'../src/store.js';import{createPipeline}from'../src/pipeline.js';import{sourceBriefs,SOURCE_BRIEF_PROVIDER}from'../src/source-briefs.js';
async function fixture(){
 const s=setup({FAST_ENABLED:'true',FAST_ALERTS_ENABLED:'true'}),db=store(s.env.DB),day=new Date(NOW).toISOString().slice(0,10);let translations=0;
 const original=await normalizeStory(article({title:'Treasury yields rise as markets await employment data',source:'CNBC',url:'https://www.cnbc.com/markets/fixture.html',priority:66,publishedAt:new Date(NOW-300000).toISOString()}),NOW);await db.insert(original,NOW);
 s.db.native.prepare('INSERT INTO daily_budget(day,used) VALUES(?,4)').run(day);s.env.AI={run:async()=>{translations++;return{response:'Los rendimientos del Tesoro suben mientras el mercado espera datos de empleo'};}};
 return{...s,store:db,day,original,translations:()=>translations};
}
test('analysis reservation cannot silence current source headlines and does not fabricate an editorial score or urgency',async()=>{
 const s=await fixture(),p=createPipeline(s.env,{fetcher:s.fetcher,now:()=>NOW}),result=await p.tick({collect:false});
 assert.equal(result.sourceBrief.state,'ready');assert.equal(result.notifications,1);assert.equal(s.state.calls.filter(c=>c.url.endsWith('/api/analysis/news-angle')).length,0);assert.equal(s.db.native.prepare('SELECT used FROM daily_budget WHERE day=?').get(s.day).used,4);
 const row=await s.store.first('SELECT * FROM stories WHERE id=?',s.original.id),editorial=JSON.parse(row.editorial);assert.equal(row.state,'pending');assert.equal(editorial.provider,SOURCE_BRIEF_PROVIDER);assert.equal(editorial.strength,null);assert.match(s.state.messages[0].text,/NOTICIA RECIENTE/);assert.doesNotMatch(s.state.messages[0].text,/ÚLTIMA HORA/);assert.ok(s.state.messages[0].reply_markup.inline_keyboard.flat().some(b=>b.url===s.original.url));assert.equal(s.translations(),1);
 assert.equal(s.db.native.prepare('SELECT used FROM daily_budget WHERE day=?').get('source-brief:'+s.day).used,1);assert.equal(s.db.native.prepare('SELECT alerts_used FROM fast_budget WHERE day=?').get(s.day).alerts_used,1);
});
test('source headlines respect cooldown and shared daily alert capacity before spending translation requests',async()=>{
 const s=await fixture(),briefs=sourceBriefs(s.env,{now:()=>NOW});assert.equal((await briefs.prepare()).state,'ready');assert.equal((await briefs.prepare()).state,'cooldown');assert.equal(s.translations(),1);
 const full=await fixture();full.db.native.prepare('INSERT INTO fast_budget(day,alerts_used) VALUES(?,12)').run(full.day);assert.equal((await sourceBriefs(full.env,{now:()=>NOW}).prepare()).state,'daily-limit');assert.equal(full.translations(),0);
});
test('forecast, advice and expired source items cannot fill the news gap',async()=>{
 const s=await fixture();s.db.native.prepare("UPDATE stories SET title='How to trade Bitcoin for profit'").run();assert.equal((await sourceBriefs(s.env,{now:()=>NOW}).prepare()).state,'no-current-source');s.db.native.prepare("UPDATE stories SET title='Bitcoin market activity rises',published_at=?").run(NOW-21600001);assert.equal((await sourceBriefs(s.env,{now:()=>NOW}).prepare()).state,'no-current-source');assert.equal(s.translations(),0);
});
test('a failed translation is deferred without spending another request every scheduler tick',async()=>{
 const s=await fixture();let calls=0;s.env.AI.run=async()=>{calls++;throw Error('unavailable');};const brief=sourceBriefs(s.env,{now:()=>NOW});assert.equal((await brief.prepare()).state,'translation-wait');assert.equal((await brief.prepare()).state,'translation-wait');assert.equal(calls,1);assert.equal(s.db.native.prepare('SELECT state FROM stories').get().state,'new');
});
