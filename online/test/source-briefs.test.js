import test from'node:test';import assert from'node:assert/strict';
import{setup,NOW,article}from'./helpers.js';import{normalizeStory}from'../src/domain.js';import{store}from'../src/store.js';import{createPipeline}from'../src/pipeline.js';import{sourceBriefs,SOURCE_BRIEF_PROVIDER}from'../src/source-briefs.js';
async function fixture(){
 const s=setup({FAST_ENABLED:'true',FAST_ALERTS_ENABLED:'true'}),db=store(s.env.DB),day=new Date(NOW).toISOString().slice(0,10);let translations=0;
 const original=await normalizeStory(article({title:'Treasury yields rise as markets await employment data',source:'CNBC',url:'https://www.cnbc.com/markets/fixture.html',priority:66,publishedAt:new Date(NOW-300000).toISOString()}),NOW);await db.insert(original,NOW);
 s.db.native.prepare('INSERT INTO daily_budget(day,used) VALUES(?,4)').run(day);s.env.AI={run:async(_model,input)=>{translations++;return{response:input.messages[1].content.includes('Nvidia')?'Nvidia publica sus resultados trimestrales actualizados':'Los rendimientos del Tesoro suben mientras el mercado espera datos de empleo'};}};
 return{...s,store:db,day,original,translations:()=>translations};
}
test('analysis reservation cannot silence current source headlines and does not fabricate an editorial score or urgency',async()=>{
 const s=await fixture(),p=createPipeline(s.env,{fetcher:s.fetcher,now:()=>NOW}),result=await p.tick({collect:false});
 assert.equal(result.sourceBrief.state,'ready');assert.equal(result.notifications,1);assert.equal(s.state.calls.filter(c=>c.url.endsWith('/api/analysis/news-angle')).length,0);assert.equal(s.db.native.prepare('SELECT used FROM daily_budget WHERE day=?').get(s.day).used,4);
 const row=await s.store.first('SELECT * FROM stories WHERE id=?',s.original.id),editorial=JSON.parse(row.editorial);assert.equal(row.state,'pending');assert.equal(editorial.provider,SOURCE_BRIEF_PROVIDER);assert.equal(editorial.strength,null);assert.match(s.state.messages[0].text,/NOTICIA RECIENTE/);assert.doesNotMatch(s.state.messages[0].text,/ÚLTIMA HORA/);assert.ok(s.state.messages[0].reply_markup.inline_keyboard.flat().every(b=>!b.url));assert.equal(s.translations(),1);
 assert.equal(s.db.native.prepare('SELECT used FROM daily_budget WHERE day=?').get('source-brief:'+s.day).used,1);assert.equal(s.db.native.prepare('SELECT alerts_used FROM fast_budget WHERE day=?').get(s.day).alerts_used,1);
});
test('old daily source and global alert counters do not silence news; pacing avoids spending AI during the interval',async()=>{
 const s=await fixture();s.db.native.prepare('INSERT INTO fast_budget(day,alerts_used) VALUES(?,12)').run(s.day);s.db.native.prepare('INSERT INTO daily_budget(day,used) VALUES(?,4)').run('source-brief:'+s.day);
 let clock=NOW;const p=createPipeline(s.env,{fetcher:s.fetcher,now:()=>clock});assert.equal((await p.tick({collect:false})).notifications,1);assert.equal(s.translations(),1);assert.equal(s.db.native.prepare('SELECT used FROM daily_budget WHERE day=?').get('source-brief:'+s.day).used,5);
 const next=await normalizeStory(article({title:'Nvidia publishes updated quarterly results',source:'CNBC',url:'https://www.cnbc.com/markets/second-fixture.html',eventKey:'second-fixture',priority:70,publishedAt:new Date(NOW).toISOString()}),NOW);await s.store.insert(next,NOW);assert.equal((await p.tick({collect:false})).sourceBrief.state,'cooldown');assert.equal(s.translations(),1);clock+=15*60000;assert.equal((await p.tick({collect:false})).notifications,1);assert.equal(s.state.messages.length,2);
});
test('forecast, advice and expired source items cannot fill the news gap',async()=>{
 const s=await fixture();s.db.native.prepare("UPDATE stories SET title='How to trade Bitcoin for profit'").run();assert.equal((await sourceBriefs(s.env,{now:()=>NOW}).prepare()).state,'no-current-source');s.db.native.prepare("UPDATE stories SET title='Bitcoin market activity rises',published_at=?").run(NOW-21600001);assert.equal((await sourceBriefs(s.env,{now:()=>NOW}).prepare()).state,'no-current-source');assert.equal(s.translations(),0);
});
test('a failed translation delivers the original headline and does not retry or send it again each tick',async()=>{
 const s=await fixture();let calls=0;s.env.AI.run=async()=>{calls++;throw Error('unavailable');};const p=createPipeline(s.env,{fetcher:s.fetcher,now:()=>NOW});assert.equal((await p.tick({collect:false})).notifications,1);assert.match(s.state.messages[0].text,/TITULAR ORIGINAL/);assert.match(s.state.messages[0].text,/Treasury yields/);assert.equal((await p.tick({collect:false})).notifications,0);assert.equal(calls,1);assert.equal(s.db.native.prepare('SELECT state FROM stories').get().state,'pending');
});

test('source delivery remains available with exhausted translation calls, redaction disabled and a prior analysis retry',async()=>{
 const s=await fixture();s.env.AI_ENABLED='false';s.db.native.prepare('INSERT INTO daily_budget(day,used) VALUES(?,24)').run('fast-translation:'+s.day);s.db.native.prepare("UPDATE stories SET state='failed',attempts=3,retry_at=?").run(NOW+1800000);const result=await createPipeline(s.env,{fetcher:s.fetcher,now:()=>NOW}).tick({collect:false});assert.equal(result.notifications,1);assert.equal(s.translations(),0);assert.match(s.state.messages[0].text,/TITULAR ORIGINAL/);assert.equal(s.db.native.prepare('SELECT used FROM daily_budget WHERE day=?').get('fast-translation:'+s.day).used,24);
});
test('translation recovery edits the same original headline once; a failed edit retries without another AI request',async()=>{
 const s=await fixture();let clock=NOW,calls=0,failEdit=true,edits=0;s.env.AI.run=async()=>{calls++;return calls===1?{response:''}:{response:'Los rendimientos del Tesoro suben mientras el mercado espera datos de empleo'};};
 const p=createPipeline(s.env,{now:()=>clock,fetcher:async(url,options)=>{if(url.endsWith('/editMessageText')){edits++;if(failEdit)throw Error('Edit unavailable');return Response.json({ok:true,result:true});}return s.fetcher(url,options);}});
 assert.equal((await p.tick({collect:false})).notifications,1);const message=s.db.native.prepare('SELECT message_id FROM stories').get().message_id;assert.equal((await p.tick({collect:false})).notifications,0);assert.equal(calls,1);
 clock+=15*60000;assert.equal((await p.tick({collect:false})).translation,'edit-pending');assert.equal(calls,2);failEdit=false;clock+=15*60000;assert.equal((await p.tick({collect:false})).translation,'updated');assert.equal(calls,2);assert.equal(edits,2);assert.equal(s.state.messages.length,1);assert.equal(s.db.native.prepare('SELECT message_id FROM stories').get().message_id,message);assert.equal(JSON.parse(s.db.native.prepare('SELECT editorial FROM stories').get().editorial).translationNoticePending,undefined);
});

test('a lost Telegram delivery does not block a different later headline or resend the uncertain one',async()=>{
 const s=await fixture();let clock=NOW;s.env.AI=undefined;s.state.failTelegram=true;const p=createPipeline(s.env,{now:()=>clock,fetcher:s.fetcher});await p.tick({collect:false});assert.equal(s.db.native.prepare('SELECT notification FROM stories').get().notification,'uncertain');s.state.failTelegram=false;clock+=16*60000;
 const next=await normalizeStory(article({title:'Nvidia publishes quarterly results',source:'CNBC',url:'https://www.cnbc.com/markets/recovery-fixture.html',eventKey:'recovery-fixture',priority:70,publishedAt:new Date(clock).toISOString()}),clock);await s.store.insert(next,clock);assert.equal((await p.tick({collect:false})).notifications,1);assert.equal(s.state.messages.length,2);assert.equal(s.db.native.prepare("SELECT COUNT(*) AS n FROM stories WHERE notification='uncertain'").get().n,1);
});
