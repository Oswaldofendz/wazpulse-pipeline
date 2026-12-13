import test from'node:test';import assert from'node:assert/strict';
import{setup,NOW}from'./helpers.js';import{operationsStatus}from'../src/operations-status.js';import worker from'../src/worker.js';
import{createPipeline}from'../src/pipeline.js';
test('operations diagnostic exposes queue state and webhook health without raw updates or credentials',async()=>{
 const s=setup();s.db.native.prepare('INSERT INTO inbox(update_id,payload,created_at) VALUES(?,?,?)').run(9,JSON.stringify({callback_query:{data:'vid:'+'a'.repeat(32),from:{id:'private-user'},message:{text:'private-message'}}}),NOW);
 const data=await operationsStatus(s.env,{now:()=>NOW,fetcher:async()=>Response.json({ok:true,result:{url:'https://example.test/telegram/webhook',pending_update_count:2,last_error_date:NOW/1000,last_error_message:'Wrong response: 503'}})});
 assert.equal(data.webhook.checked,true);assert.equal(data.webhook.pathMatches,true);assert.equal(data.webhook.pendingUpdates,2);assert.equal(data.updates[0].action,'vid:'+'a'.repeat(32));assert.equal(data.inbox[0].state,'new');assert.doesNotMatch(JSON.stringify(data),/test-only|private-user|private-message/);
});
test('a failing webhook probe preserves the queue diagnostic',async()=>{const s=setup();const d=await operationsStatus(s.env,{now:()=>NOW,fetcher:async()=>{throw Error('private network detail');}});assert.equal(d.webhook.checked,false);assert.equal(d.webhook.error,'network');assert.deepEqual(d.inbox,[]);assert.doesNotMatch(JSON.stringify(d),/private network detail/);});
test('operations diagnostic is private',async()=>{const s=setup();const r=await worker.fetch(new Request('https://example.test/admin/operations-status'),s.env,{});assert.equal(r.status,401);});

test('refreshing news controls edits only recent eligible keyboards and preserves review state',async()=>{
 const s=setup(),insert=s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,created_at,state,notification,message_id,priority,snippet) VALUES(?,?,'Fixture','Fixture','https://example.test',?,? ,?,'sent',?,70,'Fixture')");
 for(const[id,state,at,message]of[['a','pending',NOW,'101'],['b','rejected',NOW,'102'],['c','pending',NOW-3*86400000,'103']])insert.run(id.repeat(32),id,at,NOW,state,message);
 const before=s.db.native.prepare('SELECT * FROM stories ORDER BY id').all(),calls=[];
 const p=createPipeline(s.env,{now:()=>NOW,fetcher:async(url,options)=>{assert.ok(url.endsWith('/editMessageReplyMarkup'));calls.push(JSON.parse(options.body));return Response.json({ok:true,result:true});}});
 assert.deepEqual(await p.refreshNewsControls(),{state:'updated',selected:1,updated:1,failed:0});assert.equal(calls[0].message_id,101);assert.deepEqual(calls[0].reply_markup.inline_keyboard.flat().map(b=>b.text),['Twitter','TikTok','Instagram','Video','Descartar']);assert.deepEqual(s.db.native.prepare('SELECT * FROM stories ORDER BY id').all(),before);
 assert.equal((await worker.fetch(new Request('https://example.test/admin/news-controls/refresh',{method:'POST'}),s.env,{})).status,401);
});
