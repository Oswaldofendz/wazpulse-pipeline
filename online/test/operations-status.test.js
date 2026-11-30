import test from'node:test';import assert from'node:assert/strict';
import{setup,NOW}from'./helpers.js';import{operationsStatus}from'../src/operations-status.js';import worker from'../src/worker.js';
test('operations diagnostic exposes queue state and webhook health without raw updates or credentials',async()=>{
 const s=setup();s.db.native.prepare('INSERT INTO inbox(update_id,payload,created_at) VALUES(?,?,?)').run(9,JSON.stringify({callback_query:{data:'vid:'+'a'.repeat(32),from:{id:'private-user'},message:{text:'private-message'}}}),NOW);
 const data=await operationsStatus(s.env,{now:()=>NOW,fetcher:async()=>Response.json({ok:true,result:{url:'https://example.test/telegram/webhook',pending_update_count:2,last_error_date:NOW/1000,last_error_message:'Wrong response: 503'}})});
 assert.equal(data.webhook.checked,true);assert.equal(data.webhook.pathMatches,true);assert.equal(data.webhook.pendingUpdates,2);assert.equal(data.updates[0].action,'vid:'+'a'.repeat(32));assert.equal(data.inbox[0].state,'new');assert.doesNotMatch(JSON.stringify(data),/test-only|private-user|private-message/);
});
test('a failing webhook probe preserves the queue diagnostic',async()=>{const s=setup();const d=await operationsStatus(s.env,{now:()=>NOW,fetcher:async()=>{throw Error('private network detail');}});assert.equal(d.webhook.checked,false);assert.equal(d.webhook.error,'network');assert.deepEqual(d.inbox,[]);assert.doesNotMatch(JSON.stringify(d),/private network detail/);});
test('operations diagnostic is private',async()=>{const s=setup();const r=await worker.fetch(new Request('https://example.test/admin/operations-status'),s.env,{});assert.equal(r.status,401);});
