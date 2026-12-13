import test from 'node:test';
import assert from 'node:assert/strict';
import {setup} from './helpers.js';
import {primaryImage,primaryFailure,PRIMARY_ATTEMPTS} from '../src/image-primary.js';
import {cloudflareQuotaError,quotaAwareEnv} from '../src/media-quota.js';
import {imageWaitNotice} from '../src/channels.js';
const NOW=Date.parse('2026-11-29T10:00:00Z'),brief={model:'fixture',prompt:'Source-specific photograph',steps:4};

test('Cloudflare Flux receives only supported prompt and step fields while the portrait brief stays intact for other providers',async()=>{
 const s=setup({DAILY_VISUAL_LIMIT:'30'}),portrait={...brief,model:'@cf/black-forest-labs/flux-1-schnell',width:576,height:1024};let input;
 s.env.AI={run:async(model,args)=>{assert.equal(model,portrait.model);input=args;if('width'in args||'height'in args)throw Error('Unsupported model fields');return{image:'valid'};}};
 const r=await primaryImage(s.env,'portrait',portrait,{now:NOW,valid:x=>x==='valid'});assert.equal(r.state,'ready');assert.deepEqual(Object.keys(input).sort(),['prompt','steps']);assert.equal(portrait.width,576);assert.equal(portrait.height,1024);
});

test('correcting an old rejected portrait input can retry once without erasing spent image requests',async()=>{
 const s=setup({DAILY_VISUAL_LIMIT:'30'}),portrait={...brief,model:'@cf/black-forest-labs/flux-1-schnell',width:576,height:1024};
 s.db.native.prepare('INSERT INTO runtime(key,value) VALUES(?,?)').run('image_primary:portrait:2026-11-29',JSON.stringify({attempts:2,at:NOW-1000,retryAt:NOW+599000,kind:'generation-unconfirmed',state:'failed'}));s.db.native.prepare('INSERT INTO visual_budget(day,used) VALUES(?,3)').run('2026-11-29');
 let calls=0;const r=await primaryImage(s.env,'portrait',portrait,{now:NOW,generate:async()=>{calls++;return'valid';},valid:x=>x==='valid'});assert.equal(r.state,'ready');assert.equal(calls,1);const saved=JSON.parse(s.db.native.prepare('SELECT value FROM runtime').get().value);assert.equal(saved.attempts,3);assert.equal(s.db.native.prepare('SELECT used FROM visual_budget').get().used,4);
});

test('a lost synchronous generation retries after cooldown without waiting for midnight',async()=>{
 const s=setup({DAILY_VISUAL_LIMIT:'30'});let now=NOW,calls=0;
 const generate=async()=>{if(++calls===1)throw Error('timeout');return'valid';},call=()=>primaryImage(s.env,'image',brief,{now,generate,valid:x=>x==='valid'});
 assert.equal((await call()).kind,'generation-timeout');assert.equal((await call()).state,'deferred');assert.equal(calls,1);
 now+=600001;assert.equal((await call()).state,'ready');assert.equal(calls,2);assert.equal(s.db.native.prepare('SELECT used FROM visual_budget').get().used,2);
});
test('automatic retries are bounded per image and by the shared daily budget',async()=>{
 const s=setup({DAILY_VISUAL_LIMIT:'30'});let now=NOW,calls=0;
 const generate=async()=>{calls++;throw Error('timeout');};
 for(let i=0;i<PRIMARY_ATTEMPTS;i++){assert.equal((await primaryImage(s.env,'image',brief,{now,generate,valid:()=>true})).state,'failed');now+=600001;}
 assert.equal((await primaryImage(s.env,'image',brief,{now,generate,valid:()=>true})).kind,'image-attempt-cap');assert.equal(calls,PRIMARY_ATTEMPTS);
 const capped=setup({DAILY_VISUAL_LIMIT:'1'});await primaryImage(capped.env,'a',brief,{now:NOW,generate:async()=>'valid',valid:()=>true});
 assert.equal((await primaryImage(capped.env,'b',brief,{now:NOW,generate:async()=>{throw Error('must not run');},valid:()=>true})).kind,'daily-image-cap');assert.equal(capped.db.native.prepare('SELECT used FROM visual_budget').get().used,1);
});
test('competing workers claim a generation once before contacting the provider',async()=>{
 const s=setup({DAILY_VISUAL_LIMIT:'30'});let calls=0;const options={now:NOW,generate:async()=>{calls++;await new Promise(r=>setTimeout(r,10));return'valid';},valid:()=>true};
 const results=await Promise.all([primaryImage(s.env,'same',brief,options),primaryImage(s.env,'same',brief,options)]);
 assert.equal(calls,1);assert.equal(results.filter(r=>r.state==='ready').length,1);assert.equal(s.db.native.prepare('SELECT used FROM visual_budget').get().used,1);
});
test('the actual image is stored before the attempt is marked complete',async()=>{
 const s=setup({DAILY_VISUAL_LIMIT:'30'});let saved=false;
 const result=await primaryImage(s.env,'stored',brief,{now:NOW,generate:async()=>'valid',valid:()=>true,onReady:async image=>{assert.equal(image,'valid');assert.equal(JSON.parse(s.db.native.prepare("SELECT value FROM runtime WHERE key=?").get('image_primary:stored:2026-11-29').value).state,'calling');saved=true;}});
 assert.equal(result.state,'ready');assert.equal(saved,true);assert.equal(JSON.parse(s.db.native.prepare("SELECT value FROM runtime WHERE key=?").get('image_primary:stored:2026-11-29').value).state,'ready');
});
test('documented CF capacity code 3040 never closes the daily quota circuit, while 3036 does',async()=>{
 assert.equal(cloudflareQuotaError(Object.assign(Error('Account limited'),{code:3036})),true);
 assert.equal(cloudflareQuotaError(Error('3040: Capacity temporarily exceeded, please try again.')),false);
 assert.equal(primaryFailure(Error('3040: Capacity temporarily exceeded'),NOW).kind,'provider-busy');
 const s=setup();let calls=0;s.env.AI={run:async()=>{if(++calls===1)throw Object.assign(Error('Capacity temporarily exceeded'),{code:3040});return{};}};
 const env=quotaAwareEnv(s.env,{now:()=>NOW});await assert.rejects(env.AI.run('image',{}));await env.AI.run('text',{});assert.equal(calls,2);
});
test('user notices distinguish unconfirmed work, internal caps and a provider quota',()=>{
 const unconfirmed=imageWaitNotice({waitKind:'unconfirmed',progress:{ready:1,total:2},retryAt:NOW+60000},'TikTok');
 assert.match(unconfirmed,/no confirmó/);assert.match(unconfirmed,/1\/2/);assert.doesNotMatch(unconfirmed,/cuota.*agotada|reiniciarse el día/i);
 const internal=imageWaitNotice({waitKind:'internal-cap'},'TikTok');assert.match(internal,/límite de intentos del bot/i);assert.doesNotMatch(internal,/cuota/);
 assert.match(imageWaitNotice({waitKind:'provider-quota'},'TikTok'),/Un proveedor indicó/);
});
