import test from 'node:test';
import assert from 'node:assert/strict';
import {setup,NOW} from './helpers.js';
import {audienceFit,rankNews,newsCandidates} from '../src/content-selection.js';
import {store} from '../src/store.js';
const story=(title,extra={})=>({id:title,event_key:title,title,priority:70,published_at:NOW-300000,...extra});
test('fresh audience-relevant facts precede generic, old and speculative headlines without claiming trend data',()=>{
 const rows=[story('A television personality announces a new show'),story('Bitcoin could rise next month'),story('Fed announces interest rate decision'),story('Stocks drop 3%',{published_at:NOW-5*3600000})];
 const selected=rankNews(rows,{now:NOW,recent:[]});assert.equal(selected[0].title,'Fed announces interest rate decision');assert.ok(selected.findIndex(s=>s.title.includes('could'))>0);assert.ok(selected[0].audienceFit.reasons.includes('audience-topic'));assert.doesNotMatch(JSON.stringify(selected),/viralProbability|trending|searchDemand/);
});
test('recently covered topics give distinct developments a chance while urgent priority remains first',()=>{
 const btc=story('Bitcoin drops 5% after inflation data'),fed=story('Fed publishes a new statement');
 const recent=[story('Bitcoin falls 3%'),story('Bitcoin rises 2%')];assert.equal(rankNews([btc,fed],{now:NOW,recent})[0].id,fed.id);
 const urgent=story('Bitcoin drops 5% after inflation data',{priority:98,id:'urgent'});assert.equal(rankNews([fed,urgent],{now:NOW,recent:[btc]})[0].id,'urgent');
});
test('same event is not repeated across source copies but changed figures remain eligible',()=>{
 const prior=story('Bitcoin drops 5% as stock markets fall after inflation report',{id:'already-sent'});
 assert.equal(audienceFit({...prior,id:'copy'}, {now:NOW,recent:[prior]}).eligible,false);
 assert.equal(audienceFit({...prior,id:'update',event_key:'update',title:prior.title.replace('5%','7%')},{now:NOW,recent:[prior]}).eligible,true);
 assert.equal(audienceFit({...prior,id:'new-figure',title:prior.title.replace('5%','7%')},{now:NOW,recent:[prior]}).eligible,true);
 assert.equal(audienceFit({...prior,id:'reversal',title:prior.title.replace('drops','rises')},{now:NOW,recent:[prior]}).eligible,true);
 assert.equal(audienceFit(story('A different headline',{event_key:prior.event_key}),{now:NOW,recent:[prior]}).eligible,true);
 assert.equal(audienceFit(prior,{now:NOW+25*3600000,recent:[{...prior,id:'old'}]}).eligible,true);
});
test('future and invalid dates cannot become current content',()=>{
 assert.equal(audienceFit(story('Fed announcement',{published_at:NOW+1}),{now:NOW}).eligible,false);
 assert.equal(audienceFit(story('Fed announcement',{published_at:NaN}),{now:NOW}).eligible,false);
});
test('named space and AI companies are relevant business topics without boosting unrelated celebrity headlines',()=>{
 for(const name of['SpaceX','Starlink','Blue Origin','OpenAI','Anthropic'])assert.equal(audienceFit(story(name+' announces a new mission'),{now:NOW}).topic,'companies');
 assert.equal(audienceFit(story('Elon Musk attends a birthday party'),{now:NOW}).topic,'general');
});
test('a single SQL read ranks fresh candidates with delivered history and respects active processing leases',async()=>{
 const s=setup(),db=store(s.env.DB);
 const insert=(id,title,state,published,notification='new',lease=0)=>s.db.native.prepare('INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,notification,created_at,lease_until) VALUES(?,?,?,\'Fixture\',?,?,70,\'Source\',?,?,?,?)').run(id,id,title,'https://example.test/'+id,published,state,notification,NOW,lease);
 insert('sent','Bitcoin drops 5% after inflation data','approved',NOW-300000,'sent');
 insert('copy','Bitcoin drops 5% after inflation data','new',NOW-100000);
 insert('fed','Fed announces a rate decision','new',NOW-200000);
 insert('future','Fed future item','new',NOW+1000);insert('active','Nasdaq falls 2%','processing',NOW-10000,'new',NOW+10000);
 let reads=0;const rows=await newsCandidates({all:async(...a)=>{reads++;return db.all(...a);}},NOW,NOW-21600000,{processing:true});assert.equal(reads,1);assert.equal(rankNews(rows,{now:NOW})[0].id,'fed');assert.ok(!rows.some(r=>r.id==='active'||r.id==='future'));assert.equal((await db.next(NOW,NOW-21600000)).id,'fed');
});

test('editorial selection diagnostics require owner access and never spend an AI request',async()=>{const{default:worker}=await import('../src/worker.js');const s=setup({ADMIN_TOKEN:'fixture-admin',AI:{run:async()=>{throw Error('Read-only diagnosis');}}});const url='https://test.workers.dev/admin/content-selection';assert.equal((await worker.fetch(new Request(url),s.env,{})).status,401);const response=await worker.fetch(new Request(url,{headers:{Authorization:'Bearer fixture-admin'}}),s.env,{});assert.equal(response.status,200);const data=await response.json();assert.equal(data.basis,'editorial-fit-not-viral-probability');assert.equal(data.socialTrendData,false);assert.equal(data.postPerformanceData,false);});
