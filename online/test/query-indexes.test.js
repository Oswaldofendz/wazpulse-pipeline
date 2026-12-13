import test from'node:test';import assert from'node:assert/strict';
import{setup}from'./helpers.js';import{ensureQueryIndexes}from'../src/query-indexes.js';
import{resourceClipCache}from'../src/resource-clip-cache.js';
import{queryCosts}from'../src/query-cost.js';
test('the capacity counter stays exact after duplicates, rejected writes and deletion without recounting history',async()=>{
 const s=setup(),insert=s.db.native.prepare("INSERT OR IGNORE INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,created_at) VALUES(?,?,'Fixture','Fixture','https://example.test',1,1,'Fixture',1)");
 for(let i=0;i<1000;i++)insert.run(String(i),String(i));insert.run('0','0');s.db.native.exec("DELETE FROM stories WHERE id='5'");assert.equal(s.db.native.prepare('SELECT count FROM story_stats').get().count,999);
 s.db.native.exec('DROP TABLE story_stats');await ensureQueryIndexes(s.env.DB);assert.equal(s.db.native.prepare('SELECT count FROM story_stats').get().count,999);insert.run('new','new');assert.equal(s.db.native.prepare('SELECT count FROM story_stats').get().count,1000);
 const measured=await queryCosts(s.env.DB);assert.equal(measured.dailyUsageMeasured,false);assert.equal(measured.reads[0].rowsReturned,1);assert.equal(measured.reads[0].rowsRead,null);
});
test('existing installations migrate once and source URL checks use an indexed search',async()=>{
 const s=setup();s.db.native.exec('DROP INDEX stories_source_url;DROP INDEX stories_created;DROP INDEX inbox_created');
 const sql='EXPLAIN QUERY PLAN SELECT 1 FROM stories WHERE source_url=?';assert.match(s.db.native.prepare(sql).get('https://example.test').detail,/SCAN stories/);
 let batches=0;const binding={prepare:s.db.prepare,batch:async x=>{batches++;return s.db.batch(x);}};await Promise.all([ensureQueryIndexes(binding),ensureQueryIndexes(binding)]);await ensureQueryIndexes(binding);
 assert.equal(batches,1);assert.match(s.db.native.prepare(sql).get('https://example.test').detail,/SEARCH stories USING COVERING INDEX stories_source_url/);
 for(const sql of['EXPLAIN QUERY PLAN SELECT id FROM stories ORDER BY created_at DESC LIMIT 12','EXPLAIN QUERY PLAN SELECT update_id FROM inbox ORDER BY created_at DESC,update_id DESC LIMIT 12'])assert.doesNotMatch(JSON.stringify(s.db.native.prepare(sql).all()),/USE TEMP B-TREE/);
});
test('fixed runtime namespaces use index ranges and do not treat underscores as wildcards',()=>{
 const s=setup();for(let i=0;i<5000;i++)s.db.native.prepare('INSERT INTO runtime VALUES(?,?)').run('unrelated:'+i,'{}');
 for(const k of['video_source_pending:a','videoXsourceXpending:a','image_primary:a','translation_last:cloudflare'])s.db.native.prepare('INSERT INTO runtime VALUES(?,?)').run(k,'{}');
 const sql="SELECT key FROM runtime WHERE key GLOB 'video_source_pending:*'";assert.deepEqual(s.db.native.prepare(sql).all().map(r=>r.key),['video_source_pending:a']);assert.match(JSON.stringify(s.db.native.prepare('EXPLAIN QUERY PLAN '+sql).all()),/SEARCH runtime USING COVERING INDEX/);
 assert.match(JSON.stringify(s.db.native.prepare("EXPLAIN QUERY PLAN SELECT value FROM runtime WHERE key LIKE 'video_source_pending:%'").all()),/SCAN runtime/);
});
test('resource video cache reads bounded binary chunks without expanding BLOBs into JSON number arrays',async()=>{
 const s=setup(),cache=resourceClipCache(s.env),bytes=new Uint8Array(2100000);bytes.set([102,116,121,112],4);assert.equal(await cache.put('market-desk',bytes),true);assert.deepEqual(await cache.get('market-desk'),bytes);
 s.db.native.exec('UPDATE resource_clip_cache SET position=3 WHERE position=1');assert.equal(await cache.get('market-desk'),null);
});
