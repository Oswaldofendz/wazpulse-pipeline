import test from'node:test';import assert from'node:assert/strict';
import{setup,NOW}from'./helpers.js';import{persistVideoChunks,readVideoChunks,persistMotionChunks,readMotionChunks,VIDEO_CHUNK_BYTES}from'../src/video-chunks.js';import{ensureVideoSchema}from'../src/videos.js';
const id='7'.repeat(32);
test('motion clips use small RPC batches and a shorter retry cannot retain corrupt old tail chunks',async()=>{
 const s=setup(),batch=s.env.DB.batch.bind(s.env.DB),prepare=s.env.DB.prepare.bind(s.env.DB);let largest=0;
 s.env.DB.prepare=sql=>{const p=prepare(sql);return{bind(...args){const bound=p.bind(...args);bound.mediaBytes=args.reduce((n,a)=>n+(a instanceof ArrayBuffer?a.byteLength:0),0);return bound;}};};s.env.DB.batch=async rows=>{largest=Math.max(largest,rows.reduce((n,r)=>n+(r.mediaBytes||0),0));return batch(rows);};
 const big=new Uint8Array(8200000);big.fill(37);await persistMotionChunks(s.env.DB,id,0,big);assert.deepEqual(await readMotionChunks(s.env.DB,id,0),big);assert.ok(largest<=2800000);
 const shorter=new Uint8Array(1500000);shorter.fill(12);await persistMotionChunks(s.env.DB,id,0,shorter);assert.deepEqual(await readMotionChunks(s.env.DB,id,0),shorter);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM motion_clip_chunks').get().n,2);
 s.db.native.exec('DELETE FROM motion_clip_chunks WHERE position=0');await assert.rejects(readMotionChunks(s.env.DB,id,0),/incomplete/);
});
async function fixture(){const s=setup();await ensureVideoSchema(s.env.DB);s.db.native.prepare("INSERT INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,created_at) VALUES(?,?,'Fixture','Fixture','https://example.test',?,100,'Fixture','approved',?)").run(id,id,NOW,NOW);return s;}
test('a reel larger than seven megabytes is written and read without an oversized D1 RPC',async()=>{
 const s=await fixture(),prepare=s.env.DB.prepare.bind(s.env.DB),batch=s.env.DB.batch.bind(s.env.DB);let writes=0,reads=0,largest=0;
 s.env.DB.prepare=sql=>{const prepared=prepare(sql);return{bind(...args){const bound=prepared.bind(...args),all=bound.all.bind(bound);bound.mediaBytes=args.reduce((n,a)=>n+(a instanceof ArrayBuffer?a.byteLength:0),0);bound.all=async()=>{const result=await all(),size=result.results.reduce((n,r)=>n+(r.encoded?.length||0),0);assert.ok(result.results.length<=1,'reader must bound each temporary response');assert.ok(result.results.every(r=>typeof r.encoded==='string'&&!Object.hasOwn(r,'bytes')),'BLOBs must not expand into arrays of numbers');assert.ok(size<=2*VIDEO_CHUNK_BYTES,'read would exceed the RPC bound');if(size)reads++;return result;};return bound;}};};
 s.env.DB.batch=async statements=>{const size=statements.reduce((n,s)=>n+s.mediaBytes,0);largest=Math.max(largest,size);assert.ok(size<=2*VIDEO_CHUNK_BYTES,'write would exceed the RPC bound');writes++;return batch(statements);};
 const bytes=new Uint8Array(7217938);for(let n=0;n<bytes.length;n++)bytes[n]=n%251;assert.equal(await persistVideoChunks(s.env.DB,id,bytes),6);assert.deepEqual(await readVideoChunks(s.env.DB,id),bytes);assert.equal(writes,3);assert.equal(reads,6);assert.equal(largest,2800000);
});

test('malformed binary transport and missing chunk positions cannot become a plausible partial MP4',async()=>{
 for(const row of[{position:1,encoded:'00'},{position:0,encoded:'0'},{position:0,encoded:'0g'},{position:0,encoded:''},{position:0,encoded:[0,1]},{position:0,encoded:'00'.repeat(VIDEO_CHUNK_BYTES+1)}]){
  const binding={prepare:()=>({bind:()=>({all:async()=>({results:[row]})})})};await assert.rejects(readVideoChunks(binding,id),/incomplete/);
 }
});
test('a failed chunk write never marks a partial file ready and can be safely overwritten',async()=>{
 const s=await fixture(),batch=s.env.DB.batch.bind(s.env.DB);let calls=0;s.env.DB.batch=async statements=>{if(++calls===2)throw Error('interrupted');return batch(statements);};const bytes=new Uint8Array(5000000);await assert.rejects(persistVideoChunks(s.env.DB,id,bytes),/interrupted/);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM video_chunks').get().n,2);
 s.env.DB.batch=batch;await persistVideoChunks(s.env.DB,id,bytes);assert.deepEqual(await readVideoChunks(s.env.DB,id),bytes);s.db.native.prepare('DELETE FROM video_chunks WHERE position=1').run();await assert.rejects(readVideoChunks(s.env.DB,id),/incomplete/);
});
