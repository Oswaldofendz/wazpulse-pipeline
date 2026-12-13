import test from'node:test';import assert from'node:assert/strict';
import{setup,NOW}from'./helpers.js';import{reserveNarrationAttempt,narrationRetry}from'../src/video-work-policy.js';import{resourceClipCache}from'../src/resource-clip-cache.js';import{reelFormat}from'../src/reel-format.js';import{drawDynamicReelFrame}from'../src/dynamic-reel-frame.js';
import{resourceFootage}from'../assets/resource-footage.js';
const MP4=new Uint8Array([0,0,0,32,102,116,121,112,...Array(128).fill(0)]);
test('a larger resource catalog retains at most seven cached clips and always retains the newest insert',async()=>{
 const s=setup();let now=NOW;const cache=resourceClipCache(s.env,{now:()=>now});
 for(const key of Object.keys(resourceFootage)){now++;assert.equal(await cache.put(key,MP4),true);assert.ok(await cache.get(key));}
 assert.equal(s.db.native.prepare('SELECT COUNT(DISTINCT cache_key) AS n FROM resource_clip_cache').get().n,7);
});
test('one malformed script cannot exhaust other jobs and an hourly retry renews without resetting daily telemetry',async()=>{
 const s=setup();for(let i=0;i<3;i++)assert.equal((await reserveNarrationAttempt(s.env,'first','script',NOW)).allowed,true);
 const blocked=await reserveNarrationAttempt(s.env,'first','script',NOW);assert.equal(blocked.allowed,false);assert.equal(blocked.until,NOW+3600000);
 assert.equal((await reserveNarrationAttempt(s.env,'second','script',NOW)).allowed,true);assert.equal((await reserveNarrationAttempt(s.env,'first','voice',NOW)).allowed,true);assert.equal((await reserveNarrationAttempt(s.env,'first','script',NOW+3600000)).allowed,true);
});
test('transient text and alignment failures retry in a minute while active and unknown voice submissions stay protected',()=>{
 assert.equal(narrationRetry({message:'capacity temporarily exceeded',code:3040},'voice',NOW),NOW+60000);assert.equal(narrationRetry({message:'HTTP rejection',status:503},'voice',NOW),NOW+60000);
 assert.equal(narrationRetry(Error('network timeout'),'script',NOW),NOW+60000);assert.equal(narrationRetry(Error('network timeout'),'align',NOW),NOW+60000);assert.equal(narrationRetry(Error('lost POST'),'voice',NOW),NOW+86400000);assert.equal(narrationRetry(Error('pending'),'voice',NOW,{active:true}),NOW+30000);
 assert.equal(narrationRetry({message:'neurons quota exhausted'},'align',NOW),Math.floor(NOW/86400000)*86400000+86400000);assert.equal(narrationRetry({retryAt:NOW+300000},'align',NOW),NOW+300000);
});
test('three jobs can reuse one licensed clip without another browser render and caches expire independently of originals',async()=>{
 const s=setup();let now=NOW,renders=0;const cache=resourceClipCache(s.env,{now:()=>now});
 for(let job=0;job<3;job++){let bytes=await cache.get('processor-detail');if(!bytes){renders++;bytes=MP4;assert.equal(await cache.put('processor-detail',bytes),true);}assert.deepEqual(bytes,MP4);}
 assert.equal(renders,1);assert.equal(await cache.put('processor-detail',new Uint8Array(10)),false);await assert.rejects(cache.get('https://localhost/private'),/resource-key/);now+=7*86400000+1;assert.equal(await cache.get('processor-detail'),null);
});
test('partial or corrupt clip caches cannot enter the montage',async()=>{
 const s=setup(),cache=resourceClipCache(s.env,{now:()=>NOW});await cache.put('processor-detail',MP4);s.db.native.prepare("UPDATE resource_clip_cache SET bytes=x'0000'").run();assert.equal(await cache.get('processor-detail'),null);
 await cache.put('processor-detail',MP4);s.db.native.prepare('UPDATE resource_clip_cache SET position=1').run();assert.equal(await cache.get('processor-detail'),null);
});
test('formats follow complete evidence, never turn an incomplete ten-things headline into a list or an upgrade into a forecast',()=>{
 assert.notEqual(reelFormat({title:'Las diez cosas que debes saber',snippet:'A short RSS extract.'}).kind,'evidence-list');
 assert.equal(reelFormat({title:'Tres indicadores',snippet:'1. Primer indicador con datos concretos.\n2. Segundo indicador con datos concretos.\n3. Tercer indicador con datos concretos.'}).kind,'evidence-list');
 assert.equal(reelFormat({title:'Un mercado frente a otro',snippet:'Los datos comparan el mismo periodo.'}).kind,'comparison');assert.equal(reelFormat({title:'Anuncio de propuesta',snippet:'La mejora podría implantarse.'}).kind,'claim-context');
 assert.equal(reelFormat({title:'Nueva fase tras 2025',snippet:'En 2026 se inició la siguiente fase.'}).kind,'timeline');
});
test('the new montage varies semantic layouts, uses full-frame motion and keeps text and branding within bounds',()=>{
 const calls=[],ctx=new Proxy({font:'',measureText(s){return{width:String(s).length*parseFloat(this.font.match(/(\d+)px/)?.[1]||30)*.53};},createRadialGradient:()=>({addColorStop(){}}),createLinearGradient:()=>({addColorStop(){}})},{get:(t,k)=>t[k]||((...a)=>calls.push([k,...a]))}),hero={width:500,height:500},base={hero,logo:hero,heroKind:'identity',art:{version:3,subject:'Bitcoin',accent:'#ff3e53'},source:{name:'Fixture'},beat:{headline:'Bitcoin y la seguridad',voice:'La noticia distingue una advertencia de un ataque confirmado.'}};
 const cover=drawDynamicReelFrame(ctx,null,{...base,cover:true});assert.equal(cover.layout,'cover');assert.ok(cover.titleBottom<1480);
 assert.doesNotThrow(()=>drawDynamicReelFrame(ctx,null,{...base,cover:true,contextBeat:{voice:'Una explicación muy larga con numerosos detalles y suficiente extensión para representar una frase permitida en el guion, que necesita resumirse en la portada sin recortar una palabra o desbordar la composición.'}}));
 assert.equal(drawDynamicReelFrame(ctx,null,{...base,moment:{metric:'11%'}}).layout,'metric');assert.equal(drawDynamicReelFrame(ctx,null,{...base,index:2,secondaryHero:hero,art:{...base.art,secondary:{subject:'Nvidia'}}}).layout,'relationship');
 assert.equal(drawDynamicReelFrame(ctx,null,{...base,index:4,scene:{intent:'custody'}}).layout,'resolution');
 const shot={width:720,height:1280};assert.equal(drawDynamicReelFrame(ctx,shot,{...base}).layout,'footage');const draw=calls.find(c=>c[0]==='drawImage'&&c[1]===shot);assert.ok(draw[8]>=1080&&draw[9]>=1430);
 assert.equal(calls.filter(c=>c[0]==='save').length,calls.filter(c=>c[0]==='restore').length);assert.match(calls.filter(c=>c[0]==='fillText').map(c=>c[1]).join(' '),/VOZ IA/);
});
