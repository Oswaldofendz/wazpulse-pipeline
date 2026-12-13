import test from'node:test';import assert from'node:assert/strict';
import{runVideoStages}from'../src/video-runner.js';
test('a saved MP4 is delivered before loading more clips or contacting an unavailable motion provider',async()=>{
 for(const state of['video-review','video-rendered','video-delivery-deferred','video-delivery-unconfirmed']){
  let motion=0,delivery=0;const result=await runVideoStages({step:async()=>{motion++;throw Error('Do not allocate another render during delivery');}},{step:async()=>{delivery++;return{state};}});
  assert.equal(delivery,1);assert.equal(motion,0);assert.equal(result.video.state,state);assert.equal(result.motion.state,'deferred-for-delivery');
 }
});
test('a completed render is saved for the next delivery turn rather than loading and uploading it again in the same Worker',async()=>{
 const calls=[];let saved=false;const motion={step:async()=>{calls.push('motion');saved=true;return{state:'motion-rendered',bytes:4000000};}},videos={step:async()=>{calls.push('delivery');return{state:saved?'video-review':'idle'};}};
 assert.equal((await runVideoStages(motion,videos)).motion.state,'motion-rendered');assert.deepEqual(calls,['delivery','motion']);
 assert.equal((await runVideoStages(motion,videos)).video.state,'video-review');assert.deepEqual(calls,['delivery','motion','delivery']);
});
