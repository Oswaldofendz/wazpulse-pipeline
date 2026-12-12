import test from'node:test';import assert from'node:assert/strict';
import{videoProductionReport}from'../src/video-production-report.js';
test('render report preserves measured movement coverage without inventing motion or quota balances',()=>{
 const r=videoProductionReport({voice:'edge-jorge-flow-es-mx',scenes:[{resourceKey:'market-desk'},{}]},{duration:25.123,width:1080,height:1920,fps:30,audioCodec:'aac',originalFrames:280,renderedFrames:754,footageSeconds:9,graphicSeconds:16.123},{script:{words:75,provider:'groq-free'}});
 assert.equal(r.duration,25.12);assert.equal(r.footageRatio,.36);assert.equal(r.resourceShots,1);assert.equal(r.scriptProvider,'groq-free');assert.equal(r.outputFrames,754);assert.deepEqual(r.observations,['graphics-majority','includes-generated-scenes']);assert.equal('motionDetected'in r,false);
 const legacy=videoProductionReport({scenes:[]},{duration:20,width:1080,height:1920,fps:30,originalFrames:100});assert.equal('footageRatio'in legacy,false);
});
