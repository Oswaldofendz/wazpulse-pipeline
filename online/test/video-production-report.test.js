import test from'node:test';import assert from'node:assert/strict';
import{videoProductionReport}from'../src/video-production-report.js';
test('render report preserves measured movement coverage without inventing motion or quota balances',()=>{
 const r=videoProductionReport({voice:'edge-jorge-flow-es-mx',scenes:[{resourceKey:'market-desk'},{}]},{duration:25.123,width:1080,height:1920,fps:30,audioCodec:'aac',originalFrames:280,renderedFrames:754,footageSeconds:9,graphicSeconds:16.123},{script:{words:75,provider:'groq-free'}});
 assert.equal(r.duration,25.12);assert.equal(r.footageRatio,.36);assert.equal(r.resourceShots,1);assert.equal(r.scriptProvider,'groq-free');assert.equal(r.outputFrames,754);assert.deepEqual(r.observations,['graphics-majority','includes-generated-scenes']);assert.equal('motionDetected'in r,false);
 const legacy=videoProductionReport({scenes:[]},{duration:20,width:1080,height:1920,fps:30,originalFrames:100});assert.equal('footageRatio'in legacy,false);
});
test('report measures uninterrupted graphics and scores only footage that is actually selected',()=>{
 const r=videoProductionReport({qualityMetrics:true,visualSelection:'phrase-match-v2',voice:'jorge',scenes:[{resourceKey:'solar-rooftop',visualRelevance:{score:.95}},{renderMode:'data-card',visualRelevance:{score:.15}}]},{duration:20,width:1080,height:1920,fps:30,originalFrames:150,footageSeconds:5,graphicSeconds:15,longestGraphicSeconds:12,visualRuns:[{kind:'graphic',scene:1,start:8,duration:12}]},{speaker:'nestor',script:{beats:[]}});
 assert.equal(r.actualVoice,'nestor');assert.equal(r.requestedVoice,'jorge');assert.equal(r.meanRelevance,.95);assert.equal(r.relevanceScope,'displayed-resource-clips-only');assert.equal(r.longestGraphicSeconds,12);assert.ok(r.observations.includes('long-graphic-run'));assert.ok(r.observations.includes('voice-fallback'));assert.equal(r.visualRuns[0].duration,12);
});
