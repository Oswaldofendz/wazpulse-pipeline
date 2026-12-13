import test from'node:test';import assert from'node:assert/strict';
import{browserRunStatus}from'../src/render-browser.js';
const now=()=>Date.parse('2026-12-13T10:00:00Z'),limits={usedBrowserTimeSeconds:34.59,activeSessions:[],maxConcurrentSessions:4,allowedBrowserAcquisitions:1,timeUntilNextAllowedBrowserAcquisition:0};
test('final assembly has a separate measured allowance and never invents independent backups',async()=>{
 const r=await browserRunStatus({BROWSER:{}},{getLimits:async()=>limits,now});
 assert.equal(r.id,'cloudflare-browser');assert.equal(r.remaining,565.41);assert.equal(r.used,34.59);assert.equal(r.independentFinalRenderers,1);assert.equal(r.independentFallbackConnected,false);assert.equal(r.remainingStatus,'provider-account-snapshot');assert.equal(r.resetAt,'2026-12-14T00:00:00.000Z');assert.equal(r.status,'available');
});
test('real daily exhaustion and temporary acquisition waits remain distinct',async()=>{
 const daily=await browserRunStatus({BROWSER:{}},{getLimits:async()=>({...limits,usedBrowserTimeSeconds:600.853}),now});assert.equal(daily.status,'daily-limit');assert.equal(daily.remaining,0);
 const rate=await browserRunStatus({BROWSER:{}},{getLimits:async()=>({...limits,timeUntilNextAllowedBrowserAcquisition:12}),now});assert.equal(rate.status,'acquisition-wait');assert.equal(rate.remaining,565.41);
 const busy=await browserRunStatus({BROWSER:{}},{getLimits:async()=>({...limits,activeSessions:[{},{},{},{}]}),now});assert.equal(busy.status,'concurrency-wait');
});
test('failed or incomplete provider checks never report a fictitious balance',async()=>{
 const options={getLimits:async()=>{throw Error('offline');},now};assert.equal((await browserRunStatus({BROWSER:{}},options)).remaining,null);assert.equal((await browserRunStatus({},options)).status,'not-configured');
 const incomplete=await browserRunStatus({BROWSER:{}},{getLimits:async()=>({}),now});assert.equal(incomplete.remaining,null);assert.equal(incomplete.status,'unknown');
});
