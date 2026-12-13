import test from'node:test';import assert from'node:assert/strict';
import{browserRunStatus,openRenderBrowser}from'../src/render-browser.js';
const now=()=>Date.parse('2026-12-13T10:00:00Z'),limits={usedBrowserTimeSeconds:34.59,activeSessions:[],maxConcurrentSessions:4,allowedBrowserAcquisitions:1,timeUntilNextAllowedBrowserAcquisition:0};
test('final assembly has a separate measured allowance and never invents independent backups',async()=>{
 const r=await browserRunStatus({BROWSER:{}},{getLimits:async()=>limits,now});
 assert.equal(r.id,'cloudflare-browser');assert.equal(r.remaining,565.41);assert.equal(r.used,34.59);assert.equal(r.independentFinalRenderers,1);assert.equal(r.independentFallbackConnected,false);assert.equal(r.remainingStatus,'provider-account-snapshot');assert.equal(r.resetAt,'2026-12-14T00:00:00.000Z');assert.equal(r.status,'available');
});
test('real daily exhaustion and temporary acquisition waits remain distinct',async()=>{
 const daily=await browserRunStatus({BROWSER:{}},{getLimits:async()=>({...limits,usedBrowserTimeSeconds:600.853}),now});assert.equal(daily.status,'daily-limit');assert.equal(daily.remaining,0);
 const rate=await browserRunStatus({BROWSER:{}},{getLimits:async()=>({...limits,allowedBrowserAcquisitions:0,timeUntilNextAllowedBrowserAcquisition:12}),now});assert.equal(rate.status,'acquisition-wait');assert.equal(rate.remaining,565.41);
 const busy=await browserRunStatus({BROWSER:{}},{getLimits:async()=>({...limits,activeSessions:[{},{},{},{}]}),now});assert.equal(busy.status,'concurrency-wait');
});
test('failed or incomplete provider checks never report a fictitious balance',async()=>{
 const options={getLimits:async()=>{throw Error('offline');},now};assert.equal((await browserRunStatus({BROWSER:{}},options)).remaining,null);assert.equal((await browserRunStatus({},options)).status,'not-configured');
 const incomplete=await browserRunStatus({BROWSER:{}},{getLimits:async()=>({}),now});assert.equal(incomplete.remaining,null);assert.equal(incomplete.status,'unknown');
});
test('a short acquisition pause is rechecked once without spending a rejected launch',async()=>{
 let checks=0,opens=0;const delays=[],browser={};
 assert.equal(await openRenderBrowser({BROWSER:{}},{},{getLimits:async()=>{const allowed=checks++?1:0;return{...limits,allowedBrowserAcquisitions:allowed,timeUntilNextAllowedBrowserAcquisition:allowed?0:1};},wait:async ms=>delays.push(ms),launch:async()=>{opens++;return browser;}}),browser);
 assert.deepEqual(delays,[1100]);assert.equal(checks,2);assert.equal(opens,1);
});
test('the short recheck never bypasses a real quota or grows into repeated launch attempts',async()=>{
 let opens=0,checks=0;const options={getLimits:async()=>({...limits,allowedBrowserAcquisitions:0,usedBrowserTimeSeconds:checks++?600.853:34.59,timeUntilNextAllowedBrowserAcquisition:1}),wait:async()=>{},launch:async()=>{opens++;}};
 await assert.rejects(openRenderBrowser({BROWSER:{}},{},options),/today/);assert.equal(opens,0);assert.equal(checks,2);
 checks=0;options.getLimits=async()=>{checks++;return{...limits,allowedBrowserAcquisitions:0,timeUntilNextAllowedBrowserAcquisition:2};};await assert.rejects(openRenderBrowser({BROWSER:{}},{},options),/throttled/);assert.equal(checks,2);assert.equal(opens,0);
});
test('an explicit acquisition allowance wins over an advisory clock without ignoring the daily limit',async()=>{
 let opened=0;await openRenderBrowser({BROWSER:{}},{},{getLimits:async()=>({...limits,timeUntilNextAllowedBrowserAcquisition:5}),wait:async()=>{throw Error('must not sleep');},launch:async()=>{opened++;}});assert.equal(opened,1);
 await assert.rejects(openRenderBrowser({BROWSER:{}},{},{getLimits:async()=>({...limits,usedBrowserTimeSeconds:600.9,timeUntilNextAllowedBrowserAcquisition:5}),launch:async()=>{throw Error('must not open');}}),/today/);
});
