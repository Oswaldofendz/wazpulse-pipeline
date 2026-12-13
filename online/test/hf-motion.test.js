import test from'node:test';import assert from'node:assert/strict';
import{WAN_SPACE,submitMotion,pollMotion,motionPrompt}from'../src/hf-motion.js';
import{withHfConnection}from'../src/hf-connection.js';
import{WAN_BACKUP_SPACE}from'../src/hf-endpoints.js';
const eventId='e'.repeat(32),hash='a'.repeat(64),path='/tmp/gradio/'+hash+'/reference.jpg';
const bytes=new Uint8Array([0,0,0,32,102,116,121,112,...Array(120).fill(0)]);

test('the optional motion adapter uses its own published inputs, fixed host and request-bound downloads',async()=>{
 const calls=[],fetcher=async(url,o={})=>{calls.push({url,o});if(url.endsWith('/upload'))return Response.json([path]);if(url.endsWith('/generate_video'))return Response.json({event_id:eventId});if(url.endsWith(eventId))return new Response('event: complete\ndata: '+JSON.stringify([{video:{url:WAN_BACKUP_SPACE+'/gradio_api/file=/tmp/test.mp4'}}])+'\n\n');return new Response(bytes);};
 const task=await submitMotion('/9j/AAAA','Source-specific movement',{provider:'wan-preview',fetcher,duration:5});assert.equal(task.provider,'wan-preview');
 assert.equal((await pollMotion(task,{fetcher})).state,'ready');assert.ok(calls.every(c=>c.url.startsWith(WAN_BACKUP_SPACE)));
 const data=JSON.parse(calls.find(c=>c.url.endsWith('/generate_video')).o.body).data;assert.equal(data.length,17);assert.equal(data[1],null);assert.equal(data[5],5);assert.deepEqual(data.slice(-3),[true,true,true]);
});
test('motion calls upload actual references, pin every operation to the returned replica and preserve news context',async()=>{
 const calls=[],token='test-only',fetcher=async(url,options)=>{calls.push({url,options});if(url.endsWith('/upload'))return Response.json([path],{headers:{'x-proxied-replica':'replica-1'}});if(url.endsWith('/generate_video'))return Response.json({event_id:eventId});if(url.endsWith('/'+eventId))return new Response('event: complete\ndata: '+JSON.stringify([{url:WAN_SPACE+'/gradio_api/file=/tmp/gradio/'+hash+'/video.mp4'}])+'\n\n');return new Response(bytes);};
 const prompt=motionPrompt({title:'Bybit keeps completed hack report confidential',snippet:'Preliminary forensic reports from 2025.'},{title:'Reservado',body:'Más detalles podrían ayudar a atacantes.'});
 assert.match(prompt,/Bybit/);assert.match(prompt,/2025/);assert.match(prompt,/atacantes/);assert.match(prompt,/not a zoom on a still/);
 const request=await submitMotion('/9j/AAAA',prompt,{fetcher,token});assert.equal(request.replica,'replica-1');
 assert.equal((await pollMotion(request,{fetcher,token})).state,'ready');
 assert.ok(calls.slice(1).every(c=>c.url.startsWith(WAN_SPACE+'/--replicas/replica-1/')));assert.ok(calls.every(c=>c.options.headers['x-hf-authorization']==='Bearer '+token));
 const data=JSON.parse(calls.find(c=>c.options.method==='POST'&&c.url.endsWith('/generate_video')).options.body).data;assert.equal(data[0].path,path);assert.equal(data[4],4);assert.equal(data[1],prompt);
});
test('motion downloads reject foreign hosts, bad files and malformed request identifiers',async()=>{
 let downloads=0;const fetcher=async url=>{if(url.includes('/call/'))return new Response('event: complete\ndata: [{"url":"https://evil.test/private.mp4"}]\n\n');downloads++;return new Response(bytes);};
 await assert.rejects(pollMotion({eventId},{fetcher}),/motion-output-url/);assert.equal(downloads,0);
 await assert.rejects(pollMotion({eventId:'../private'},{fetcher}),/motion-event/);
 await assert.rejects(submitMotion('/9j/AAAA','test',{fetcher:async()=>Response.json(['/private/key.jpg'])}),/motion-file/);
});
test('transient motion polling keeps the original generation and never submits it again',async()=>{
 let calls=0;const result=await pollMotion({eventId,replica:'replica-1'},{fetcher:async(url,options)=>{calls++;assert.equal(options.method,undefined);return new Response('busy',{status:503});}});assert.equal(result.state,'pending');assert.equal(calls,1);
});
test('the stable connection refuses arbitrary service origins before opening a browser',async()=>{await assert.rejects(withHfConnection({},()=>{},'https://evil.test'),/hf-connection-host/);});
test('a generated video is recovered across stale replicas without submitting another GPU job',async()=>{
 let events=0,downloads=0;const fetcher=async(url,o={})=>{assert.notEqual(o.method,'POST');if(url.endsWith(eventId)){events++;return new Response(events===1?'event: error\ndata: "404: Not Found"\n\n':'event: complete\ndata: '+JSON.stringify([{url:WAN_SPACE+'/gradio_api/file=/tmp/gradio/'+hash+'/video.mp4'}])+'\n\n');}downloads++;return downloads===1?new Response('wrong server',{status:403}):new Response(bytes);};
 assert.equal((await pollMotion({eventId},{fetcher})).state,'ready');assert.equal(events,2);assert.equal(downloads,2);
});
