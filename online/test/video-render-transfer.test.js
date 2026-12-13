import test from'node:test';import assert from'node:assert/strict';
import{readRenderedVideo,stageSourceClips}from'../src/video-render-transfer.js';
test('source clips also cross the browser boundary in bounded messages without a single combined media payload',async()=>{
 const clips=Array.from({length:3},(_,n)=>Uint8Array.from({length:400001+n},(_,i)=>(i+n)%256)),stored=[];let calls=0;
 await stageSourceClips({evaluate:async(fn,arg)=>{calls++;if(typeof arg==='number'){stored.push(...Array(arg).fill(''));return;}assert.ok(arg.part.length<=131072);stored[arg.index]+=arg.part;}},clips);
 assert.ok(calls>12);stored.forEach((s,i)=>assert.deepEqual(new Uint8Array(Buffer.from(s,'base64')),clips[i]));
});
test('invalid clip collections are rejected before contacting the browser',async()=>{
 let calls=0;const page={evaluate:async()=>{calls++;}};for(const clips of[[],Array(3).fill('not-binary'),Array(6).fill(new Uint8Array(20))])await assert.rejects(stageSourceClips(page,clips),/input/);assert.equal(calls,0);
});
test('render output is reassembled exactly from bounded browser messages, including padding',async()=>{
 for(const size of[400001,400002,400003]){
  const bytes=Uint8Array.from({length:size},(_,i)=>i%256),encoded=Buffer.from(bytes).toString('base64'),calls=[];
  const result=await readRenderedVideo({evaluate:async(fn,args)=>{calls.push(args);return encoded.slice(args.offset,args.offset+args.count);}},{encodedChars:encoded.length,encodedBytes:size});
  assert.deepEqual(result,bytes);assert.ok(calls.length>3);assert.ok(calls.every(c=>c.count<=131072));
 }
});
test('oversized outputs and malformed, short or overflowing chunks cannot become a ready MP4',async()=>{
 let called=0;await assert.rejects(readRenderedVideo({evaluate:async()=>{called++;}},{encodedChars:12000000,encodedBytes:9000000}),/size/);assert.equal(called,0);
 for(const text of['?'.repeat(136),'A'.repeat(132),'A'.repeat(136)])await assert.rejects(readRenderedVideo({evaluate:async()=>text},{encodedChars:136,encodedBytes:100}),/chunk|length/);
});
test('a lost browser chunk fails without returning a partial file or restarting the encoder',async()=>{
 let calls=0;await assert.rejects(readRenderedVideo({evaluate:async()=>{if(++calls===2)throw Error('lost browser');return'A'.repeat(131072);}},{encodedChars:400000,encodedBytes:300000}),/lost browser/);assert.equal(calls,2);
});
