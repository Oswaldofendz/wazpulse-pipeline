import{Buffer}from'node:buffer';
export async function stageSourceClips(page,clips){
 if(!Array.isArray(clips)||clips.length<3||clips.length>5||clips.some(c=>c!==null&&(!(c instanceof Uint8Array)||c.length<12||c.length>10000000))||clips.reduce((n,c)=>n+(c?.length||0),0)>30000000)throw Error('video-transfer-input');
 await page.evaluate(count=>{globalThis.__waSourceClips=Array(count).fill('');},clips.length);
 for(let index=0;index<clips.length;index++){
  if(clips[index]===null){await page.evaluate(index=>{globalThis.__waSourceClips[index]=null;},index);continue;}
  const text=Buffer.from(clips[index]).toString('base64');
  for(let offset=0;offset<text.length;offset+=131072)await page.evaluate(({index,part})=>{globalThis.__waSourceClips[index]+=part;},{index,part:text.slice(offset,offset+131072)});
 }
}
// Keep the full base64 in the browser, which owns the encoder. Returning one
// multi-megabyte JSON message needlessly multiplies the Worker's peak heap.
export async function readRenderedVideo(page,{encodedChars,encodedBytes}){
 if(!Number.isSafeInteger(encodedBytes)||encodedBytes<100||encodedBytes>8500000||encodedChars!==Math.ceil(encodedBytes/3)*4)throw Error('video-transfer-size');
 const output=new Uint8Array(encodedBytes),chunkChars=131072;let written=0;
 for(let offset=0;offset<encodedChars;offset+=chunkChars){
  const count=Math.min(chunkChars,encodedChars-offset),last=offset+count===encodedChars;
  const text=await page.evaluate(({offset,count})=>globalThis.__waEncodedVideo.slice(offset,offset+count),{offset,count});
  if(typeof text!=='string'||text.length!==count||!/^[A-Za-z0-9+/]+={0,2}$/.test(text)||!last&&text.includes('='))throw Error('video-transfer-chunk');
  const bytes=Buffer.from(text,'base64');if(!bytes.length||written+bytes.length>output.length)throw Error('video-transfer-length');output.set(bytes,written);written+=bytes.length;
 }
 if(written!==output.length)throw Error('video-transfer-length');return output;
}
