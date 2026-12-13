import{openRenderBrowser}from'./render-browser.js';
import{Buffer}from'node:buffer';
import{resourceFootage}from'../assets/resource-footage.js';
import{VIDEO_LIBRARIES}from'./video-render.js';
// Self-contained in the isolated browser. URL range reads avoid transferring
// UHD master files through the Worker or storing them in the database.
export async function encodeResourceClip(asset){
 const M=globalThis.Mediabunny;let transferred=0;const limit=32000000;
 let size,wholeFile;
 // Some public CDNs support Range without exposing Content-Range over CORS.
 // An explicit bounded reader avoids the library falling back to whole files.
 const source=new M.CustomSource({getSize:async()=>{
  const r=await fetch(asset.url,{method:'HEAD',redirect:'error',credentials:'omit',signal:AbortSignal.timeout(15000)});size=Number(r.headers.get('content-length'));if(!r.ok||!Number.isSafeInteger(size)||size<=0||size>120000000)throw Error('resource-size');return size;
 },read:async(start,end)=>{
  if(!Number.isSafeInteger(start)||!Number.isSafeInteger(end)||start<0||end>size||start>=end)throw Error('resource-range');
  if(wholeFile)return wholeFile.slice(start,end);if(transferred+end-start>limit)throw Error('resource-range');
  transferred+=end-start;
  const r=await fetch(asset.url,{headers:{Range:'bytes='+start+'-'+(end-1)},redirect:'error',credentials:'omit',signal:AbortSignal.timeout(20000)}),length=Number(r.headers.get('content-length'));
  const whole=r.status===200,expected=whole?size:end-start;if(![200,206].includes(r.status)||length&&length!==expected){await r.body?.cancel();throw Error('resource-transfer:'+r.status+':'+length);}
  if(whole){const extra=size-(end-start);if(transferred+extra>limit){await r.body?.cancel();throw Error('resource-range');}transferred+=extra;}
  const reader=r.body.getReader(),parts=[];let count=0;try{for(;;){const {done,value}=await reader.read();if(done)break;count+=value.length;if(count>expected){await reader.cancel();throw Error('resource-transfer-size');}parts.push(value);}}finally{reader.releaseLock();}
  if(count!==expected)throw Error('resource-transfer-size');const b=new Uint8Array(count);let offset=0;for(const part of parts){b.set(part,offset);offset+=part.length;}if(whole){wholeFile=b;return b.slice(start,end);}return b;
 },maxCacheSize:8000000,prefetchProfile:'none'}),input=new M.Input({source,formats:M.ALL_FORMATS});
 let timer;const expiry=new Promise((_,reject)=>{timer=setTimeout(()=>{input.dispose();reject(Error('resource-timeout'));},55000);});
 try{return await Promise.race([(async()=>{
  const track=await input.getPrimaryVideoTrack(),duration=await input.computeDuration();if(!track||!Number.isFinite(duration)||duration<asset.start+asset.duration-.05)throw Error('resource-duration');
  const canvas=document.createElement('canvas');canvas.width=720;canvas.height=1280;const ctx=canvas.getContext('2d',{alpha:false}),target=new M.BufferTarget(),out=new M.Output({format:new M.Mp4OutputFormat({fastStart:'in-memory'}),target}),video=new M.CanvasSource(canvas,{codec:'avc',quality:new M.Quality({bitrate:1400000}),latencyMode:'realtime'});out.addVideoTrack(video,{frameRate:30});
  out.setMetadataTags({artist:asset.author,comment:asset.license+' · '+asset.licenseUrl+' · Fuente: '+asset.page+' · Fragmento y recorte; sin audio original.'});
  await out.start();const sink=new M.CanvasSink(track,{poolSize:1}),frames=Math.round(asset.duration*30),times=Array.from({length:frames},(_,n)=>asset.start+n/30);let n=0,originalFrames=0,last=-1;
  for await(const frame of sink.canvasesAtTimestamps(times)){if(!frame)throw Error('resource-frame');if(frame.timestamp!==last){last=frame.timestamp;originalFrames++;}const shot=frame.canvas,c=asset.crop||{x:0,y:0,width:1,height:1},sw=shot.width*c.width,sh=shot.height*c.height,scale=Math.max(720/sw,1280/sh),w=sw*scale,h=sh*scale;ctx.drawImage(shot,shot.width*c.x,shot.height*c.y,sw,sh,(720-w)*(asset.focalX??.5),(1280-h)/2,w,h);await video.add(n/30,1/30);n++;}
  video.close();await out.finalize();if(originalFrames<60||n!==frames||target.buffer.byteLength>2200000)throw Error('resource-output');const base64=await new Promise(r=>{const f=new FileReader();f.onload=()=>r(f.result.split(',')[1]);f.readAsDataURL(new Blob([target.buffer],{type:'video/mp4'}));});return{base64,originalFrames,transferred};
 })(),expiry]);}finally{clearTimeout(timer);input.dispose();}
}
export async function renderResourceClip(env,key){
 const asset=resourceFootage[key];if(!asset)throw Error('resource-key');const browser=await openRenderBrowser(env,{keep_alive:120000});
 try{const p=await browser.newPage(),origin='https://wacapital-resource.invalid/';await p.route('**/*',route=>{const url=route.request().url();if(url===origin)return route.fulfill({contentType:'text/html',body:'<!doctype html><meta charset="utf-8">'});return url===asset.url||url===VIDEO_LIBRARIES[0]||url.startsWith('blob:')||url==='about:blank'?route.continue():route.abort();});await p.goto(origin);await p.addScriptTag({content:'globalThis.__name=(fn)=>fn;'});await p.evaluate(async url=>{globalThis.Mediabunny=await import(url)},VIDEO_LIBRARIES[0]);const result=await p.evaluate(encodeResourceClip,asset);return{...result,bytes:new Uint8Array(Buffer.from(result.base64,'base64')),base64:undefined};}finally{await browser.close().catch(()=>{});}
}
