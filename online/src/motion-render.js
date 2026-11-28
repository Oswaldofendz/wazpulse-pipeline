import{Buffer}from'node:buffer';
import{waCapitalLogo}from'../assets/brand-logo-transparent.js';
import{VIDEO_LIBRARIES}from'./video-render.js';

// Decode generated footage. No still images, artificial camera pans or speech.
export async function encodeMotionVideo(payload){
 const M=globalThis.Mediabunny,canvas=document.createElement('canvas');canvas.width=1080;canvas.height=1920;
 const background=document.createElement('canvas');background.width=108;background.height=192;const bg=background.getContext('2d',{alpha:false});
 document.body.style.margin='0';document.body.appendChild(canvas);const ctx=canvas.getContext('2d',{alpha:false});
 const logo=await new Promise((resolve,reject)=>{const i=new Image();i.onload=()=>resolve(i);i.onerror=reject;i.src=payload.logo;});
 const decode=s=>Uint8Array.from(atob(s),c=>c.charCodeAt(0));
 const target=new M.BufferTarget(),output=new M.Output({format:new M.Mp4OutputFormat({fastStart:'in-memory'}),target});
 const source=new M.CanvasSource(canvas,{codec:'avc',quality:new M.Quality({bitrate:1800000}),latencyMode:'realtime',keyFrameInterval:2});
 output.addVideoTrack(source,{frameRate:30});output.setMetadataTags({title:payload.plan.title,artist:'WaCapital',comment:'Escenas ilustrativas generadas con IA. Sin narración. Fuente: '+payload.plan.source.url});
 const wrap=(text,maxWidth,font,maxLines)=>{ctx.font=font;const lines=[];let line='';for(const word of String(text).split(/\s+/)){const next=line?line+' '+word:word;if(ctx.measureText(next).width>maxWidth&&line){lines.push(line);line=word;}else line=next;}if(line)lines.push(line);return lines.length<=maxLines?lines:null;};
 let offset=0,originalFrames=0;
 await output.start();
 for(let i=0;i<payload.clips.length;i++){
  const input=new M.Input({source:new M.BlobSource(new Blob([decode(payload.clips[i])],{type:'video/mp4'})),formats:M.ALL_FORMATS});
  try{
   const track=await input.getPrimaryVideoTrack(),duration=await input.computeDuration();
   if(!track||duration<2||duration>6)throw Error('motion-clip-duration');
   const scene=payload.plan.scenes[i],count=Math.floor(duration*30),sink=new M.CanvasSink(track,{poolSize:1});let lastStamp=-1;
   const timestamps=Array.from({length:count},(_,frame)=>frame/30);
   let n=0;
   for await(const frame of sink.canvasesAtTimestamps(timestamps)){
    if(!frame)throw Error('motion-missing-frame');
    if(frame.timestamp!==lastStamp){originalFrames++;lastStamp=frame.timestamp;}
    const shot=frame.canvas,w=shot.width,h=shot.height;
    // The moving background fills 9:16; preserve the whole subject of square
    // reference clips instead of cropping away hands or the principal object.
    ctx.fillStyle='#070c14';ctx.fillRect(0,0,1080,1920);
    const cover=Math.max(108/w,192/h);bg.filter='blur(4px) brightness(.45)';bg.drawImage(shot,(108-w*cover)/2,(192-h*cover)/2,w*cover,h*cover);ctx.drawImage(background,0,0,1080,1920);
    const scale=Math.min(1080/w,1920/h),vw=w*scale,vh=h*scale;
    ctx.drawImage(shot,(1080-vw)/2,(1920-vh)/2,vw,vh);
    const top=ctx.createLinearGradient(0,0,0,540);top.addColorStop(0,'#050a13ed');top.addColorStop(1,'#050a1300');ctx.fillStyle=top;ctx.fillRect(0,0,1080,540);
    const bottom=ctx.createLinearGradient(0,1240,0,1760);bottom.addColorStop(0,'#050a1300');bottom.addColorStop(.6,'#050a13dc');bottom.addColorStop(1,'#050a13fa');ctx.fillStyle=bottom;ctx.fillRect(0,1240,1080,680);
    ctx.drawImage(logo,60,112,88,88);ctx.fillStyle='#ffffff';ctx.font='bold 24px Arial';ctx.fillText('WA CAPITAL',174,166);
    ctx.font='20px Arial';ctx.fillStyle='#bceaff';ctx.fillText('ESCENAS CON IA',64,238);
    let size=76,lines;while(!(lines=wrap(scene.title,830,'bold '+size+'px Arial',3))&&size>48)size-=2;
    if(!lines)throw Error('motion-title-overflow');ctx.fillStyle='#ffffff';ctx.font='bold '+size+'px Arial';lines.forEach((line,j)=>ctx.fillText(line,60,334+j*(size+7)));
    const detail=scene.detail||'';let detailSize=45,details;
    while(!(details=wrap(detail,820,'bold '+detailSize+'px Arial',3))&&detailSize>34)detailSize--;
    if(!details)throw Error('motion-detail-overflow');
    ctx.fillStyle='#f5f8ff';ctx.font='bold '+detailSize+'px Arial';details.forEach((line,j)=>ctx.fillText(line,64,1434+j*(detailSize+10)));
    ctx.fillStyle='#70dfff';ctx.fillRect(64,1370,56,5);
    ctx.font='23px Arial';ctx.fillStyle='#d0dce7';ctx.fillText(payload.plan.source.name+' · '+payload.plan.source.publishedAt.slice(0,10),64,1645);
    ctx.font='20px Arial';ctx.fillText('Ilustración con IA · No es una grabación del suceso',64,1683);
    await source.add(offset+n/30,1/30);n++;
   }
   offset+=count/30;
  }finally{input.dispose();}
 }
 source.close();await output.finalize();
 if(offset<4||offset>18||originalFrames<30)throw Error('motion-insufficient-footage');
 const blob=new Blob([target.buffer],{type:'video/mp4'});if(blob.size>8500000)throw Error('motion-video-size');
 const base64=await new Promise(resolve=>{const r=new FileReader();r.onload=()=>resolve(r.result.split(',')[1]);r.readAsDataURL(blob);});
 return{base64,duration:offset,width:1080,height:1920,fps:30,codec:'h264',audioCodec:null,originalFrames};
}
export async function renderMotionVideo(env,plan,clips){
 const{launch}=await import('@cloudflare/playwright'),browser=await launch(env.BROWSER,{keep_alive:120000});
 try{
  const page=await browser.newPage({viewport:{width:1080,height:1920},deviceScaleFactor:1}),origin='https://wacapital-render.invalid/';
  await page.route('**/*',route=>{const url=route.request().url();if(url===origin)return route.fulfill({contentType:'text/html',body:'<!doctype html><html><head><meta charset="utf-8"></head><body></body></html>'});return url===VIDEO_LIBRARIES[0]||url==='about:blank'||url.startsWith('data:')||url.startsWith('blob:')?route.continue():route.abort();});
  await page.goto(origin,{waitUntil:'load',timeout:15000});await page.evaluate(async url=>{globalThis.Mediabunny=await import(url)},VIDEO_LIBRARIES[0]);
  const result=await page.evaluate(encodeMotionVideo,{plan,clips:clips.map(bytes=>Buffer.from(bytes).toString('base64')),logo:waCapitalLogo});
  return{...result,bytes:new Uint8Array(Buffer.from(result.base64,'base64')),base64:undefined};
 }finally{await browser.close().catch(()=>{});}
}
