import{openRenderBrowser}from'./render-browser.js';
import{Buffer}from'node:buffer';
import{waCapitalLogo}from'../assets/brand-logo-transparent.js';
import{VIDEO_LIBRARIES}from'./video-render.js';

// Container/decoder latency can shift ASR timestamps. Calibrate only when
// endpoints disagree materially, using measured speech energy, never text speed.
export function calibrateSpeech(samples,rate,timing){
 let sum=0;for(const s of samples)sum+=s*s;const threshold=Math.max(.012,Math.sqrt(sum/samples.length)*.18),hop=Math.round(rate*.01);let first=-1,last=-1;
 for(let i=0;i<samples.length;i+=hop){let energy=0;const n=Math.min(hop,samples.length-i);for(let j=0;j<n;j++)energy+=samples[i+j]**2;if(Math.sqrt(energy/n)>threshold){if(first<0)first=i/rate;last=(i+n)/rate;}}
 if(first<0||!timing.words?.length)throw Error('voice-activity-missing');
 const a=timing.words[0].start,b=timing.words.at(-1).end;
 const adjust=Math.abs(first-a)>.3||b>samples.length/rate+.12;
 const scale=adjust?(last-first)/(b-a):1,shift=adjust?first-a*scale:0;
 if(scale<.7||scale>1.3||Math.abs(shift)>2)throw Error('voice-alignment-drift');
 const trim=Math.max(0,Math.min(first-.10,1.5)),map=t=>Math.max(0,t*scale+shift-trim),words=timing.words.map(w=>({...w,start:map(w.start),end:map(w.end)}));
 return{trim,scale,shift,timing:{...timing,words,cues:timing.cues.map(c=>({...c,start:map(c.start),end:map(c.end),words:c.words.map(w=>({...w,start:map(w.start),end:map(w.end)}))})),beatStarts:timing.beatStarts.map((t,i)=>i?map(t):0),speechEnd:map(b)}};
}
// Decode actual generated footage; speech is one continuous, cached recording.
export async function encodeMotionVideo(payload){
 const M=globalThis.Mediabunny,canvas=document.createElement('canvas');canvas.width=1080;canvas.height=1920;
 const background=document.createElement('canvas');background.width=108;background.height=192;const bg=background.getContext('2d',{alpha:false});
 document.body.style.margin='0';document.body.appendChild(canvas);const ctx=canvas.getContext('2d',{alpha:false});
 const logo=await new Promise((resolve,reject)=>{const i=new Image();i.onload=()=>resolve(i);i.onerror=reject;i.src=payload.logo;});
 const decode=s=>Uint8Array.from(atob(s),c=>c.charCodeAt(0));
 const target=new M.BufferTarget(),output=new M.Output({format:new M.Mp4OutputFormat({fastStart:'in-memory'}),target});
 const source=new M.CanvasSource(canvas,{codec:'avc',quality:new M.Quality({bitrate:1800000}),latencyMode:'realtime',keyFrameInterval:2});
 const spoken=payload.spoken;let audioContext,audioSource,audioBuffer,calibration;
 if(spoken){
  if(!await M.canEncodeAudio('aac'))globalThis.MediabunnyAacEncoder.registerAacEncoder();
  audioContext=new AudioContext({sampleRate:48000});const raw=await audioContext.decodeAudioData(decode(spoken.audio).buffer);
  if(raw.duration<4||raw.duration>17.5||Math.abs(raw.duration-spoken.timing.speechEnd)>1.1)throw Error('motion-voice-duration');
  // Small head/tail room and conservative peak normalization; no speech cuts.
  calibration=globalThis.calibrateSpeech(raw.getChannelData(0),48000,spoken.timing);spoken.timing=calibration.timing;
  audioBuffer=audioContext.createBuffer(1,Math.ceil((raw.duration-calibration.trim+.4)*48000),48000);
  const channel=audioBuffer.getChannelData(0),original=raw.getChannelData(0);let peak=0,sum=0;
  for(const s of original){peak=Math.max(peak,Math.abs(s));sum+=s*s;}
  const rms=Math.sqrt(sum/original.length);if(rms<.001)throw Error('motion-voice-silent');
  const gain=Math.min(3,.87/Math.max(peak,.01),.14/rms),cut=Math.round(calibration.trim*48000);for(let k=cut;k<original.length;k++)channel[k-cut+5760]=original[k]*gain;
  audioSource=new M.AudioBufferSource({codec:'aac',quality:new M.Quality({bitrate:96000})});output.addAudioTrack(audioSource);
 }
 output.addVideoTrack(source,{frameRate:30});output.setMetadataTags({title:payload.plan.title,artist:'WaCapital',comment:'Escenas ilustrativas generadas con IA.'+(spoken?' Guion y voz sintética.':' Sin narración.')+' Fuente: '+payload.plan.source.url});
 const wrap=(text,maxWidth,font,maxLines)=>{ctx.font=font;const lines=[];let line='';for(const word of String(text).split(/\s+/)){const next=line?line+' '+word:word;if(ctx.measureText(next).width>maxWidth&&line){lines.push(line);line=word;}else line=next;}if(line)lines.push(line);return lines.length<=maxLines?lines:null;};
 let offset=0,originalFrames=0;const total=spoken?Math.ceil(audioBuffer.duration*30)/30:0;
 const captions=(time)=>{
  const t=time-.12,cues=spoken.timing.cues;
  const cue=cues.find((c,i)=>t>=c.start-.04&&t<Math.min(cues[i+1]?.start??c.end+.16,c.end+.18));if(!cue)return;
  ctx.font='bold 68px Arial';const lines=[[]];let width=0;
  for(const w of cue.words){const length=ctx.measureText(w.text).width;if(width+length>798&&lines.at(-1).length){lines.push([]);width=0;}lines.at(-1).push(w);width+=length+18;}
  if(lines.length>2)throw Error('motion-caption-overflow');
  lines.forEach((line,l)=>{const widths=line.map(w=>ctx.measureText(w.text).width),sum=widths.reduce((a,b)=>a+b,0)+18*(line.length-1),y=1370+l*82;let x=64+(820-sum)/2;
   ctx.fillStyle='#050a13e8';ctx.fillRect(x-18,y-67,sum+36,87);
   line.forEach((w,k)=>{ctx.fillStyle=t>=w.start-.04&&t<w.end+.06?'#70dfff':'#ffffff';ctx.fillText(w.text,x,y);x+=widths[k]+18;});
  });
 };
 await output.start();
 const audioTask=audioSource?(async()=>{await audioSource.add(audioBuffer);audioSource.close();})():Promise.resolve();audioTask.catch(()=>{});
 try{
 for(let i=0;i<payload.clips.length;i++){
  const input=new M.Input({source:new M.BlobSource(new Blob([decode(payload.clips[i])],{type:'video/mp4'})),formats:M.ALL_FORMATS});
  try{
   const track=await input.getPrimaryVideoTrack(),duration=await input.computeDuration();
   if(!track||duration<2||duration>6)throw Error('motion-clip-duration');
   const scene=payload.plan.scenes[i],end=spoken?(i===payload.clips.length-1?total:Math.round((spoken.timing.beatStarts[i+1]+.12)*30)/30):offset+Math.floor(duration*30)/30;
   const sceneDuration=end-offset;if(spoken&&(sceneDuration<2.2||sceneDuration>6.3))throw Error('motion-voice-pace');
   const count=Math.round(sceneDuration*30),sink=new M.CanvasSink(track,{poolSize:1});let lastStamp=-1;
   const timestamps=Array.from({length:count},(_,frame)=>spoken?frame/count*duration:frame/30);
   let n=0;
   for await(const frame of sink.canvasesAtTimestamps(timestamps)){
    if(!frame)throw Error('motion-missing-frame');
    if(frame.timestamp!==lastStamp){originalFrames++;lastStamp=frame.timestamp;}
    const shot=frame.canvas,w=shot.width,h=shot.height;
    // The moving background fills 9:16; preserve the whole subject of square
    // reference clips instead of cropping away hands or the principal object.
    ctx.fillStyle='#070c14';ctx.fillRect(0,0,1080,1920);
    const cover=Math.max(108/w,192/h);bg.filter='blur(4px) brightness(.45)';bg.drawImage(shot,(108-w*cover)/2,(192-h*cover)/2,w*cover,h*cover);ctx.drawImage(background,0,0,1080,1920);
    const scale=spoken?Math.max(1080/w,1360/h):Math.min(1080/w,1920/h),vw=w*scale,vh=h*scale;
    ctx.drawImage(shot,spoken?(1080-vw)*.57:(1080-vw)/2,spoken?220+(1360-vh)/2:(1920-vh)/2,vw,vh);
    const top=ctx.createLinearGradient(0,0,0,540);top.addColorStop(0,'#050a13ed');top.addColorStop(1,'#050a1300');ctx.fillStyle=top;ctx.fillRect(0,0,1080,540);
    const bottom=ctx.createLinearGradient(0,1240,0,1760);bottom.addColorStop(0,'#050a1300');bottom.addColorStop(.6,'#050a13dc');bottom.addColorStop(1,'#050a13fa');ctx.fillStyle=bottom;ctx.fillRect(0,1240,1080,680);
    ctx.drawImage(logo,60,112,88,88);ctx.fillStyle='#ffffff';ctx.font='bold 24px Arial';ctx.fillText('WA CAPITAL',174,166);
    ctx.font='20px Arial';ctx.fillStyle='#bceaff';ctx.fillText('ESCENAS CON IA',64,238);
    const headline=spoken?.script.beats[i].headline||scene.title;
    let size=spoken?80:76,lines;while(!(lines=wrap(headline,830,'bold '+size+'px Arial',spoken?2:3))&&size>48)size-=2;
    if(!lines)throw Error('motion-title-overflow');ctx.fillStyle='#ffffff';ctx.font='bold '+size+'px Arial';lines.forEach((line,j)=>ctx.fillText(line,60,334+j*(size+7)));
    if(spoken){captions(offset+n/30);ctx.fillStyle='#ffffff35';ctx.fillRect(64,1545,820,4);ctx.fillStyle='#70dfff';ctx.fillRect(64,1545,820*(offset+n/30)/total,4);}
    else{
    const detail=scene.detail||'';let detailSize=45,details;
    while(!(details=wrap(detail,820,'bold '+detailSize+'px Arial',3))&&detailSize>34)detailSize--;
    if(!details)throw Error('motion-detail-overflow');
    ctx.fillStyle='#f5f8ff';ctx.font='bold '+detailSize+'px Arial';details.forEach((line,j)=>ctx.fillText(line,64,1434+j*(detailSize+10)));
    ctx.fillStyle='#70dfff';ctx.fillRect(64,1370,56,5);
    }
    ctx.font='23px Arial';ctx.fillStyle='#d0dce7';ctx.fillText(payload.plan.source.name+' · '+payload.plan.source.publishedAt.slice(0,10),64,1645);
    ctx.font='20px Arial';ctx.fillText(spoken?'Voz y escenas con IA · Ilustración de la noticia':'Ilustración con IA · No es una grabación del suceso',64,1683);
    await source.add(offset+n/30,1/30);n++;
   }
   offset+=count/30;
  }finally{input.dispose();}
 }
 source.close();await audioTask;await output.finalize();
 if(offset<4||offset>18||originalFrames<30)throw Error('motion-insufficient-footage');
 const blob=new Blob([target.buffer],{type:'video/mp4'});if(blob.size>8500000)throw Error('motion-video-size');
 const base64=await new Promise(resolve=>{const r=new FileReader();r.onload=()=>resolve(r.result.split(',')[1]);r.readAsDataURL(blob);});
 return{base64,duration:offset,width:1080,height:1920,fps:30,codec:'h264',audioCodec:spoken?'aac':null,originalFrames,speechTiming:calibration?{trim:calibration.trim,scale:calibration.scale,shift:calibration.shift}:undefined};
 }finally{if(audioContext)await audioContext.close();}
}
export async function renderMotionVideo(env,plan,clips,spoken){
 if(plan.edit==='creator-v1')return(await import('./creator-render.js')).renderCreatorVideo(env,plan,clips,spoken);
 const browser=await openRenderBrowser(env,{keep_alive:120000});
 try{
  const page=await browser.newPage({viewport:{width:1080,height:1920},deviceScaleFactor:1}),origin='https://wacapital-render.invalid/';
  await page.route('**/*',route=>{const url=route.request().url();if(url===origin)return route.fulfill({contentType:'text/html',body:'<!doctype html><html><head><meta charset="utf-8"></head><body></body></html>'});return VIDEO_LIBRARIES.includes(url)||url==='about:blank'||url.startsWith('data:')||url.startsWith('blob:')?route.continue():route.abort();});
  await page.goto(origin,{waitUntil:'load',timeout:15000});await page.evaluate(async url=>{globalThis.Mediabunny=await import(url)},VIDEO_LIBRARIES[0]);
  if(spoken){await page.addScriptTag({url:VIDEO_LIBRARIES[1]});await page.addScriptTag({content:'globalThis.__name=(fn)=>fn;globalThis.calibrateSpeech='+calibrateSpeech.toString()});}
  const result=await page.evaluate(encodeMotionVideo,{plan,clips:clips.map(bytes=>Buffer.from(bytes).toString('base64')),logo:waCapitalLogo,spoken});
  return{...result,bytes:new Uint8Array(Buffer.from(result.base64,'base64')),base64:undefined};
 }finally{await browser.close().catch(()=>{});}
}
