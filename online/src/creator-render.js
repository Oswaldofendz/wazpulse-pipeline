import{openRenderBrowser}from'./render-browser.js';
import{Buffer}from'node:buffer';
import{waCapitalLogo}from'../assets/brand-logo-transparent.js';
import{VIDEO_LIBRARIES}from'./video-render.js';
import{calibrateSpeech}from'./motion-render.js';
import{drawLayeredNewsFrame}from'./layered-video.js';
import{drawNewsReelFrame}from'./reel-frame.js';
import{tightenSpeech}from'./speech-edit.js';

export function creatorTimeline(native,total,beats){
 if(!Array.isArray(native)||native.length<3||native.some(n=>!Number.isFinite(n)||n<2||n>6))throw Error('creator-native-duration');
 const sum=native.reduce((a,b)=>a+b,0);if(sum/total<.78||sum/total>1.35)throw Error('creator-footage-coverage');
 const result=[];let start=0,prefix=0;
 for(let i=0;i<native.length;i++){
  prefix+=native[i];const rest=native.slice(i+1).reduce((a,b)=>a+b,0),min=Math.max(start+native[i]/1.35,total-rest/.78),max=Math.min(start+native[i]/.78,total-rest/1.35);
  if(min>max+.035)throw Error('creator-footage-coverage');
  const target=.35*((beats[i+1]??total)+.08)+.65*total*prefix/sum,end=i===native.length-1?total:Math.round(Math.max(min,Math.min(max,target))*30)/30;
  result.push({start,end,speed:native[i]/(end-start)});start=end;
 }
 return result;
}

export function semanticReelTimeline(native,total,beats,lead=.08){
 if(!Array.isArray(native)||native.length!==beats.length||native.some(n=>!Number.isFinite(n)||n<2||n>6)||!Number.isFinite(total))throw Error('reel-footage');
 return native.map((length,i)=>{
  const start=i?Math.round((beats[i]+lead)*30)/30:0,end=i===native.length-1?total:Math.round((beats[i+1]+lead)*30)/30,seconds=end-start,sourceEnd=Math.min(length,seconds*1.08);
  if(seconds<1.6||sourceEnd/seconds<.78)throw Error('reel-shot-pace');
  return{start,end,sourceEnd,speed:sourceEnd/seconds};
 });
}

// Runs in the isolated rendering page. All imagery comes from real generated
// video frames; inserts reframe moving footage rather than animate photographs.
export async function encodeCreatorVideo(payload){
 const M=globalThis.Mediabunny,decode=s=>Uint8Array.from(atob(s),c=>c.charCodeAt(0));
 if(!await M.canEncodeAudio('aac'))globalThis.MediabunnyAacEncoder.registerAacEncoder();
 const ac=new AudioContext({sampleRate:48000}),raw=await ac.decodeAudioData(decode(payload.spoken.audio).buffer),plan=payload.plan,layered=plan.presentation==='layered-news-v1',reel=plan.presentation==='full-frame-news-v2';
 if(raw.duration<plan.minSeconds-1||raw.duration>plan.maxSeconds)throw Error('creator-voice-duration');
 const calibrated=globalThis.calibrateSpeech(raw.getChannelData(0),48000,payload.spoken.timing),cut=Math.round(calibrated.trim*48000),polished=reel?globalThis.tightenSpeech(raw.getChannelData(0).subarray(cut),48000,calibrated.timing):{samples:raw.getChannelData(0).subarray(cut),timing:calibrated.timing,removedSeconds:0},timing=polished.timing,lead=.08;
 const duration=Math.ceil((polished.samples.length/48000+lead+.22)*30)/30;
 if(duration<plan.minSeconds||duration>plan.maxSeconds)throw Error('creator-duration');
 const mixed=ac.createBuffer(1,Math.ceil(duration*48000),48000),samples=mixed.getChannelData(0),input=polished.samples;
 let peak=0,sum=0;for(const s of input){peak=Math.max(peak,Math.abs(s));sum+=s*s;}const rms=Math.sqrt(sum/input.length);if(rms<.001)throw Error('creator-silent-voice');
 const gain=Math.min(3,.82/peak,.15/rms);for(let i=0;i<input.length;i++)samples[i+Math.round(lead*48000)]=input[i]*gain;
 // An original, very quiet tonal bed. No downloaded songs or fabricated event
 // audio; speech remains at least ~24 dB above it and is never time stretched.
 if(!reel)for(let i=0;i<samples.length;i++){const t=i/48000,envelope=Math.min(1,t/.3,(duration-t)/.35),chord=Math.floor(t/6)%2,fade=.5-.5*Math.cos(2*Math.PI*(t%6)/6);const bed=(Math.sin(2*Math.PI*(chord?123.47:110)*t)+.4*Math.sin(2*Math.PI*(chord?185:164.81)*t))*.0025*fade;samples[i]+=bed*Math.max(0,envelope);}
 const canvas=document.createElement('canvas');canvas.width=1080;canvas.height=1920;document.body.style.margin='0';document.body.appendChild(canvas);const ctx=canvas.getContext('2d',{alpha:false});
 const logo=await new Promise((r,j)=>{const img=new Image();img.onload=()=>r(img);img.onerror=j;img.src=payload.logo;});
 const target=new M.BufferTarget(),out=new M.Output({format:new M.Mp4OutputFormat({fastStart:'in-memory'}),target}),video=new M.CanvasSource(canvas,{codec:'avc',quality:new M.Quality({bitrate:1800000}),latencyMode:'realtime',keyFrameInterval:2}),audio=new M.AudioBufferSource({codec:'aac',quality:new M.Quality({bitrate:96000})});
 out.addVideoTrack(video,{frameRate:30});out.addAudioTrack(audio);out.setMetadataTags({title:plan.title,artist:'WaCapital',comment:'Guion de noticia y escenas ilustrativas con IA; voz sintética original. Fuente: '+plan.source.url});
 const wrap=(text,size,maxWidth)=>{ctx.font='bold '+size+'px Arial';const lines=[];let line='';for(const word of text.split(/\s+/)){const next=line?line+' '+word:word;if(ctx.measureText(next).width>maxWidth&&line){lines.push(line);line=word;}else line=next;}if(line)lines.push(line);return lines;};
 const title=(text,y,size=64)=>{let lines=wrap(text,size,812);while(lines.length>2&&size>42){size-=2;lines=wrap(text,size,812);}if(lines.length>2)throw Error('creator-title-overflow');ctx.font='bold '+size+'px Arial';ctx.lineJoin='round';ctx.lineWidth=7;ctx.strokeStyle='#07101de8';ctx.fillStyle='#ffffff';for(let i=0;i<lines.length;i++){ctx.strokeText(lines[i],58,y+i*(size+8));ctx.fillText(lines[i],58,y+i*(size+8));}};
 const captions=time=>{const t=time-lead,cues=timing.cues,c=cues.find((x,i)=>t>=x.start-.035&&t<Math.min(cues[i+1]?.start??x.end+.15,x.end+.18));if(!c)return;
  ctx.font='bold '+(reel?62:70)+'px Arial';const lines=[[]];let length=0;
  for(const w of c.words){const width=ctx.measureText(w.text).width;if(length+width>790&&lines.at(-1).length){lines.push([]);length=0;}lines.at(-1).push(w);length+=width+16;}
  if(lines.length>2)throw Error('creator-caption-overflow');
  const dependent=/^(?:el|la|los|las|de|del|a|al|que|su|sus|por|para|con|y|o)$/i;if(lines.length===2&&lines[0].length>1&&dependent.test(lines[0].at(-1).text))lines[1].unshift(lines[0].pop());
  lines.forEach((line,l)=>{const widths=line.map(w=>ctx.measureText(w.text).width),width=widths.reduce((a,b)=>a+b,0)+16*(line.length-1);if(width>830)throw Error('creator-caption-width');let x=62+(816-width)/2;const y=(layered?300:reel?1360:1350)+l*(reel?74:82)+5*(1-Math.min(1,(t-c.start+.035)/.09));
   if(!layered){ctx.fillStyle='#07101d99';ctx.fillRect(x-14,y-66,width+28,86);}ctx.lineWidth=layered?7:4;ctx.strokeStyle='#00000090';ctx.lineJoin='round';line.forEach((w,k)=>{ctx.fillStyle=layered?(/ca[eé]|ca[ií]da|baja|desplom|m[ií]nimos|p[eé]rdid/i.test(w.text)?'#ff6568':/\d|%/.test(w.text)?'#ffe1a0':'#ffffff'):(t>=w.start-.035&&t<w.end+.045?'#ffe270':'#ffffff');ctx.strokeText(w.text,x,y);ctx.fillText(w.text,x,y);x+=widths[k]+16;});});};
 const lengths=[];for(const bytes of payload.clips){const media=new M.Input({source:new M.BlobSource(new Blob([decode(bytes)],{type:'video/mp4'})),formats:M.ALL_FORMATS});try{lengths.push(await media.computeDuration());}finally{media.dispose();}}
 const schedule=reel?globalThis.semanticReelTimeline(lengths,duration,timing.beatStarts,lead):globalThis.creatorTimeline(lengths,duration,timing.beatStarts);
 let offset=0,originalFrames=0,shots=0;
 await out.start();const audioTask=(async()=>{await audio.add(mixed);audio.close();})();audioTask.catch(()=>{});
 try{
  for(let i=0;i<payload.clips.length;i++){
   const media=new M.Input({source:new M.BlobSource(new Blob([decode(payload.clips[i])],{type:'video/mp4'})),formats:M.ALL_FORMATS});
   try{const track=await media.getPrimaryVideoTrack(),native=schedule[i].sourceEnd||lengths[i],end=schedule[i].end,seconds=end-offset;
    if(!track||seconds<1.8||native/seconds<.77||native/seconds>1.37)throw Error('creator-shot-pace');
    const frames=Math.round(seconds*30),sink=new M.CanvasSink(track,{poolSize:1}),timestamps=Array.from({length:frames},(_,n)=>n/frames*native);let n=0,last=-1;shots++;
    for await(const frame of sink.canvasesAtTimestamps(timestamps)){
     if(!frame)throw Error('creator-missing-frame');if(frame.timestamp!==last){originalFrames++;last=frame.timestamp;}const time=offset+n/30,p=n/frames,shot=frame.canvas,w=shot.width,h=shot.height;
     const insert=seconds>4.2&&p>.51,zoom=insert?1.09:1,crop=plan.scenes[i].sourceCrop||{x:0,y:0,width:1,height:1};
     if([crop.x,crop.y,crop.width,crop.height].some(n=>!Number.isFinite(n)||n<0||n>1)||crop.width<.3||crop.height<.3||crop.x+crop.width>1.001||crop.y+crop.height>1.001)throw Error('creator-source-crop');
     const sw=w*crop.width,sh=h*crop.height,scale=Math.max(1080/sw,1920/sh)*zoom,vw=sw*scale,vh=sh*scale,focal=plan.scenes[i].focalX??.55;
     if(reel)globalThis.drawNewsReelFrame(ctx,shot,{crop,focalX:focal,zoom:1});else if(layered)globalThis.drawLayeredNewsFrame(ctx,shot,{crop,focalX:focal,time:n/30,index:i,zoom});else ctx.drawImage(shot,w*crop.x,h*crop.y,sw,sh,(1080-vw)*focal,(1920-vh)*.5,vw,vh);
     const top=ctx.createLinearGradient(0,0,0,470);top.addColorStop(0,'#06101cd4');top.addColorStop(1,'#06101c00');ctx.fillStyle=top;ctx.fillRect(0,0,1080,470);
     const bottom=ctx.createLinearGradient(0,1190,0,1840);bottom.addColorStop(0,'#06101c00');bottom.addColorStop(1,'#06101c95');ctx.fillStyle=bottom;ctx.fillRect(0,1190,1080,730);
     const resource=plan.resourceCredits?.find(c=>c.key===plan.scenes[i].resourceKey);
     ctx.drawImage(logo,48,78,64,64);ctx.fillStyle='#ffffff';ctx.font='bold 22px Arial';ctx.fillText('WA CAPITAL',128,119);ctx.font='18px Arial';ctx.fillStyle='#f1f4fa';ctx.fillText(resource?'VOZ IA · METRAJE DE RECURSO':'ESCENAS Y VOZ CON IA',resource?595:655,116);
     const beat=Math.max(0,timing.beatStarts.findLastIndex(t=>time>=t+lead)),local=time-(timing.beatStarts[beat]+lead);if(layered)title(payload.spoken.script.beats[beat].headline,1530,48);else if(time<2.2)title(payload.spoken.script.beats[0].headline||plan.title,280,76);else if(beat>0&&local<1.25)title(payload.spoken.script.beats[beat].headline,reel?240:285,reel?42:54);
     captions(time);
     if(reel||layered||i===payload.clips.length-1){ctx.font='21px Arial';ctx.fillStyle='#eef5ff';ctx.fillText('Fuente: '+plan.source.name+' · '+plan.source.publishedAt.slice(0,10),58,layered?1630:resource?1515:1550);}
     if(resource){ctx.font='17px Arial';ctx.fillStyle='#eef5ff';ctx.fillText(resource.author+' · '+resource.archiveLabel+' · '+resource.license,58,1545,810);if(resource.license!=='Pexels')ctx.fillText('youtu.be/LAA0-vjTaNY · creativecommons.org/licenses/by/3.0',58,1571,810);}
     await video.add(time,1/30);n++;
    }
    if(seconds>4.2&&!reel)shots++;offset=end;
   }finally{media.dispose();}
  }
  video.close();await audioTask;await out.finalize();if(originalFrames<100||Math.abs(offset-duration)>.05)throw Error('creator-footage');const blob=new Blob([target.buffer],{type:'video/mp4'});if(blob.size>8500000)throw Error('creator-file-size');
  const base64=await new Promise(r=>{const f=new FileReader();f.onload=()=>r(f.result.split(',')[1]);f.readAsDataURL(blob);});return{base64,duration,width:1080,height:1920,fps:30,codec:'h264',audioCodec:'aac',originalFrames,shots,speechTiming:{trim:calibrated.trim,scale:calibrated.scale,shift:calibrated.shift,removedSilence:polished.removedSeconds}};
 }finally{await ac.close();}
}
export async function renderCreatorVideo(env,plan,clips,spoken){
 if(plan.presentation==='editorial-story-reel-v1')return(await import('./story-reel-render.js')).renderStoryReel(env,plan,clips,spoken);
 const browser=await openRenderBrowser(env,{keep_alive:120000});
 try{const page=await browser.newPage({viewport:{width:1080,height:1920},deviceScaleFactor:1}),origin='https://wacapital-render.invalid/';
  await page.route('**/*',route=>{const u=route.request().url();if(u===origin)return route.fulfill({contentType:'text/html',body:'<!doctype html><html><head><meta charset="utf-8"></head><body></body></html>'});return VIDEO_LIBRARIES.includes(u)||u==='about:blank'||u.startsWith('data:')||u.startsWith('blob:')?route.continue():route.abort();});
  await page.goto(origin);await page.evaluate(async u=>{globalThis.Mediabunny=await import(u)},VIDEO_LIBRARIES[0]);await page.addScriptTag({url:VIDEO_LIBRARIES[1]});await page.addScriptTag({content:'globalThis.__name=(fn)=>fn;globalThis.calibrateSpeech='+calibrateSpeech.toString()+';globalThis.creatorTimeline='+creatorTimeline.toString()+';globalThis.drawLayeredNewsFrame='+drawLayeredNewsFrame.toString()});
  await page.addScriptTag({content:'globalThis.tightenSpeech='+tightenSpeech.toString()+';globalThis.drawNewsReelFrame='+drawNewsReelFrame.toString()+';globalThis.semanticReelTimeline='+semanticReelTimeline.toString()});
  const result=await page.evaluate(encodeCreatorVideo,{plan,spoken,clips:clips.map(c=>Buffer.from(c).toString('base64')),logo:waCapitalLogo});return{...result,bytes:new Uint8Array(Buffer.from(result.base64,'base64')),base64:undefined};
 }finally{await browser.close().catch(()=>{});}
}
