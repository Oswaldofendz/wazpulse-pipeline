import {Buffer} from 'node:buffer';
import {waCapitalLogo} from '../assets/brand-logo-transparent.js';
export const VIDEO_LIBRARIES=[
  'https://cdn.jsdelivr.net/npm/mediabunny@1.66.5/dist/bundles/mediabunny.min.mjs',
  'https://cdn.jsdelivr.net/npm/@mediabunny/aac-encoder@1.66.5/dist/bundles/mediabunny-aac-encoder.js'
];
// This function runs only in the project's isolated rendering browser.
export async function encodeNewsVideo(payload){
  const M=globalThis.Mediabunny;
  if(!await M.canEncodeAudio('aac'))globalThis.MediabunnyAacEncoder.registerAacEncoder();
  const canvas=document.createElement('canvas');canvas.width=1080;canvas.height=1920;
  document.body.style.margin='0';document.body.appendChild(canvas);
  const ctx=canvas.getContext('2d',{alpha:false}),audioContext=new AudioContext({sampleRate:48000});
  const decode=encoded=>Uint8Array.from(atob(encoded),c=>c.charCodeAt(0));
  const image=src=>new Promise((resolve,reject)=>{const img=new Image();img.onload=()=>resolve(img);img.onerror=reject;img.src=src;});
  const logo=await image(payload.logo),images=await Promise.all(payload.images.map(src=>image('data:image/jpeg;base64,'+src)));
  const buffers=await Promise.all(payload.audio.map(src=>audioContext.decodeAudioData(decode(src).buffer)));
  let duration=0;const scenes=payload.plan.scenes.map((scene,i)=>{const start=duration;duration+=buffers[i].duration;return {...scene,start,end:duration,duration:buffers[i].duration};});
  if(duration<5||duration>payload.plan.maxSeconds)throw Error('video-duration:'+duration);
  const totalFrames=Math.ceil(duration*30),target=new M.BufferTarget();
  const output=new M.Output({format:new M.Mp4OutputFormat({fastStart:'in-memory'}),target});
  const video=new M.CanvasSource(canvas,{codec:'avc',quality:new M.Quality({bitrate:1400000}),latencyMode:'realtime',keyFrameInterval:2});
  const audio=new M.AudioBufferSource({codec:'aac',quality:new M.Quality({bitrate:96000})});
  output.addVideoTrack(video,{frameRate:30});output.addAudioTrack(audio);
  output.setMetadataTags({title:payload.plan.title,artist:'WaCapital',comment:'Voz e imágenes generadas con IA. Fuente: '+payload.plan.source.url});
  const wrap=(text,width,font,maxLines=3)=>{
    ctx.font=font;let lines=[],line='';for(const word of text.split(/\s+/)){const next=line?line+' '+word:word;if(ctx.measureText(next).width>width&&line){lines.push(line);line=word;}else line=next;}if(line)lines.push(line);return lines.length>maxLines?null:lines;
  };
  function subtitle(text,t){
    const words=text.split(/\s+/),chunks=[];let chunk='';
    for(const word of words){if((chunk+' '+word).trim().length>38&&chunk){chunks.push(chunk);chunk=word;}else chunk=chunk?chunk+' '+word:word;}if(chunk)chunks.push(chunk);
    const total=chunks.reduce((sum,c)=>sum+c.length,0),threshold=t*total;let passed=0;
    return chunks.find(c=>(passed+=c.length)>=threshold)||chunks.at(-1);
  }
  function draw(time){
    const selected=Math.min(scenes.length-1,scenes.findIndex(scene=>time<scene.end));
    const scene=scenes[selected<0?scenes.length-1:selected],img=images[scene.index],p=Math.max(0,Math.min(1,(time-scene.start)/scene.duration));
    ctx.fillStyle='#07101d';ctx.fillRect(0,0,1080,1920);
    const width=1120+65*p,height=width*img.height/img.width;
    ctx.drawImage(img,(1080-width)/2+(selected%2?20*p:-20*p),310+(1080-height)/2,width,height);
    const top=ctx.createLinearGradient(0,0,0,650);top.addColorStop(0,'#07101d');top.addColorStop(.55,'#07101df0');top.addColorStop(1,'#07101d00');ctx.fillStyle=top;ctx.fillRect(0,0,1080,650);
    const bottom=ctx.createLinearGradient(0,1030,0,1600);bottom.addColorStop(0,'#07101d00');bottom.addColorStop(.6,'#07101de8');bottom.addColorStop(1,'#07101d');ctx.fillStyle=bottom;ctx.fillRect(0,1030,1080,890);
    ctx.drawImage(logo,62,115,100,100);ctx.fillStyle='#70dfff';ctx.font='bold 28px Arial';ctx.fillText('WA CAPITAL',186,170);
    ctx.font='bold 19px Arial';ctx.fillStyle='#c6d5e5';ctx.fillText('LA NOTICIA'+'  '+(selected+1)+'/'+scenes.length,64,258);
    let font=78,lines;while(!(lines=wrap(scene.title,836,'bold '+font+'px Arial',3))&&font>50)font-=2;
    if(!lines)throw Error('video-title-overflow');ctx.fillStyle='white';lines.forEach((line,i)=>ctx.fillText(line,64,340+i*(font+4)));
    const phrase=subtitle(scene.text,p),captionLines=wrap(phrase,800,'bold 66px Arial',2);
    if(!captionLines)throw Error('video-subtitle-overflow');
    const y=1260;ctx.fillStyle='#07101deb';ctx.fillRect(44,y-62,842,captionLines.length*78+30);
    ctx.font='bold 66px Arial';ctx.fillStyle='#ffffff';captionLines.forEach((line,i)=>ctx.fillText(line,64,y+i*78));
    ctx.fillStyle='#ffffff26';ctx.fillRect(64,1518,836,5);ctx.fillStyle='#70dfff';ctx.fillRect(64,1518,836*time/duration,5);
    ctx.font='24px Arial';ctx.fillStyle='#bdd0df';ctx.fillText(payload.plan.source.name+' · '+payload.plan.source.publishedAt.slice(0,10),64,1592);
    ctx.font='21px Arial';ctx.fillText('Voz e imágenes generadas con IA',64,1630);
  }
  await output.start();
  // Close finished tracks early so interleaving cannot retain all audio frames.
  const audioTask=(async()=>{for(const buffer of buffers)await audio.add(buffer);audio.close();})();
  try{
    for(let frame=0;frame<totalFrames;frame++){draw(frame/30);await video.add(frame/30,1/30);}
    video.close();await audioTask;await output.finalize();
    const blob=new Blob([target.buffer],{type:'video/mp4'});
    if(blob.size>8500000)throw Error('video-size');
    const encoded=await new Promise(resolve=>{const reader=new FileReader();reader.onload=()=>resolve(reader.result.split(',')[1]);reader.readAsDataURL(blob);});
    return {base64:encoded,duration,width:1080,height:1920,fps:30,codec:'h264',audioCodec:'aac',bytes:blob.size};
  }finally{await audioContext.close();}
}
export async function renderNewsVideo(env,plan,images,audio){
  const {launch}=await import('@cloudflare/playwright');
  const browser=await launch(env.BROWSER,{keep_alive:10000});
  try{
    const page=await browser.newPage({viewport:{width:1080,height:1920},deviceScaleFactor:1});
    const origin='https://wacapital-render.invalid/';
    await page.route('**/*',route=>{
      const url=route.request().url();
      if(url===origin)return route.fulfill({contentType:'text/html',body:'<!doctype html><html><head><meta charset="utf-8"></head><body></body></html>'});
      return VIDEO_LIBRARIES.includes(url)||url==='about:blank'||url.startsWith('data:')||url.startsWith('blob:')?route.continue():route.abort();
    });
    await page.goto(origin,{waitUntil:'load',timeout:15000});
    await page.evaluate(async url=>{globalThis.Mediabunny=await import(url);},VIDEO_LIBRARIES[0]);
    await page.addScriptTag({url:VIDEO_LIBRARIES[1]});
    const result=await page.evaluate(encodeNewsVideo,{plan,images,audio,logo:waCapitalLogo});
    return {...result,bytes:new Uint8Array(Buffer.from(result.base64,'base64')),base64:undefined};
  }finally{await browser.close();}
}
