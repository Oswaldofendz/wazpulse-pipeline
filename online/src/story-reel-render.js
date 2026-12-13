import{openRenderBrowser}from'./render-browser.js';
import{polishNewsAudio}from'./audio-polish.js';
import{energizeSpeech}from'./voice-delivery.js';
import{readRenderedVideo,stageSourceClips}from'./video-render-transfer.js';
import{drawDynamicReelFrame}from'./dynamic-reel-frame.js';
import{Buffer}from'node:buffer';import{VIDEO_LIBRARIES}from'./video-render.js';import{calibrateSpeech}from'./motion-render.js';import{tightenSpeech}from'./speech-edit.js';import{drawStoryReelFrame}from'./story-reel-frame.js';import{storyReelAssets,storyReelMoment}from'./reel-art.js';import{waCapitalLogo}from'../assets/brand-logo-transparent.js';

export function storyReelTimeline(total,beatStarts,clipLengths,visualPace,graphicPositions=[],shotLimit=6){
 if(!Number.isFinite(total)||total<10||total>55||beatStarts.length!==clipLengths.length||beatStarts.length<3||beatStarts.some((v,i)=>!Number.isFinite(v)||v<0||i&&v<=beatStarts[i-1]))throw Error('story-reel-timing');
 if(visualPace&&!['news-visual-v2','news-visual-v3','news-visual-v4'].includes(visualPace))throw Error('story-reel-visual-pace');
 const dynamic=['news-visual-v2','news-visual-v3'].includes(visualPace),clean=['news-visual-v3','news-visual-v4'].includes(visualPace);
 return beatStarts.map((start,i)=>{const a=i?Math.round((start+.08)*30)/30:0,b=i===beatStarts.length-1?total:Math.round((beatStarts[i+1]+.08)*30)/30,native=clipLengths[i];if(!Number.isFinite(native)||(!graphicPositions.includes(i)&&native<2)||native>6||b-a<1.5||b-a>18)throw Error('story-reel-scene-duration');const footageStart=clean?(i===0?.18:.05):dynamic?(i===0?.35:.1):(i===0?.8:.32);return{start:a,end:b,footageStart,footageSeconds:Math.max(0,Math.min(visualPace==='news-visual-v4'?Math.min(shotLimit,native):native,(b-a-footageStart)*(clean?.94:dynamic?.8:.48)))};});
}
// The footage plays once at its actual speed. Remaining scene time is a newly
// drawn animated illustration, never a frozen/reversed/repeated source clip.
export async function encodeStoryReel(payload){
 const M=globalThis.Mediabunny,decode=s=>Uint8Array.from(atob(s),c=>c.charCodeAt(0)),image=src=>new Promise((r,j)=>{if(!src)return r(null);const i=new Image();i.onload=()=>r(i);i.onerror=j;i.src=src;});
 const sourceClips=payload.clips||globalThis.__waSourceClips;
 if(!Array.isArray(sourceClips)||sourceClips.length!==payload.plan.scenes.length)throw Error('story-reel-clips');
 if(!await M.canEncodeAudio('aac'))globalThis.MediabunnyAacEncoder.registerAacEncoder();
 if(payload.assets.font){const font=new FontFace('WaHeadline','url(data:font/ttf;base64,'+payload.assets.font+')',{weight:'100 900'});await font.load();document.fonts.add(font);}await document.fonts.ready;
 const[hero,secondaryHero,logo]=await Promise.all([image(payload.assets.hero),image(payload.assets.secondaryHero),image(payload.logo)]),ac=new AudioContext({sampleRate:48000});
 try{
  const raw=await ac.decodeAudioData(decode(payload.spoken.audio).buffer),plan=payload.plan;
  if(raw.duration<plan.minSeconds-1||raw.duration>plan.maxSeconds)throw Error('story-reel-voice-duration');
  const calibrated=globalThis.calibrateSpeech(raw.getChannelData(0),48000,payload.spoken.timing),cut=Math.round(calibrated.trim*48000),edited=globalThis.tightenSpeech(raw.getChannelData(0).subarray(cut),48000,calibrated.timing,plan.speechPauses),polished=plan.voiceDelivery?{...edited,...globalThis.energizeSpeech(edited.samples,48000,edited.timing,plan.voiceDelivery)}:edited,timing=polished.timing,lead=.08,duration=Math.ceil((polished.samples.length/48000+lead+.22)*30)/30;
  if(duration<plan.minSeconds||duration>plan.maxSeconds)throw Error('story-reel-duration');
  const mixed=ac.createBuffer(1,Math.ceil(duration*48000),48000),samples=mixed.getChannelData(0);let peak=0,sum=0;for(const x of polished.samples){peak=Math.max(peak,Math.abs(x));sum+=x*x;}const rms=Math.sqrt(sum/polished.samples.length);if(rms<.001)throw Error('story-reel-silent-voice');
  const gain=Math.min(3,.82/peak,.15/rms),audioPolish=plan.audioPolish?globalThis.polishNewsAudio(polished.samples,48000,plan.audioPolish):null,voiceSamples=audioPolish?.samples||polished.samples;for(let i=0;i<voiceSamples.length;i++)samples[i+Math.round(lead*48000)]=voiceSamples[i]*(audioPolish?1:gain);
  const lengths=[];for(const [index,clip]of sourceClips.entries()){if(clip===null&&plan.scenes[index].renderMode==='data-card'){lengths.push(0);continue;}const input=new M.Input({source:new M.BlobSource(new Blob([decode(clip)],{type:'video/mp4'})),formats:M.ALL_FORMATS});try{lengths.push(await input.computeDuration());}finally{input?.dispose();}}
  const schedule=globalThis.storyReelTimeline(duration,timing.beatStarts,lengths,plan.visualPace,plan.scenes.flatMap((s,i)=>s.renderMode==='data-card'?[i]:[]),plan.shortShots?3:6),canvas=document.createElement('canvas');canvas.width=1080;canvas.height=1920;document.body.style.margin='0';document.body.appendChild(canvas);const ctx=canvas.getContext('2d',{alpha:false});
  const base={art:plan.reelArt,hero,secondaryHero,heroKind:payload.assets.kind,theme:payload.assets.theme,source:plan.source,logo,credit:payload.assets.credit,contextBeat:payload.spoken.script.beats[1]};
  let coverShot=null;if(plan.cleanEdit&&!hero){const index=sourceClips.findIndex(c=>c!==null);if(index>=0){const input=new M.Input({source:new M.BlobSource(new Blob([decode(sourceClips[index])],{type:'video/mp4'})),formats:M.ALL_FORMATS});try{const track=await input.getPrimaryVideoTrack(),sink=new M.CanvasSink(track,{poolSize:1}),iterator=sink.canvasesAtTimestamps([.4])[Symbol.asyncIterator](),frame=await iterator.next();if(frame.value){coverShot=document.createElement('canvas');coverShot.width=frame.value.canvas.width;coverShot.height=frame.value.canvas.height;coverShot.getContext('2d').drawImage(frame.value.canvas,0,0);}await iterator.return?.();}finally{input?.dispose();}}}
  globalThis.drawStoryReelFrame(ctx,coverShot,{...base,time:0,local:0,index:0,beat:payload.spoken.script.beats[0],scene:plan.scenes[0],cover:true,poster:true});
  const coverImage=canvas.toDataURL('image/jpeg',.9).split(',')[1],thumb=document.createElement('canvas');thumb.width=180;thumb.height=320;thumb.getContext('2d').drawImage(canvas,0,0,180,320);const thumbnail=thumb.toDataURL('image/jpeg',.88).split(',')[1];
  const target=new M.BufferTarget(),out=new M.Output({format:new M.Mp4OutputFormat({fastStart:'in-memory'}),target}),video=new M.CanvasSource(canvas,{codec:'avc',quality:new M.Quality({bitrate:plan.cleanEdit?Math.min(1800000,Math.floor(7500000*8/duration)-128000):1100000}),latencyMode:'realtime',keyFrameInterval:2}),audio=new M.AudioBufferSource({codec:'aac',quality:new M.Quality({bitrate:96000})});out.addVideoTrack(video,{frameRate:30});out.addAudioTrack(audio);out.setMetadataTags({title:plan.title,artist:'WaCapital',comment:'Gráficos editoriales animados, metraje ilustrativo y voz sintética original. Fuente: '+plan.source.url});await out.start();const audioTask=(async()=>{await audio.add(mixed);audio.close();})();audioTask.catch(()=>{});
  let sourceFrames=0,renderedFrames=0,footageSeconds=0,graphicSeconds=0,graphicRun=0,longestGraphicSeconds=0;const visualRuns=[];
  for(let i=0;i<schedule.length;i++){
   const s=schedule[i],input=sourceClips[i]===null?null:new M.Input({source:new M.BlobSource(new Blob([decode(sourceClips[i])],{type:'video/mp4'})),formats:M.ALL_FORMATS});
   try{const track=input?await input.getPrimaryVideoTrack():null;if(input&&!track)throw Error('story-reel-no-video-track');const sink=track?new M.CanvasSink(track,{poolSize:1}):null,frames=Math.round((s.end-s.start)*30),first=Math.round(s.footageStart*30),count=Math.min(frames-first,Math.floor(s.footageSeconds*30)),times=Array.from({length:Math.max(0,count)},(_,n)=>n/30),iterator=sink?.canvasesAtTimestamps(times)[Symbol.asyncIterator]();let last=-1;
    for(let n=0;n<frames;n++){
     const time=s.start+n/30,local=n/30,cover=i===0&&local<s.footageStart;let shot=null;
     if(n>=first&&n<first+count){const value=await iterator.next();if(!value.value)throw Error('story-reel-missing-frame');shot=value.value.canvas;if(value.value.timestamp!==last){sourceFrames++;last=value.value.timestamp;}}
     if(shot){footageSeconds+=1/30;graphicRun=0;}else{graphicSeconds+=1/30;graphicRun+=1/30;longestGraphicSeconds=Math.max(longestGraphicSeconds,graphicRun);}
     const kind=shot?'footage':'graphic',previous=visualRuns.at(-1);if(previous?.kind===kind&&previous.scene===i)previous.duration+=1/30;else visualRuns.push({kind,scene:i,start:time,duration:1/30});
     const t=time-lead,cue=timing.cues.find((c,k)=>t>=c.start-.035&&t<Math.min(timing.cues[k+1]?.start??c.end+.15,c.end+.18)),resource=shot?plan.resourceCredits?.find(c=>c.key===plan.scenes[i].resourceKey):null;
     globalThis.drawStoryReelFrame(ctx,shot||(cover?coverShot:null),{...base,time,local,index:i,scene:plan.scenes[i],beat:payload.spoken.script.beats[i],moment:globalThis.storyReelMoment(payload.spoken.script.beats[i]),cue,cover,resource,wordTime:t,progress:time/duration});await video.add(time,1/30);renderedFrames++;
    }
   }finally{input?.dispose();}
  }
  video.close();await audioTask;await out.finalize();if(sourceFrames<30&&sourceClips.some(c=>c!==null)||Math.abs(renderedFrames/30-duration)>.05||target.buffer.byteLength>8500000)throw Error('story-reel-output');
  const base64=await new Promise(r=>{const f=new FileReader();f.onload=()=>r(f.result.split(',')[1]);f.readAsDataURL(new Blob([target.buffer],{type:'video/mp4'}));});
  if(payload.stageOutput)globalThis.__waEncodedVideo=base64;
  return{base64:payload.stageOutput?undefined:base64,...(payload.stageOutput?{encodedChars:base64.length,encodedBytes:target.buffer.byteLength}:{}),thumbnail,coverImage,coverTimestampMs:0,duration,width:1080,height:1920,fps:30,codec:'h264',audioCodec:'aac',originalFrames:sourceFrames,renderedFrames,footageSeconds,graphicSeconds,longestGraphicSeconds,visualRuns,shots:schedule.length,audioMetrics:audioPolish?.metrics||null,presentation:plan.presentation,speechTiming:{trim:calibrated.trim,removedSilence:polished.removedSeconds,...(plan.speechPauses?{pausePolicy:plan.speechPauses,pauseCuts:edited.cuts}:{}),delivery:polished.delivery||null}};
 }finally{await ac.close();}
}
export async function renderStoryReel(env,plan,clips,spoken){
 const assets=await storyReelAssets(env,plan),browser=await openRenderBrowser(env,{keep_alive:120000}),browserStarted=Date.now();
 try{const p=await browser.newPage({viewport:{width:1080,height:1920},deviceScaleFactor:1}),origin='https://wacapital-render.invalid/';await p.route('**/*',r=>{const u=r.request().url();if(u===origin)return r.fulfill({contentType:'text/html',body:'<!doctype html><meta charset="utf-8">'});return VIDEO_LIBRARIES.includes(u)||u.startsWith('data:')||u.startsWith('blob:')||u==='about:blank'?r.continue():r.abort();});await p.goto(origin);await p.evaluate(async url=>{globalThis.Mediabunny=await import(url)},VIDEO_LIBRARIES[0]);await p.addScriptTag({url:VIDEO_LIBRARIES[1]});for(const[name,fn]of Object.entries({energizeSpeech,storyReelTimeline,drawDynamicReelFrame,drawStoryReelFrame,storyReelMoment,calibrateSpeech,tightenSpeech,polishNewsAudio}))await p.addScriptTag({content:'globalThis.__name=(fn)=>fn;globalThis.'+name+'='+fn.toString()});
  const{videoCover,videoThumbnail,...renderPlan}=plan;
  const transferStarted=Date.now();await stageSourceClips(p,clips);const encodingStarted=Date.now();
  const result=await p.evaluate(encodeStoryReel,{plan:renderPlan,spoken,assets,logo:waCapitalLogo,stageOutput:true});const readingStarted=Date.now();
  await p.evaluate(()=>{delete globalThis.__waSourceClips;});const bytes=await readRenderedVideo(p,result);
  await p.evaluate(()=>{delete globalThis.__waEncodedVideo;}).catch(()=>{});return{...result,bytes,base64:undefined,renderPerformance:{basis:'wall-time-not-provider-billed-usage',stagingMs:encodingStarted-transferStarted,encodingMs:readingStarted-encodingStarted,readingMs:Date.now()-readingStarted,browserSessionMs:Date.now()-browserStarted}};
 }finally{await browser.close().catch(()=>{});}
}
