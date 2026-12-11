import test from'node:test';import assert from'node:assert/strict';import{storyReelTimeline}from'../src/story-reel-render.js';import{storyReelArt}from'../src/reel-art.js';import{drawStoryReelFrame}from'../src/story-reel-frame.js';import{telegram,network}from'../src/io.js';import{validSpeech,MAX_SPEECH_BYTES}from'../src/hf-speech.js';import{narrationCache}from'../src/narration-cache.js';import{alignNarrative}from'../src/news-narrative.js';
import{drawDynamicReelFrame}from'../src/dynamic-reel-frame.js';

test('the clean edit uses more native footage without adding a repeated frame or delaying the news',()=>{
 const starts=[0,5,11,17,23],clips=[5,5,5,5,5],previous=storyReelTimeline(29,starts,clips,'news-visual-v2'),next=storyReelTimeline(29,starts,clips,'news-visual-v3');
 assert.equal(next[0].footageStart,.18);assert.ok(next.reduce((n,s)=>n+s.footageSeconds,0)>previous.reduce((n,s)=>n+s.footageSeconds,0));for(const[s,i]of next.map((s,i)=>[s,i]))assert.ok(s.footageSeconds<=clips[i]);
});
test('the clean edit highlights only the measured active word and removes the duplicated large footage headline',()=>{
 const calls=[],ctx=new Proxy({font:'',measureText(s){return{width:String(s).length*parseFloat(this.font.match(/(\d+)px/)?.[1]||30)*.53};},createRadialGradient:()=>({addColorStop(){}}),createLinearGradient:()=>({addColorStop(){}})},{get:(target,key)=>target[key]||((...args)=>calls.push([key,...args]))});
 const result=drawDynamicReelFrame(ctx,{width:720,height:1280},{art:{version:5},wordTime:1.5,beat:{headline:'Tesla busca crecimiento'},cue:{words:[{text:'Tesla',start:1,end:1.7},{text:'busca',start:1.7,end:2.1}]}});
 assert.equal(result.footageShown,true);assert.ok(calls.some(c=>c[0]==='strokeText'&&c[1]==='TESLA'));assert.ok(calls.some(c=>c[0]==='fillText'&&c[1]==='TESLA BUSCA CRECIMIENTO'));assert.equal(calls.filter(c=>c[0]==='save').length,calls.filter(c=>c[0]==='restore').length);
});

test('a merger cover retains both named companies and percentages label their actual companies',()=>{
 const art={...storyReelArt({title:'Tesla merger talks with SpaceX',snippet:''}),version:4};assert.equal(art.identity,'tesla');assert.equal(art.secondary.identity,'spacex');
 const calls=[],ctx=new Proxy({font:'',measureText(s){return{width:String(s).length*parseFloat(this.font.match(/(\d+)px/)?.[1]||30)*.53};},createRadialGradient:()=>({addColorStop(){}}),createLinearGradient:()=>({addColorStop(){}})},{get:(target,key)=>target[key]||((...args)=>calls.push([key,...args]))}),hero={width:500,height:500},secondaryHero={width:600,height:200};
 drawDynamicReelFrame(ctx,null,{art,hero,secondaryHero,cover:true,beat:{headline:'Tesla y SpaceX',voice:'Tesla y SpaceX no han cerrado un acuerdo.'}});
 const images=calls.filter(c=>c[0]==='drawImage');assert.ok(images.some(c=>c[1]===hero));assert.ok(images.some(c=>c[1]===secondaryHero));calls.length=0;
 drawDynamicReelFrame(ctx,null,{art,local:1,beat:{headline:'Participaciones de Musk',voice:'Musk posee el 80% de SpaceX y del 20% de las acciones de Tesla.'},moment:{metric:'80%'}});
 const text=calls.filter(c=>c[0]==='fillText').map(c=>c[1]).join(' ');assert.match(text,/SPACEX 80% TESLA 20%/);assert.doesNotMatch(text,/90%|50%/);
});

test('a longer explanation uses each source clip once at native pace and fills the remainder with new animated graphics',()=>{
 const s=storyReelTimeline(44,[0,7,16,25,35],[4,4,4,4,4]);assert.equal(s[0].start,0);assert.equal(s.at(-1).end,44);assert.ok(s.every((c,i)=>c.footageSeconds<=4&&c.footageSeconds<c.end-c.start&&(!i||c.start===s[i-1].end)));assert.ok(s.reduce((a,c)=>a+c.footageSeconds,0)<=20);assert.throws(()=>storyReelTimeline(44,[0,7,7,25,35],[4,4,4,4,4]),/timing/);assert.throws(()=>storyReelTimeline(44,[0,7,16,25,35],[4,4,4,4,1]),/scene-duration/);
});
test('new visual pace shows more real motion without repeating frames or lengthening licensed source clips',()=>{
 const starts=[0,5,11,17,23],clips=[4.8,4.8,4.8,4.8,4.8],old=storyReelTimeline(29,starts,clips),fresh=storyReelTimeline(29,starts,clips,'news-visual-v2');
 assert.equal(fresh[0].footageStart,.35);assert.ok(fresh.reduce((t,s)=>t+s.footageSeconds,0)>old.reduce((t,s)=>t+s.footageSeconds,0)*1.5);
 for(const[s,i]of fresh.map((s,i)=>[s,i])){assert.ok(s.footageSeconds<=clips[i]);assert.ok(s.footageStart+s.footageSeconds<s.end-s.start);if(i)assert.equal(s.start,fresh[i-1].end);}
 assert.equal(fresh.at(-1).end,29);assert.throws(()=>storyReelTimeline(29,starts,clips,'unknown'),/visual-pace/);
});

test('the hero is an identified subject and a technology announcement cannot acquire a bullish price direction',()=>{
 const s=storyReelArt({title:'Michael Saylor discusses Strategy and Bitcoin',snippet:''});assert.equal(s.portrait,'saylor');assert.equal(s.subject,'Michael Saylor');
 const n=storyReelArt({title:'Solana announces post-quantum security improvements',snippet:''});assert.equal(n.identity,'solana');assert.equal(n.direction,null);
});
test('the first-frame cover, source summary and top captions fit the safe composition and retain required credits',()=>{
 const calls=[],ctx=new Proxy({font:'',measureText(s){return{width:String(s).length*parseFloat(this.font.match(/(\d+)px/)?.[1]||30)*.53};},createRadialGradient:()=>({addColorStop(){}}),createLinearGradient:()=>({addColorStop(){}})},{get:(target,key)=>target[key]||((...args)=>calls.push([key,...args]))});
 const result=drawStoryReelFrame(ctx,null,{time:0,local:0,index:0,beat:{headline:'Bitcoin cae un 11%',voice:'Bitcoin cae un 11% por las preocupaciones de seguridad.'},art:{subject:'Bitcoin',direction:'down',accent:'#ff3e53'},source:{name:'Fixture'},logo:{},cover:true,poster:true,credit:{author:'Gage Skidmore',license:'CC BY-SA 2.0',licenseUrl:'https://creativecommons.org/licenses/by-sa/2.0/'}});
 assert.ok(result.cardBottom<720&&result.titleBottom<1480);assert.equal(result.footageShown,false);assert.equal(calls.filter(c=>c[0]==='save').length,calls.filter(c=>c[0]==='restore').length);const text=calls.filter(c=>c[0]==='fillText').map(c=>c[1]).join(' ');assert.match(text,/RESUMEN DE LA NOTICIA/);assert.match(text,/creativecommons.org/);assert.doesNotMatch(text,/Grabación real|TRADING EMPIRE/);
});
test('Telegram receives a bounded JPEG thumbnail with the MP4 without another message or a remote image URL',async()=>{
 let calls=0,form;const net=network(async(url,o)=>{calls++;assert.ok(url.endsWith('/sendVideo'));form=await new Response(o.body,{headers:o.headers}).formData();return Response.json({ok:true,result:{message_id:1,video:{file_id:'fixture'}}});}),bot=telegram({TELEGRAM_BOT_TOKEN:'test-only',TELEGRAM_CHAT_ID:'123'},net),thumb=new Uint8Array([255,216,255,...Array(200).fill(0)]);
 await bot.video(new Uint8Array(100),'fixture.mp4','Fixture',{duration:40,thumbnail:thumb,cover:thumb});assert.equal(calls,1);assert.equal(form.get('thumbnail').type,'image/jpeg');assert.equal(form.get('thumbnail').size,thumb.length);assert.equal(form.get('cover').type,'image/jpeg');assert.equal(form.get('video').type,'video/mp4');assert.equal(form.get('duration'),'40');
});

test('a long video has a bounded two-minute upload window without increasing the upload size limit',async()=>{
 let timeout,limit;const bot=telegram({TELEGRAM_CHAT_ID:'123',TELEGRAM_BOT_TOKEN:'test-only'},{json:async(u,o,t,max)=>{timeout=t;limit=max;return{ok:true,result:{message_id:1}};}});
 await bot.video(new Uint8Array(100),'fixture.mp4','Fixture',{duration:48});assert.equal(timeout,120000);assert.equal(limit,10000000);
});
test('longer PCM narration fits its explicit input bound but cannot enlarge the existing narration cache',async()=>{
 const bytes=new Uint8Array(2400000);bytes.set([82,73,70,70],0);bytes.set([87,65,86,69],8);assert.equal(validSpeech(bytes),true);assert.equal(validSpeech(new Uint8Array(MAX_SPEECH_BYTES+1)),false);const c=narrationCache({DB:{prepare(){throw Error('Large narration must not enter the cache');}}});assert.equal(await c.put({},'qwen-natural-es','qwen-natural-es',bytes,{}),false);
});
test('word alignment accepts the longer reel while rejecting timestamps beyond the supported duration',()=>{
 const script={beats:[{voice:'Bitcoin sigue bajo presión.'}]},raw=end=>({results:{channels:[{alternatives:[{words:[{word:'Bitcoin',start:47,end:48},{word:'sigue',start:48,end:49},{word:'bajo',start:49,end:50},{word:'presión',start:50,end}]}]}]}});assert.equal(alignNarrative(script,raw(51)).speechEnd,51);assert.throws(()=>alignNarrative(script,raw(56)),/alignment-time/);
});
