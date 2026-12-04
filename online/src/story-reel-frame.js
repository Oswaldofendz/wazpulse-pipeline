import{drawDynamicReelFrame}from'./dynamic-reel-frame.js';
// Self-contained, deterministic choreography in the isolated rendering page.
// Text is a validated source summary. Decorative diagrams carry no quote data.
export function drawStoryReelFrame(ctx,shot,o){
 if(o.art?.version>=3)return drawDynamicReelFrame(ctx,shot,o);
 const{time=0,local=0,index=0,beat,scene,art={},hero,secondaryHero,heroKind='graphic',theme={},source,logo,cue,poster=false,cover=false,credit,moment={}}=o;
 const metricLayout=!cover&&art.version>=2&&(moment.metric||moment.focus)&&index%3===1,relationship=!cover&&art.version>=2&&hero&&secondaryHero&&!shot&&index%3===2;
 const W=1080,H=1920,accent=art.accent||'#68dcff',pi=Math.PI,random=n=>{const x=Math.sin(n*127.1+311.7)*43758.5453;return x-Math.floor(x);};
 const rounded=(x,y,w,h,r=24)=>{ctx.beginPath();ctx.roundRect(x,y,w,h,r);};
 const wrap=(s,size,width,weight=900)=>{ctx.font=weight+' '+size+'px WaHeadline,Arial,sans-serif';let line='',lines=[];for(const word of String(s||'').split(/\s+/)){const n=line?line+' '+word:word;if(ctx.measureText(n).width>width&&line){lines.push(line);line=word;}else line=n;}if(line)lines.push(line);return lines;};
 const fit=(s,size,width,maxLines,min=34)=>{let lines=wrap(s,size,width);while(lines.length>maxLines&&size>min)lines=wrap(s,--size,width);if(lines.length>maxLines)throw Error('story-reel-text-overflow');return{lines,size};};
 const write=(text,x,y,size,color='#fff',align='center',weight=900,maxWidth)=>{ctx.font=weight+' '+size+'px WaHeadline,Arial,sans-serif';ctx.textAlign=align;ctx.fillStyle=color;if(maxWidth)ctx.fillText(text,x,y,maxWidth);else ctx.fillText(text,x,y);};
 ctx.fillStyle='#03060b';ctx.fillRect(0,0,W,H);
 const aura=ctx.createRadialGradient(550+Math.sin(time*.23)*90,860,20,540,930,1050);aura.addColorStop(0,accent+'42');aura.addColorStop(.4,'#10151f');aura.addColorStop(1,'#020407');ctx.fillStyle=aura;ctx.fillRect(0,0,W,H);
 ctx.save();ctx.strokeStyle=accent+'12';ctx.lineWidth=1;
 for(let i=0;i<17;i++){const y=270+i*84+(time*10%84);ctx.beginPath();ctx.moveTo(0,y);ctx.lineTo(1080,y-180);ctx.stroke();}for(let i=-4;i<18;i++){ctx.beginPath();ctx.moveTo(i*90,160);ctx.lineTo(i*90+180,1580);ctx.stroke();}
 for(let i=0;i<65;i++){const x=random(i+7)*1080,y=220+(random(i+300)*1300+time*(4+random(i)*9))%1300;ctx.globalAlpha=.12+random(i+15)*.38;ctx.fillStyle=accent;ctx.beginPath();ctx.arc(x,y,1+random(i+50)*2,0,pi*2);ctx.fill();}ctx.restore();
 ctx.save();ctx.translate(540,1120);ctx.scale(1,.23);const floor=ctx.createRadialGradient(0,0,20,0,0,500);floor.addColorStop(0,accent+'3b');floor.addColorStop(1,accent+'00');ctx.fillStyle=floor;ctx.beginPath();ctx.arc(0,0,500,0,pi*2);ctx.fill();ctx.restore();
 // Source card: our summary, never an imitation of somebody's tweet.
 const factBeat=cover?o.contextBeat||beat:beat,fact=fit(String(factBeat?.voice||factBeat?.headline||'').replace(/\s*¿[^?]*\?/g,''),35,760,4,29),cardH=96+fact.lines.length*(fact.size+9),cardY=(metricLayout?1030:415)+Math.sin(time*.65)*5,enter=cover||poster?1:1-Math.pow(1-Math.min(1,Math.max(0,local/.38)),3);
 const sourceCard=()=>{
 ctx.save();ctx.translate(540,cardY+cardH/2+(1-enter)*25);ctx.rotate(-.015+Math.sin(time*.3+index)*.006);ctx.shadowBlur=35;ctx.shadowColor='#000b';rounded(-422,-cardH/2,844,cardH,22);ctx.fillStyle='#f7f7f4';ctx.fill();ctx.shadowBlur=0;ctx.fillStyle=accent;ctx.fillRect(-421,-cardH/2+18,5,cardH-36);
 write('RESUMEN DE LA NOTICIA',-386,-cardH/2+39,19,'#384150','left',800);write(String(source?.name||'').slice(0,34).toUpperCase(),386,-cardH/2+39,19,'#384150','right',800);
 fact.lines.forEach((s,i)=>write(s,-386,-cardH/2+88+i*(fact.size+9),fact.size,'#121b27','left',800));ctx.restore();};
 const showFootage=!!shot&&!cover&&!relationship,cy=(metricLayout?805:975)+Math.sin(time*.7)*9;
 if(metricLayout){const m=fit((moment.metric||moment.focus).toUpperCase(),136,880,2,70);ctx.save();ctx.shadowColor=accent;ctx.shadowBlur=22;m.lines.forEach((s,i)=>write(s,525,458+i*(m.size+8),m.size,accent));ctx.restore();}
 if(relationship){
  const chip=(img,x,y,w,h,kind,palette)=>{ctx.save();ctx.translate(x,y+Math.sin(time*.65+x)*9);ctx.rotate(Math.sin(time*.4+x)*.02);ctx.shadowBlur=35;ctx.shadowColor=accent+'50';rounded(-w/2,-h/2,w,h,30);ctx.fillStyle=palette?.background||'#172338';ctx.fill();ctx.shadowBlur=0;ctx.clip();const scale=kind==='portrait'?Math.max(w/img.width,h/img.height):Math.min((w-65)/img.width,(h-65)/img.height);if(palette?.invert)ctx.filter='brightness(0) invert(1)';if(palette?.blend==='screen')ctx.globalCompositeOperation='screen';ctx.drawImage(img,-img.width*scale/2,-img.height*scale/2,img.width*scale,img.height*scale);ctx.restore();};
  ctx.save();ctx.strokeStyle=accent+'a0';ctx.lineWidth=4;ctx.beginPath();ctx.moveTo(390,900);ctx.bezierCurveTo(500,800,550,1100,720,1010);ctx.stroke();const p=(time*.45)%1;ctx.fillStyle='#fff';ctx.shadowColor=accent;ctx.shadowBlur=25;ctx.beginPath();ctx.arc(390+p*330,950-Math.sin(p*Math.PI)*45,8,0,pi*2);ctx.fill();ctx.restore();
  chip(hero,340,900,410,heroKind==='portrait'?500:370,heroKind,theme);chip(secondaryHero,770,1030,330,300,'identity',art.secondary.theme);
  write(art.subject.toUpperCase(),340,1210,27,'#fff');write(art.secondary.subject.toUpperCase(),770,1230,25,'#fff');
 }else if(showFootage){
  const c=scene?.sourceCrop||{x:0,y:0,width:1,height:1},sw=shot.width*c.width,sh=shot.height*c.height,vw=820,vh=460,scale=Math.max(vw/sw,vh/sh)*(1+Math.min(local,6)*.006),w=sw*scale,h=sh*scale;
  ctx.save();ctx.translate(540,cy);if(metricLayout)ctx.scale(.83,.83);ctx.rotate(Math.sin(time*.3+index)*.012);ctx.shadowBlur=32;ctx.shadowColor=accent+'30';rounded(-vw/2,-vh/2,vw,vh,30);ctx.fillStyle='#05090f';ctx.fill();ctx.clip();ctx.drawImage(shot,shot.width*c.x,shot.height*c.y,sw,sh,-w*(scene?.focalX??.5),-h/2,w,h);ctx.restore();
 }else if(hero&&(cover||index===0||/market|analyst/.test(scene?.intent||''))){
  ctx.save();ctx.translate(540,cy);ctx.rotate(Math.sin(time*.4)*.025);const bob=(metricLayout?.7:1)*(1+Math.sin(time*.5)*.025);ctx.scale(bob,bob);
  if(heroKind==='portrait'){const w=450,h=550,s=Math.max(w/hero.width,h/hero.height);ctx.shadowBlur=48;ctx.shadowColor=accent+'50';rounded(-w/2,-h/2,w,h,34);ctx.fillStyle='#101824';ctx.fill();ctx.clip();ctx.drawImage(hero,(w-hero.width*s)/2-w/2,(h-hero.height*s)/2-h/2,hero.width*s,hero.height*s);
  }else{const coin=art.identity==='bitcoin'||art.identity==='solana',size=cover?570:485,w=size*(coin?1:1.13),h=size*(coin?1:.86);ctx.shadowBlur=48;ctx.shadowColor=accent+'55';
   const g=ctx.createLinearGradient(-w/2,-h/2,w/2,h/2);g.addColorStop(0,'#ffffff50');g.addColorStop(.15,theme.background||'#101e30');g.addColorStop(.8,theme.background||'#101e30');g.addColorStop(1,'#02030a');ctx.fillStyle=g;if(coin){ctx.beginPath();ctx.ellipse(0,0,w/2,h/2,0,0,pi*2);}else rounded(-w/2,-h/2,w,h,40);ctx.fill();ctx.shadowBlur=0;ctx.strokeStyle='#ffffff38';ctx.lineWidth=3;ctx.stroke();
   const s=Math.min((w-80)/hero.width,(h-80)/hero.height),iw=hero.width*s,ih=hero.height*s;ctx.save();if(theme.invert)ctx.filter='brightness(0) invert(1)';if(theme.blend==='screen')ctx.globalCompositeOperation='screen';ctx.drawImage(hero,-iw/2,-ih/2,iw,ih);ctx.restore();
  }ctx.restore();
 }else{
  // Moving conceptual network, labelled by the sourced headline below.
  ctx.save();ctx.translate(540,cy);if(metricLayout)ctx.scale(.7,.7);ctx.strokeStyle=accent+'85';ctx.lineWidth=3;
  if(scene?.intent==='custody'||scene?.intent==='servers'){
   for(let i=0;i<8;i++){const a=i*pi/4+.08*Math.sin(time*.4),x=Math.cos(a)*285,y=Math.sin(a)*210;ctx.beginPath();ctx.moveTo(0,0);ctx.lineTo(x,y);ctx.stroke();ctx.fillStyle='#0c2437';rounded(x-34,y-34,68,68,16);ctx.fill();ctx.stroke();const p=(time*.35+i/8)%1;ctx.fillStyle='#fff';ctx.shadowBlur=16;ctx.shadowColor=accent;ctx.beginPath();ctx.arc(x*p,y*p,6,0,pi*2);ctx.fill();ctx.shadowBlur=0;}
  }else if(scene?.intent==='upgrade'){
   for(let i=0;i<4;i++){const x=-265+i*140,y=-160+Math.sin(time*.6+i)*8;ctx.fillStyle='#0d2230';rounded(x,y,115,300,16);ctx.fill();ctx.stroke();for(let j=0;j<7;j++){ctx.fillStyle=(j+Math.floor(time*2))%4?accent+'70':'#fff';ctx.fillRect(x+16,y+25+j*35,72,5);}}
  }else for(let i=0;i<3;i++){ctx.save();ctx.rotate(time*(i%2?-.12:.1)+i*pi/3);ctx.beginPath();ctx.ellipse(0,0,300,110,0,0,pi*2);ctx.stroke();const x=Math.cos(time*.7+i)*300,y=Math.sin(time*.7+i)*110;ctx.shadowBlur=25;ctx.shadowColor=accent;ctx.fillStyle='#fff';ctx.beginPath();ctx.arc(x,y,10,0,pi*2);ctx.fill();ctx.restore();}
  if(scene?.intent!=='upgrade'){
   const glow=ctx.createRadialGradient(0,0,5,0,0,175);glow.addColorStop(0,accent+'66');glow.addColorStop(1,accent+'00');ctx.fillStyle=glow;ctx.fillRect(-180,-180,360,360);
   ctx.save();ctx.rotate(-.08+Math.sin(time*.25)*.025);const metal=ctx.createLinearGradient(-100,-100,100,100);metal.addColorStop(0,'#a2b3c2');metal.addColorStop(.25,'#253c52');metal.addColorStop(.7,'#0a1422');metal.addColorStop(1,'#60798e');ctx.fillStyle=metal;rounded(-93,-93,186,186,20);ctx.fill();ctx.strokeStyle='#c9e6f4a0';ctx.lineWidth=2;ctx.stroke();
   ctx.fillStyle='#07111d';rounded(-69,-69,138,138,12);ctx.fill();for(let i=0;i<6;i++){const x=-64+i*25;ctx.fillStyle='#8ba7bd';ctx.fillRect(x,-106,10,14);ctx.fillRect(x,92,10,14);ctx.fillRect(-106,x,14,10);ctx.fillRect(92,x,14,10);}for(let i=0;i<4;i++)for(let j=0;j<4;j++){ctx.fillStyle=(i+j+Math.floor(time*1.5))%5===0?'#e4faff':accent+'85';ctx.fillRect(-47+i*25,-47+j*25,19,19);}ctx.restore();
  }ctx.restore();
 }
 sourceCard();
 ctx.fillStyle='#ffffff18';rounded(100,190,850,5,3);ctx.fill();ctx.fillStyle=accent;rounded(100,190,850*Math.max(.003,Math.min(1,o.progress||0)),5,3);ctx.fill();
 // Strong, compact lower title stays clear of TikTok's right-hand controls.
 const heading=String(metricLayout&&!moment.metric?'EN CONTEXTO':beat?.headline||art.subject||'').toUpperCase(),main=fit(heading,cover?100:88,880,2,54),titleY=cover?1330:1320;
 ctx.save();ctx.shadowColor='#000';ctx.shadowBlur=14;main.lines.forEach((s,i)=>write(s,525,titleY+i*(main.size+13),main.size,/\d|%/.test(s)||i===0&&art.direction?accent:'#fff'));ctx.restore();
 if(cue&&!poster){const text=cue.words.map(w=>w.text).join(' ').toUpperCase(),top=fit(text,59,790,2,43);ctx.save();ctx.shadowColor='#000';ctx.shadowBlur=16;top.lines.forEach((s,i)=>write(s,520,280+i*(top.size+8),top.size));ctx.restore();}
 ctx.drawImage(logo,58,1500,52,52);write('@wacapital · wastake.vercel.app',128,1521,22,'#d7e1ef','left',700);write('ILUSTRACIÓN ANIMADA · VOZ IA',128,1552,15,'#99a9bb','left',600);
 if(credit&&credit.license!=='Public domain')write('Foto: '+credit.author+' · '+credit.license+' · recorte · '+String(credit.licenseUrl||'').replace('https://',''),58,1582,14,'#99a9bb','left',600,810);
 if(o.resource){write(o.resource.author+' · '+o.resource.archiveLabel+' · '+o.resource.license,58,1604,13,'#99a9bb','left',600,810);if(o.resource.license!=='Pexels')write('youtu.be/LAA0-vjTaNY · creativecommons.org/licenses/by/3.0',58,1626,12,'#99a9bb','left',500,810);}
 return{cardTop:cardY,cardBottom:cardY+cardH,titleBottom:titleY+(main.lines.length-1)*(main.size+13),titleSize:main.size,footageShown:showFootage,layout:relationship?'relationship':metricLayout?'metric':'proof'};
}
