// Self-contained: also serialized into the isolated cloud encoder.
export function drawDynamicReelFrame(ctx,shot,o){
 const{time=0,local=0,index=0,beat={},scene={},art={},hero,secondaryHero,heroKind,theme={},source={},logo,cue,cover=false,poster=false,credit,moment={}}=o;
 const W=1080,H=1920,accent=art.accent||'#69d9ff',ease=t=>1-Math.pow(1-Math.min(1,Math.max(0,t)),3),entry=ease(local/.45),pulse=1+Math.sin(time*.7)*.018;
 const clean=art.version>=5,minimal=art.version>=6;
 const rounded=(x,y,w,h,r=28)=>{ctx.beginPath();ctx.roundRect(x,y,w,h,r);};
 const text=(s,x,y,size,color='#fff',align='left',weight=850)=>{ctx.font=weight+' '+size+'px WaHeadline,Arial,sans-serif';ctx.textAlign=align;ctx.fillStyle=color;ctx.fillText(s,x,y);};
 const fit=(s,size,width,maxLines)=>{let lines;const minimum=Math.min(30,size);do{ctx.font='850 '+size+'px WaHeadline,Arial,sans-serif';lines=[];let line='';for(const word of String(s).split(/\s+/)){const next=line?line+' '+word:word;if(line&&ctx.measureText(next).width>width){lines.push(line);line=word;}else line=next;}if(line)lines.push(line);if(lines.length<=maxLines&&lines.every(line=>ctx.measureText(line).width<=width))break;size-=2;}while(size>=minimum);if(size<minimum||lines.length>maxLines||lines.some(line=>ctx.measureText(line).width>width))throw Error('dynamic-reel-text-overflow');return{lines,size};};
 const block=(s,x,y,size,width,maxLines,color='#fff',align='left')=>{const t=fit(s,size,width,maxLines);t.lines.forEach((v,i)=>text(v,x,y+i*(t.size+11),t.size,color,align));return y+(t.lines.length-1)*(t.size+11);};
 const picture=(img,x,y,w,h,kind,palette={})=>{if(!img)return;ctx.save();rounded(x-w/2,y-h/2,w,h,kind==='portrait'?32:45);ctx.fillStyle=palette.background||'#101c2a';ctx.fill();ctx.clip();const scale=kind==='portrait'?Math.max(w/img.width,h/img.height):Math.min((w-85)/img.width,(h-85)/img.height);if(palette.invert)ctx.filter='brightness(0) invert(1)';if(palette.blend==='screen')ctx.globalCompositeOperation='screen';ctx.drawImage(img,x-img.width*scale/2,y-img.height*scale/2,img.width*scale,img.height*scale);ctx.restore();};
 const pairedMetrics=art.version>=4?[...String(beat.voice||'').matchAll(/(\d+(?:[.,]\d+)?)\s*%\s*(?:de|en)\s+(?:las\s+acciones\s+de\s+)?(SpaceX|Tesla)\b/gi)].map(m=>({value:Number(m[1].replace(',','.')),literal:m[1]+'%',name:m[2]})).filter(m=>m.value>=0&&m.value<=100):[];
 const layout=minimal&&cover&&shot?'footage':cover?'cover':shot?'footage':minimal&&!moment.metric?'source':moment.metric?'metric':secondaryHero&&index>0?'relationship':index===4?'resolution':scene.intent==='analyst'?'source':/quantum|custody|servers|upgrade/.test(scene.intent||'')?'diagram':'concept';
 ctx.fillStyle='#060b12';ctx.fillRect(0,0,W,H);
 const gradient=ctx.createRadialGradient(780,600,0,500,850,1150);gradient.addColorStop(0,accent+'36');gradient.addColorStop(.55,'#0d1622');gradient.addColorStop(1,'#03060a');ctx.fillStyle=gradient;ctx.fillRect(0,0,W,H);
 ctx.save();ctx.strokeStyle=accent+'0c';ctx.lineWidth=1;for(let i=0;i<16;i++){const y=220+i*95+(time*7%95);ctx.beginPath();ctx.moveTo(0,y);ctx.lineTo(W,y);ctx.stroke();}for(let i=0;i<13;i++){ctx.beginPath();ctx.moveTo(i*95,200);ctx.lineTo(i*95,1630);ctx.stroke();}ctx.restore();
 if(layout==='footage'){
  // Actual motion occupies the frame, rather than a small moving thumbnail.
  const c=scene.sourceCrop||{x:0,y:0,width:1,height:1},sw=shot.width*c.width,sh=shot.height*c.height,scale=Math.max(W/sw,H/sh),w=sw*scale,h=sh*scale;
  ctx.drawImage(shot,shot.width*c.x,shot.height*c.y,sw,sh,(W-w)*(scene.focalX??.5),(H-h)/2,w,h);
  const shade=ctx.createLinearGradient(0,0,0,H);shade.addColorStop(0,clean?'#03060a70':'#03060ab0');shade.addColorStop(.25,'#03060a00');shade.addColorStop(.5,'#03060a00');shade.addColorStop(.75,clean?'#03060a65':'#03060aee');shade.addColorStop(1,'#03060a');ctx.fillStyle=shade;ctx.fillRect(0,0,W,H);
  if(hero&&!minimal)picture(hero,155,455,170,170,heroKind,theme);
 }else if(layout==='metric'){
  if(pairedMetrics.length>=1){
   text('PARTICIPACIÓN ACCIONARIAL',65,550,25,accent);
   pairedMetrics.forEach((m,i)=>{const y=710+i*265;text(m.name.toUpperCase(),65,y,37);text(m.literal,940,y,82,accent,'right');rounded(65,y+45,875,28,14);ctx.fillStyle='#203041';ctx.fill();rounded(65,y+45,Math.max(1,875*m.value/100*entry),28,14);ctx.fillStyle=accent;ctx.fill();});
  }else{
  ctx.save();ctx.translate(530,740+(1-entry)*65);ctx.scale(pulse,pulse);ctx.shadowColor=accent;ctx.shadowBlur=30;block(moment.metric.toUpperCase(),0,0,160,900,2,accent,'center');ctx.restore();
  // A non-quantitative reveal ring: no fabricated prices or trend data.
  ctx.save();ctx.strokeStyle=accent+'38';ctx.lineWidth=3;ctx.beginPath();ctx.arc(530,720,330,Math.PI*.2+time*.1,Math.PI*1.7+time*.1);ctx.stroke();ctx.restore();
  if(hero)picture(hero,535,1090,250,250,heroKind,theme);
  }
 }else if(layout==='source'||layout==='resolution'){
  if(minimal){
   text('EN CONTEXTO',65,495,25,accent);ctx.save();ctx.translate(0,(1-entry)*35);block(beat.headline,65,670,78,875,4);ctx.restore();
   ctx.strokeStyle=accent+'80';ctx.lineWidth=4;ctx.beginPath();ctx.moveTo(65,1030);ctx.lineTo(65+Math.min(875,180+local*65),1030);ctx.stroke();
  }else{
  const summary=fit(beat.voice,48,780,7),height=135+summary.lines.length*(summary.size+12),y=720-height/2;
  ctx.save();ctx.translate(0,(1-entry)*45);ctx.shadowColor='#0008';ctx.shadowBlur=35;rounded(65,y,885,height,28);ctx.fillStyle='#f6f7f5';ctx.fill();ctx.shadowBlur=0;ctx.fillStyle=accent;ctx.fillRect(65,y+30,6,height-60);text(layout==='resolution'?'EL ALCANCE DE LA NOTICIA':'EXPLICACIÓN EN LA FUENTE',100,y+48,20,'#485362');summary.lines.forEach((v,i)=>text(v,100,y+115+i*(summary.size+12),summary.size,'#142131'));ctx.restore();
  if(hero)picture(hero,165,1130,180,180,heroKind,theme);
  }
 }else if(layout==='diagram'){
  const possible=/teme|pued|podr|posib|riesgo/i.test(beat.voice),labels=possible?['TECNOLOGÍA','CRIPTOGRAFÍA','ACTIVOS']:['INFRAESTRUCTURA','CRIPTOGRAFÍA','SEGURIDAD'];
  const positions=[[285,660],[740,860],[360,1080]];
  ctx.save();ctx.strokeStyle=accent+'75';ctx.lineWidth=4;ctx.setLineDash(possible?[9,13]:[]);
  for(let n=0;n<2;n++){const a=positions[n],b=positions[n+1];ctx.beginPath();ctx.moveTo(a[0],a[1]);ctx.lineTo(b[0],b[1]);ctx.stroke();const t=(time*.22+n*.3)%1;ctx.fillStyle='#fff';ctx.shadowColor=accent;ctx.shadowBlur=20;ctx.beginPath();ctx.arc(a[0]+(b[0]-a[0])*t,a[1]+(b[1]-a[1])*t,7,0,Math.PI*2);ctx.fill();ctx.shadowBlur=0;}ctx.setLineDash([]);
  for(let n=0;n<3;n++){const[x,y]=positions[n],offset=Math.sin(time*.7+n)*7;rounded(x-175,y-65+offset,350,130,24);ctx.fillStyle='#0c1927';ctx.fill();ctx.strokeStyle=accent+'90';ctx.lineWidth=2;ctx.stroke();text(labels[n],x,y+9+offset,27,'#f3f7fa','center');}ctx.restore();
  text(possible?'RIESGO POSIBLE · ESQUEMA EDITORIAL':'ESQUEMA EDITORIAL',65,460,24,accent);
 }else if(layout==='relationship'){
  ctx.save();ctx.strokeStyle=accent+'9a';ctx.lineWidth=5;ctx.beginPath();ctx.moveTo(320,765);ctx.bezierCurveTo(520,730,510,960,760,930);ctx.stroke();const t=(time*.25)%1;ctx.fillStyle='#fff';ctx.beginPath();ctx.arc(320+440*t,765+165*t,7,0,Math.PI*2);ctx.fill();ctx.restore();
  picture(hero,325,735,410,heroKind==='portrait'?510:410,heroKind,theme);picture(secondaryHero,760,1040,365,365,'identity',art.secondary?.theme);
  block(art.subject||'',325,1055,29,400,2,'#d7e3ef','center');block(art.secondary?.subject||'',760,1270,29,345,2,'#d7e3ef','center');
  if(art.version>=4&&/\bno\b.{0,30}(?:alcanzado|llegado|cerrado).{0,30}acuerdo/i.test(beat.voice))text('SIN ACUERDO CERRADO',65,540,31,accent);
 }else{
  if(cover&&art.version>=4&&hero&&secondaryHero){picture(hero,320,925,420,420,heroKind,theme);picture(secondaryHero,770,925,370,370,'identity',art.secondary?.theme);}
  else if(hero){ctx.save();ctx.translate(540,cover?925:850);ctx.scale(pulse,pulse);ctx.shadowColor=accent+'60';ctx.shadowBlur=45;picture(hero,0,0,cover?520:450,heroKind==='portrait'?(cover?580:530):(cover?490:440),heroKind,theme);ctx.restore();}
  else{ctx.save();ctx.translate(535,800);for(let n=0;n<3;n++){ctx.strokeStyle=accent+(n===1?'90':'38');ctx.lineWidth=3;ctx.beginPath();ctx.ellipse(0,0,280,100+n*50,time*.12+n,0,Math.PI*2);ctx.stroke();}ctx.restore();}
  if(!cover){const words=String(beat.headline||'').split(' '),half=Math.ceil(words.length/2);for(let n=0;n<2;n++){const y=1050+n*95,x=70+Math.sin(time*.4+n)*6;rounded(x,y,850,76,15);ctx.fillStyle='#f5f6f7';ctx.fill();text(words.slice(n*half,(n+1)*half).join(' ').toUpperCase(),x+28,y+49,30,'#142131');}}
 }
 // One short title is the visual anchor; narration is not duplicated as a wall
 // of text. Captions are drawn from measured words, never estimated timings.
 let titleBottom=0;
 const title=String(beat.headline||art.subject||'').toUpperCase();
 if(cover&&clean){
  text('WACAPITAL · ACTUALIDAD',65,410,27,accent);
  titleBottom=block(title,65,1235,97,885,3);
 }
 else if(cover){
  text('LA NOTICIA, EN CONTEXTO',65,380,25,accent);
  const firstSentence=String(beat.voice||'').match(/^.*?[.!?](?:\s|$)/)?.[0],context=[o.contextBeat?.voice,firstSentence,beat.headline].find(s=>s&&s.length<=150)||beat.headline,proof=fit(context,37,795,4),height=68+proof.lines.length*(proof.size+8);rounded(65,430,885,height,22);ctx.fillStyle='#f6f7f5';ctx.fill();text('RESUMEN · '+String(source.name||'').toUpperCase(),94,468,18,'#485362',undefined,750);proof.lines.forEach((v,i)=>text(v,94,511+i*(proof.size+8),proof.size,'#142131'));
  titleBottom=block(title,65,1235,97,885,3);
 }
 else if(layout==='metric'){titleBottom=block(title,65,minimal?1110:1350,minimal?50:70,875,2);}
 else if(minimal){titleBottom=0;}
 else if(clean&&layout==='footage'){titleBottom=block(title,65,1390,31,875,2,'#d7e3ef');}
 else{titleBottom=block(title,65,1340+(1-entry)*22,78,875,2);}
 if(cue&&!poster&&(!minimal||!cover)){const cap=cue.words.map(w=>w.text).join(' ').toUpperCase(),lines=fit(cap,57,820,2);ctx.save();ctx.shadowColor='#000';ctx.shadowBlur=16;
  if(clean){let offset=0;ctx.font='850 '+lines.size+'px WaHeadline,Arial,sans-serif';ctx.textAlign='left';for(const[lineIndex,line]of lines.lines.entries()){const pieces=line.split(' ');let x=525-ctx.measureText(line).width/2;for(const word of pieces){const timing=cue.words[offset++],active=timing&&(o.wordTime??time)>=timing.start&&(o.wordTime??time)<timing.end,y=(minimal?1320:295)+lineIndex*(lines.size+10);ctx.strokeStyle='#03060ae0';ctx.lineWidth=7;ctx.lineJoin='round';ctx.strokeText(word,x,y);text(word,x,y,lines.size,active?accent:'#fff');x+=ctx.measureText(word+' ').width;}}}
  else lines.lines.forEach((v,i)=>text(v,525,295+i*(lines.size+10),lines.size,'#fff','center'));ctx.restore();}
 ctx.fillStyle=accent;ctx.fillRect(65,1480,Math.max(1,Math.min(885,885*(o.progress||0))),4);text(String(source.name||'').toUpperCase(),65,1518,19,'#9bafbf');
 if(logo)ctx.drawImage(logo,65,1552,48,48);text('@wacapital',132,1578,23);text('wastake.vercel.app',132,1607,18,'#afbecd');if(!minimal)text('MONTAJE EDITORIAL · VOZ IA',65,1648,14,'#8196a8');
 if(credit&&credit.license!=='Public domain')text('Foto: '+credit.author+' · '+credit.license+' · recorte',65,1674,12,'#8196a8');
 if(credit?.licenseUrl)text(String(credit.licenseUrl).replace('https://',''),65,1692,11,'#8196a8');
 if(o.resource&&(!minimal||o.resource.license!=='Pexels')){text(o.resource.author+' · '+o.resource.archiveLabel+' · '+o.resource.license,65,1712,11,'#8196a8');if(o.resource.license!=='Pexels')text('youtu.be/LAA0-vjTaNY · creativecommons.org/licenses/by/3.0',65,1730,11,'#8196a8');}
 if(art.demo){rounded(55,125,950,58,14);ctx.fillStyle='#111e';ctx.fill();text('PRUEBA · NOTICIA FICTICIA · DATOS SIMULADOS',80,165,25,'#fff');}
 return{layout,titleBottom,titleSize:78,footageShown:layout==='footage',cardTop:0,cardBottom:0};
}
