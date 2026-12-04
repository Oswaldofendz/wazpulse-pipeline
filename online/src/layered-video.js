// Self-contained canvas composition, also injected into the isolated encoder.
// Every panel contains the supplied moving news footage; no stock icons,
// invented charts, downloaded decorations or generated on-image text.
export function drawLayeredNewsFrame(ctx,shot,{crop,focalX=.55,time=0,index=0,zoom=1}){
 const width=1080,height=1920;
 ctx.fillStyle='#071d24';ctx.fillRect(0,0,width,height);
 const light=ctx.createRadialGradient(960,100,20,650,600,1500);light.addColorStop(0,'#bf9e5e66');light.addColorStop(.45,'#34564c44');light.addColorStop(1,'#03121800');ctx.fillStyle=light;ctx.fillRect(0,0,width,height);
 ctx.fillStyle='#efd39609';ctx.beginPath();ctx.moveTo(1000,0);ctx.lineTo(120+28*Math.sin(time*.15),1920);ctx.lineTo(630+25*Math.sin(time*.15),1920);ctx.closePath();ctx.fill();
 const sw=shot.width*crop.width,sh=shot.height*crop.height,landscape=sw/sh>1.2,w=landscape?860:820,h=landscape?710:1010,cy=landscape?1020:940;
 const entry=1-Math.pow(1-Math.min(1,Math.max(0,time)/.35),3),tilt=[-.025,.022,-.018,.028,-.02][index%5]+Math.sin(time*.6)*.003;
 ctx.save();ctx.translate(510,cy+(1-entry)*24);ctx.rotate(tilt);ctx.scale(.975+.025*entry,.975+.025*entry);
 ctx.shadowColor='#00000070';ctx.shadowBlur=30;ctx.shadowOffsetY=20;ctx.fillStyle='#e7dcc1';ctx.beginPath();ctx.roundRect(-w/2-13,-h/2-13,w+26,h+26,15);ctx.fill();ctx.shadowBlur=0;ctx.shadowOffsetY=0;
 ctx.save();ctx.beginPath();ctx.rect(-w/2,-h/2,w,h);ctx.clip();
 const scale=Math.max(w/sw,h/sh)*zoom,dw=sw*scale,dh=sh*scale;
 ctx.drawImage(shot,shot.width*crop.x,shot.height*crop.y,sw,sh,-w/2+(w-dw)*focalX,-h/2+(h-dh)*.5,dw,dh);
 ctx.restore();ctx.restore();
 return{left:510-w/2,right:510+w/2,top:cy-h/2,bottom:cy+h/2};
}
