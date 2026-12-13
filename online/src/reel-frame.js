// Footage fills the screen. Text stays left of the platform controls and above
// its caption/navigation area; the source is visible without competing titles.
export function drawNewsReelFrame(ctx,shot,{crop={x:0,y:0,width:1,height:1},focalX=.5,zoom=1}={}){
 const sw=shot.width*crop.width,sh=shot.height*crop.height,scale=Math.max(1080/sw,1920/sh)*zoom,w=sw*scale,h=sh*scale;
 ctx.fillStyle='#0a1018';ctx.fillRect(0,0,1080,1920);ctx.drawImage(shot,shot.width*crop.x,shot.height*crop.y,sw,sh,(1080-w)*focalX,(1920-h)*.5,w,h);
 return{left:0,top:0,right:1080,bottom:1920};
}
