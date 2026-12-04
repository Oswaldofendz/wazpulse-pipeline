const clean=value=>String(value||'').replace(/<[^>]*>/g,' ').replace(/[\u0000-\u001f]/g,' ').replace(/\s+/g,' ').trim();
const normal=value=>clean(value).toLowerCase().replace(/[^\p{L}\p{N}]+/gu,'');
export const VIDEO_VERSION='news-video-v1';
export function videoPlan(kit){
  if(kit.quality?.ready===false||!Array.isArray(kit.slides)||kit.slides.length<2)throw Error('video-source-detail');
  const candidates=kit.slides.map((slide,index)=>{
    const title=clean(slide.title),body=clean(slide.body);
    if(!title||/#|https?:\/\//.test(title+' '+body))throw Error('video-copy');
    const text=title.replace(/[.!?]$/,'')+'.'+(body&&normal(body)!==normal(title)?' '+body.replace(/([^.?!])$/,'$1.'):'');
    return {index,title,text};
  });
  let scenes=candidates.length>3?[candidates[0],candidates[1],candidates.at(-1)]:candidates;
  const size=items=>items.reduce((sum,item)=>sum+item.text.length,0);
  const words=items=>items.map(item=>item.text).join(' ').split(/\s+/).length;
  if((size(scenes)>640||words(scenes)>85)&&scenes.length>2)scenes=[scenes[0],scenes.at(-1)];
  if(size(scenes)>640||words(scenes)>85)throw Error('video-copy-too-long');
  return {version:VIDEO_VERSION,title:scenes[0].title,scenes,characters:size(scenes),words:words(scenes),width:1080,height:1920,fps:30,maxSeconds:45,voice:'javier',source:kit.source,caption:kit.tiktok?.caption||kit.title};
}
