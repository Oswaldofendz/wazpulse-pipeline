import {esc} from './data-visuals.js';
import {editorialArt} from './editorial-art.js';
import {socialIllustration} from './social-layout.js';
import {artDirection} from './art-direction.js';
import {scenePlan} from './scene-plan.js';

export const NEWS_CAROUSEL='news-carousel-v4';
export const LEGACY_NEWS_CAROUSEL='news-carousel-v3';
const normal=value=>String(value||'').normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
const europePath='M160 268l51-38 39 10 15-49 43-13 20-52 31 5 7 51 33 18 39-11 20 34 47 2 39 30 54 9 28 48-37 29-21 55-40 3-26 44-34-7-8-52-39-28-29 14-13-35-46 3-22-34-44 14-13-45-39-1Z';
const russiaPath='M493 222l27-37 73-14 44-38 40 21 47-29 57 25 77 1 65 51-9 64-48 19-49-11-33 25-60-5-35 30-61-13-22-32-62-1-21-28Z';
const ukrainePath='M432 310l43-15 45 12 30-3 32 34-20 32-45-6-38 21-32-26-28-3Z';

// Original, source-bound editorial drawings. Maps are schematic and carry no
// territorial claims. The scene changes with the actual information on a slide.
export function newsArtwork(kit,index){
  const slide=kit.slides[index],source=kit.sourceTitle||kit.title,extract=kit.sourceExtract||'';
  if(kit.presentation===NEWS_CAROUSEL){
    const scene=kit.visualPlan?.scenes?.[index]||scenePlan({title:source,snippet:extract},kit)[index];
    return {kind:'ai',scene:scene.intent,actor:scene.actor};
  }
  const art=kit.editorialArt||kit.artDirection||artDirection({id:kit.storyId,title:source,snippet:extract});
  const value=normal(slide.title+' '+slide.body),whole=normal(source+' '+extract);
  const diplomacy=art.event==='negotiation'&&/europ/.test(whole)&&/russi|rusia/.test(whole)&&/ukrain|ucrania/.test(whole);
  if(diplomacy){
    const berlin=index>0&&/berlin/.test(value)&&/berlin/.test(whole);
    const accent=berlin?'#ffbd74':'#62d9ff',scene=berlin?'berlin-summit':'europe-negotiation-map';
    const drawing=berlin?
      '<g transform="translate(100 155)"><ellipse cx="400" cy="425" rx="380" ry="55" fill="#0005"/><path d="M65 122h670l-30-37H95Z" fill="#f3caa1"/><path d="M45 145h710v50H45z" fill="#97775c"/>'+[85,195,305,415,525,635].map(x=>'<path d="M'+x+' 200h60v205h-60z" fill="url(#stone)"/><path d="M'+(x-8)+' 200h76v16h-76zM'+(x-8)+' 394h76v19h-76z" fill="#d9b894"/>').join('')+'<path d="M35 416h730v28H35z" fill="#ccaa88"/><path d="M285 85V45h230v40M330 45V20h140v25" fill="#b99877"/><path d="M365 20l-20-32h38l20 32m24 0 20-32h-38l-20 32" fill="#d9ba94"/><path d="M135 330h530" stroke="#ffcb91" stroke-width="2" opacity=".4"/></g><text x="500" y="115" text-anchor="middle" fill="#ffcf9d" font-size="42" font-weight="800" letter-spacing="14">BERLÍN</text><g transform="translate(650 385) rotate(-9)"><rect width="230" height="165" rx="18" fill="#e7edf4"/><path d="M35 42h160m-160 29h140m-140 29h155" stroke="#657b92" stroke-width="11"/><path d="M35 133h75" stroke="#eb9b5d" stroke-width="9"/></g>':
      '<g transform="translate(10 10)"><path d="'+europePath+'" fill="url(#land)" stroke="#86d9ef" stroke-width="3"/><path d="'+russiaPath+'" fill="#253e69" stroke="#7189b6" stroke-width="3"/><path d="'+ukrainePath+'" fill="#ffbf74" stroke="#ffdeb1" stroke-width="4"/><path d="M325 285Q470 120 675 240" fill="none" stroke="#8ae4ff" stroke-width="5" stroke-dasharray="13 13"/><circle cx="325" cy="285" r="11" fill="#b8f4ff"/><circle cx="675" cy="240" r="11" fill="#b8f4ff"/><path d="M520 380v75m0 0h125" stroke="#ffda9d" stroke-width="3" fill="none"/><text x="225" y="445" fill="#b7f0ff" font-size="38" font-weight="800">EUROPA</text><text x="645" y="145" fill="#b6c8ee" font-size="38" font-weight="800">RUSIA</text><text x="655" y="468" fill="#ffdc9f" font-size="34" font-weight="800">UCRANIA</text></g>';
    return {kind:'editorial',scene,html:'<svg class="news-art" data-scene="'+scene+'" viewBox="70 70 870 530" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="'+(berlin?'Ilustración de Berlín, sede de la cumbre citada':'Mapa esquemático de Europa, Rusia y Ucrania; disposición a negociar')+'"><defs><radialGradient id="n-glow"><stop stop-color="'+(berlin?'#59412b':'#12485f')+'"/><stop offset="1" stop-color="#071322" stop-opacity="0"/></radialGradient><linearGradient id="land" x2="1" y2="1"><stop stop-color="#397e9f"/><stop offset="1" stop-color="#153c5e"/></linearGradient><linearGradient id="stone" x2="1"><stop stop-color="#b48a61"/><stop offset=".45" stop-color="#f4d4b0"/><stop offset="1" stop-color="#92704f"/></linearGradient></defs><ellipse cx="510" cy="330" rx="480" ry="310" fill="url(#n-glow)"/><g fill="none" stroke="'+accent+'" opacity=".10">'+[0,1,2,3].map(i=>'<ellipse cx="500" cy="330" rx="'+(220+i*80)+'" ry="'+(130+i*40)+'"/>').join('')+'</g><g font-family="Arial,Helvetica,sans-serif">'+drawing+'</g></svg>'};
  }
  if(index===0&&kit.mediaCredits)return {kind:'portraits',scene:'official-portraits'};
  if(art.priceMove&&index>0&&/refugio|oro digital/.test(value)&&/digital gold|oro digital|market hedge/.test(whole)){
    const label=art.subjects?.[0]?.label||art.priceMove.asset;
    return {kind:'editorial',scene:'asset-refuge-question',html:'<svg class="news-art" data-scene="asset-refuge-question" viewBox="0 0 1000 650" xmlns="http://www.w3.org/2000/svg" role="img" aria-label="El papel de '+esc(label)+' como refugio, en cuestión"><defs><linearGradient id="refuge-metal"><stop stop-color="#ffdf9e"/><stop offset="1" stop-color="#90602c"/></linearGradient></defs><ellipse cx="500" cy="550" rx="330" ry="35" fill="#0004"/><circle cx="310" cy="330" r="168" fill="url(#refuge-metal)" stroke="#ffe3ac" stroke-width="7"/><circle cx="310" cy="330" r="143" fill="none" stroke="#8d5a25" stroke-width="8"/><text x="310" y="355" text-anchor="middle" fill="#59350f" font-family="Arial" font-size="'+(label==='BTC'?150:52)+'" font-weight="900">'+esc(label==='BTC'?'₿':label)+'</text><path d="M690 115l170 60v128c0 160-170 250-170 250S520 463 520 303V175Z" fill="#162e44" stroke="#ff7c8c" stroke-width="7"/><path d="M685 115l-28 121 57 59-35 124" stroke="#ff7c8c" stroke-width="7" fill="none" opacity=".6"/><text x="690" y="410" text-anchor="middle" fill="#f4f8ff" font-family="Arial" font-size="200" font-weight="900">?</text></svg>'};
  }
  // Data/security details get their own diagram, never a repetition of the
  // cover. The diagram kind was selected from that slide's text.
  if(index>0&&!art.priceMove&&['data','phishing','verification','funds','breach','timeline'].includes(slide.visual))return {kind:'editorial',scene:slide.visual+'-'+index,html:socialIllustration(slide.visual,index,slide.title+' '+slide.body)};
  if(kit.editorialArt||index>0||art.priceMove){
    const svg=editorialArt({sourceTitle:source,title:kit.title,art},{index,text:slide.title+' '+slide.body}).replace('<rect width="1000" height="640" fill="url(#ed-bg)"/>','');
    return {kind:'editorial',scene:(art.event||slide.visual)+'-'+index,html:index%2?'<div class="art-angle">'+svg+'</div>':svg};
  }
  return {kind:'ai',scene:'generated-cover'};
}

export function newsFrame(kit,picture,index,platform){
  const slide=kit.slides[index],tall=platform==='tiktok',last=index===kit.slides.length-1;
  if(!slide||!['instagram','tiktok'].includes(platform))throw Error('Invalid news frame');
  const art=newsArtwork(kit,index),height=tall?1920:1350,down=kit.editorialArt?.priceMove?.direction==='down',up=kit.editorialArt?.priceMove?.direction==='up';
  const accent=down?'#ff4967':up?'#50edbc':index%2?'#ffbd74':'#70dfff';
  const stamp=new Date(kit.source.publishedAt).toISOString(),date=stamp.slice(8,10)+'/'+stamp.slice(5,7)+'/'+stamp.slice(0,4);
  const note=art.kind==='ai'?'Ilustración con IA':art.kind==='portraits'?'Montaje · Retratos oficiales · Torok / Wikimedia':'Ilustración editorial';
  const cue=!last?'Siguiente: '+kit.slides[index+1].title:slide.question||'';
  const visual=art.html||picture;
  return `<!doctype html><html lang="es" data-brand-layout="news-v3"><head><meta charset="utf-8"><meta http-equiv="Content-Security-Policy" content="default-src 'none'; img-src data:; style-src 'unsafe-inline'; script-src 'unsafe-inline'"><style>
  *{box-sizing:border-box}html,body{margin:0;width:1080px;height:${height}px;overflow:hidden;color:#f7f9ff;background:#07101d;font-family:Arial,Helvetica,sans-serif}body{background:radial-gradient(ellipse at ${index%2?'16% 60%':'85% 46%'},${down?'#3e1426':up?'#103c30':index%2?'#352a23':'#123147'},#07101d 72%)}.ambient{position:absolute;inset:0;background:linear-gradient(130deg,#76dfff08,transparent 35%,${accent}0a);pointer-events:none}.brand{position:absolute;left:190px;right:178px;top:${tall?153:79}px;display:flex;align-items:center;justify-content:space-between;font-weight:800;font-size:24px;letter-spacing:2px;color:${accent}}.progress{position:absolute;left:64px;right:178px;top:${tall?220:143}px;display:flex;gap:9px}.progress i{height:4px;flex:1;background:#ffffff21;border-radius:3px}.progress .on{background:${accent}}main{position:absolute;left:64px;top:${tall?260:177}px;width:838px;height:${tall?1250:1050}px}.chapter{font-size:21px;font-weight:800;letter-spacing:3px;color:${accent};margin:0 0 22px}.headline{height:${tall?245:205}px;width:100%}h1{font-size:${tall?94:82}px;font-weight:900;letter-spacing:-3px;line-height:1.02;margin:0;text-wrap:balance;overflow-wrap:break-word}.art-stage{position:absolute;left:-52px;top:${tall?310:265}px;width:950px;height:${tall?660:515}px;display:flex;align-items:center;justify-content:center}.art-stage>svg,.art-stage>img,.art-stage>.art-angle,.art-stage>.portrait-stage{width:100%;height:100%;object-fit:cover}.art-stage svg{width:100%;height:100%}.art-stage img{mask-image:linear-gradient(transparent,#000 10%,#000 83%,transparent);border-radius:28px}.art-stage>.art{position:relative!important;inset:auto!important}.art-angle{transform:scale(.94) rotate(-4deg)}.body{position:absolute;top:${tall?995:800}px;width:100%;height:${tall?160:145}px;border-left:4px solid ${accent};padding-left:22px}.body p{font-size:${tall?37:33}px;line-height:1.23;margin:0;color:#dfebf5;overflow-wrap:break-word}.cue{position:absolute;top:${tall?1180:963}px;height:72px;width:100%;font-size:26px;font-weight:700;line-height:1.2;color:${accent}}.cue p{margin:0}footer{position:absolute;left:64px;right:178px;top:${tall?1555:1240}px;border-top:1px solid #ffffff24;padding-top:16px;display:flex;justify-content:space-between;font-size:19px;line-height:1.5;color:#a5b7c8}.source{max-width:470px}.index{font-size:24px;color:${accent};font-weight:800}
  </style></head><body><div class="ambient"></div><header class="brand"><span>WA CAPITAL</span><span class="index">${index+1}/${kit.slides.length}</span></header><div class="progress">${kit.slides.map((_,i)=>'<i class="'+(i===index?'on':'')+'"></i>').join('')}</div><main><p class="chapter">${esc(index===0?'LA NOTICIA':slide.label||'EN CONTEXTO')}</p><div class="headline fit" data-min="60"><h1>${esc(slide.title)}</h1></div><div class="art-stage" data-scene="${esc(art.scene)}">${visual}</div>${slide.body?'<div class="body fit" data-min="31"><p>'+esc(slide.body)+'</p></div>':''}${cue?'<div class="cue fit" data-min="23"><p>'+esc(cue)+'</p></div>':''}</main><footer><span class="source">${esc(kit.source.name)} · ${esc(date)}<br>${esc(note)}</span></footer><script>document.fonts.ready.then(()=>{for(const box of document.querySelectorAll('.fit')){const node=box.firstElementChild;let size=parseFloat(getComputedStyle(node).fontSize);const min=Number(box.dataset.min);while((box.scrollHeight>box.clientHeight||box.scrollWidth>box.clientWidth)&&size>min){size=Math.max(min,size-.5);node.style.fontSize=size+'px';}}document.documentElement.dataset.fits=String([...document.querySelectorAll('.fit')].every(box=>box.scrollHeight<=box.clientHeight&&box.scrollWidth<=box.clientWidth));});</script></body></html>`;
}
