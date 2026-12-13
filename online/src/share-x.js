import {store} from './store.js';
import {network,telegram,readBounded,ServiceError} from './io.js';
import {selectedXText, xPublication} from './publication.js';

export const WEEK=7*86_400_000;
const encoder=new TextEncoder();
export const shareHeaders={'Cache-Control':'private, no-store','Referrer-Policy':'no-referrer','X-Content-Type-Options':'nosniff','X-Robots-Tag':'noindex, nofollow, noarchive','X-Frame-Options':'DENY'};
const headers=shareHeaders;
export const shareOrigin=env=>{
  try {const u=new URL(env.WORKER_ORIGIN);return u.protocol==='https:'&&u.hostname.endsWith('.workers.dev')&&u.pathname==='/'&&!u.search&&!u.hash?u.origin:null;}catch{return null;}
};
const origin=shareOrigin;
export async function shareSignature(env, fields) {
  const key=await crypto.subtle.importKey('raw',encoder.encode(env.ADMIN_TOKEN),{name:'HMAC',hash:'SHA-256'},false,['sign']);
  const value=fields.join('\n');
  return [...new Uint8Array(await crypto.subtle.sign('HMAC',key,encoder.encode(value)))].map(n=>n.toString(16).padStart(2,'0')).join('');
}
const signature=(env,id,expires,kind,cover,text)=>shareSignature(env,kind==='p'?['wacapital-share-x-pair-v1',id,expires,kind,...cover.files.map((f,i)=>i+'|'+f.file_id+'|'+f.filename),text]:['wacapital-share-x-v1',id,expires,kind,cover.file_id,text]);
export function matchesShareSignature(expected, actual) {
  let mismatch=0;
  for(let i=0;i<expected.length;i++)mismatch|=expected.charCodeAt(i)^actual.charCodeAt(i);
  return expected.length===actual.length&&!mismatch;
}
export async function shareXUrl(env,story,cover,kind='c',now=Date.now(),selectedText=null) {
  const base=origin(env),x=xPublication(story,selectedText);
  if(!base||!env.ADMIN_TOKEN||!x.ready||!cover?.file_id||!['c','l','p'].includes(kind)||kind==='p'&&(cover.files?.length!==2||cover.files.some(f=>!f.file_id||!f.filename)))return null;
  const expires=now+WEEK;
  const sig=await signature(env,story.id,expires,kind,cover,x.text);
  // The capability stays in the fragment, not query strings or request URLs.
  return base+'/share/x#'+[story.id,expires,kind,sig].join('.');
}
export function xButtons(x,shareUrl) {
  return {inline_keyboard:[...(shareUrl?[[{text:'Compartir en Twitter/X',url:shareUrl}]]:[]),
    ...(x.composeUrl?[[{text:shareUrl?'Abrir X solo con texto':'Abrir X · adjuntar portada',url:x.composeUrl}]]:[])]};
}
async function approvedPair(env,id,kind) {
  const db=store(env.DB),story=await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",id);
  if(!story)return null;
  let cover=kind==='c'||kind==='p'?await db.first("SELECT a.file_id,a.filename,(SELECT value FROM runtime WHERE key='channel_x_copy:'||j.story_id) AS x_copy FROM channel_assets a JOIN channel_jobs j ON j.story_id=a.story_id AND j.platform=a.platform WHERE a.story_id=? AND a.platform='x' AND a.position=0 AND j.state='approved' AND j.delivery='sent' AND length(a.file_id)>0",id):
    await db.first("SELECT a.file_id,a.filename FROM visual_assets a JOIN visual_jobs j ON j.story_id=a.story_id WHERE a.story_id=? AND a.position=0 AND j.state='approved' AND a.delivery='sent' AND length(a.file_id)>0",id);
  if(kind==='p'&&cover){const files=await db.all("SELECT position,file_id,filename FROM channel_assets WHERE story_id=? AND platform='x' ORDER BY position",id);if(files.length!==2||files.some((f,i)=>f.position!==i||!f.file_id))return null;cover={...cover,files};}
  const x=xPublication(story,selectedXText(cover?.x_copy));
  return cover&&x.ready?{story,cover,x}:null;
}
async function authorize(request,env,now) {
  if(!env.DB||!env.ADMIN_TOKEN||!origin(env))return null;
  const requestOrigin=request.headers.get('Origin');
  if(requestOrigin&&requestOrigin!==origin(env))return null;
  let body;
  try {body=JSON.parse(await readBounded(request,1024));}catch{return null;}
  const {id,expires,kind,sig}=body;
  if(!/^[a-f0-9]{32}$/.test(id||'')||!['c','l','p'].includes(kind)||!Number.isSafeInteger(expires)||expires<=now||expires>now+WEEK||!/^[a-f0-9]{64}$/.test(sig||''))return null;
  const pair=await approvedPair(env,id,kind);
  if(!pair)return null;
  const expected=await signature(env,id,expires,kind,pair.cover,pair.x.text);
  return matchesShareSignature(expected,sig)?pair:null;
}
export async function imageBytes(response) {
  if(!response.ok)throw new ServiceError('share-image-download',response.status);
  if(Number(response.headers.get('content-length')||0)>1_900_000)throw new ServiceError('share-image-size');
  const reader=response.body?.getReader();if(!reader)throw Error('Image unavailable');
  const chunks=[];let size=0;
  try {
    while(true){const {value,done}=await reader.read();if(done)break;size+=value.length;if(size>1_900_000){await reader.cancel();throw Error('Image too large');}chunks.push(value);}
  }finally{reader.releaseLock();}
  const bytes=new Uint8Array(size);let offset=0;
  for(const chunk of chunks){bytes.set(chunk,offset);offset+=chunk.length;}
  if(![137,80,78,71,13,10,26,10].every((n,i)=>bytes[i]===n)&&!(bytes[0]===255&&bytes[1]===216&&bytes[2]===255))throw new ServiceError('share-image-format');
  return bytes;
}
export async function shareXRequest(request,env,{fetcher=fetch,now=Date.now}={}) {
  const path=new URL(request.url).pathname;
  if(path==='/share/x'&&request.method==='GET')return new Response(page,{headers:{...headers,'Content-Type':'text/html; charset=utf-8','Permissions-Policy':'web-share=(self)','Content-Security-Policy':"default-src 'none'; script-src 'self'; style-src 'unsafe-inline'; img-src blob:; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'"}});
  if(path==='/share/x/app.js'&&request.method==='GET')return new Response(client,{headers:{...headers,'Content-Type':'text/javascript; charset=utf-8'}});
  if(!(path==='/share/x/data'||/^\/share\/x\/image(?:\/[01])?$/.test(path))||request.method!=='POST')return new Response('No encontrado',{status:404,headers});
  let stage='authorize';
  try {
    const pair=await authorize(request,env,now());
    if(!pair)return new Response('Enlace no válido o caducado. Recupera el material aprobado desde Telegram.',{status:401,headers});
    const files=pair.cover.files||[pair.cover];
    if(path.endsWith('/data'))return Response.json({text:pair.x.text,weightedLength:pair.x.weightedLength,filename:pair.cover.filename,images:files.map((f,index)=>({filename:f.filename,index})),composeUrl:pair.x.composeUrl},{headers});
    const file=files[Number(/\/([01])$/.exec(path)?.[1]||0)];if(!file)return new Response('Imagen no disponible',{status:404,headers});
    stage='file-lookup';
    const target=await telegram(env,network(fetcher)).download(file.file_id);
    stage='file-download';
    const response=await fetcher(target,{redirect:'manual',signal:AbortSignal.timeout(15_000)});
    stage='image-read';
    const bytes=await imageBytes(response);return new Response(bytes,{headers:{...headers,'Content-Type':bytes[0]===255?'image/jpeg':'image/png'}});
  }catch(error){
    if(env.DB)await store(env.DB).set('share_x_last_error',{at:now(),stage,category:error instanceof ServiceError?error.service:'unavailable',status:error instanceof ServiceError?error.status:0}).catch(()=>{});
    return new Response('No se pudo cargar el material. Inténtalo de nuevo.',{status:503,headers});
  }
}

const page=`<!doctype html><html lang="es"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>WaCapital · Compartir en X</title><style>
*{box-sizing:border-box}body{margin:0;background:#090f17;color:#eef5fa;font:17px/1.5 -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif}main{max-width:560px;margin:auto;padding:28px 20px 48px}.brand{color:#80ead0;font-weight:800;letter-spacing:2px;font-size:14px}h1{font-size:29px;line-height:1.15;margin:15px 0}p{color:#b9c9d8}#text{white-space:pre-wrap;background:#142231;padding:18px;border:1px solid #2b4355;border-radius:14px;margin:20px 0 8px}#previews{display:grid;gap:8px}#previews img{min-width:0;margin:18px 0}#count{color:#80ead0;font-size:14px}img{display:block;width:100%;border-radius:14px;margin:18px 0}button,a.button{display:block;width:100%;padding:15px 12px;border:1px solid #3c5568;border-radius:12px;color:#eef5fa;background:#152638;font:inherit;font-size:16px;line-height:1.3;font-weight:600;text-align:center;text-decoration:none;margin:10px 0;cursor:pointer;min-height:50px}button.primary{background:#80ead0;color:#0b211d;border:0;font-weight:800}button:disabled{opacity:.5;cursor:wait}.small{font-size:14px}.muted{color:#b9c9d8}details{border-top:1px solid #2b4355;margin-top:24px;padding-top:18px}summary{cursor:pointer;font-weight:600}[hidden]{display:none!important}#status{min-height:28px}#retry{width:auto}
</style><script src="/share/x/app.js" defer></script></head><body><main><div class="brand">WACAPITAL</div><h1>Tu publicación, lista para llevar a X</h1><p>Compartir abre el menú del móvil. Elige X y revisa que lleguen el texto y todas las imágenes antes de publicar.</p><div id="status" role="status" aria-live="polite">Cargando el material aprobado…</div><button id="retry" hidden>Volver a cargar</button><section id="material" hidden><div id="text"></div><div id="count"></div><button class="primary" id="share" disabled>Compartir texto e imagen</button><div id="previews"><img id="cover" alt="Portada aprobada de esta publicación"><img id="cover2" alt="Segunda imagen aprobada" hidden></div><p class="small" id="hint">En iPhone, si no aparece X o falla compartir, abre esta página en Safari desde el menú de Telegram. En Android, prueba Chrome.</p><details><summary>Si X no recibe ambas cosas</summary><p class="small">Puedes copiar el texto y compartir solo la imagen. Si X deja el texto vacío, pégalo en su borrador.</p><button id="copy">Copiar texto</button><button id="imageShare">Compartir solo la imagen</button><a class="button" id="save" download>Guardar portada</a><a class="button" id="save2" hidden>Guardar segunda imagen</a><a class="button" id="openX" target="_blank" rel="noreferrer noopener">Abrir X con el texto</a><p class="small">Si la imagen se abre en una pestaña en iPhone, mantenla pulsada para guardarla en Fotos y adjúntala desde X.</p></details><p class="small muted">Este enlace contiene material privado aprobado y caduca en siete días. No se añade al tuit. Esta página no publica por ti.</p></section></main></body></html>`;

export const shareClient=`'use strict';
const $=id=>document.getElementById(id),status=$('status');
let files=[],data=null,blobUrls=[];
const parts=location.hash.slice(1).split('.');
const credentials={id:parts[0],expires:Number(parts[1]),kind:parts[2],sig:parts[3]};
async function post(path){const r=await fetch(path,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(credentials),cache:'no-store',credentials:'omit',redirect:'error'});if(!r.ok)throw Error(r.status===401?'Este enlace ha caducado o el material ya no está aprobado. Recupéralo desde Telegram.':'No se pudo cargar el material. Comprueba la conexión y vuelve a cargar.');return r;}
const complete=()=>data&&files.length===(data.images?.length||1);
const canShare=text=>Boolean(complete()&&navigator.share&&navigator.canShare&&navigator.canShare(text?{files,text:data.text}:{files}));
async function load(){
 $('retry').hidden=true;status.textContent='Cargando el material aprobado…';$('share').disabled=true;$('imageShare').disabled=true;$('material').hidden=true;files=[];data=null;blobUrls.forEach(u=>URL.revokeObjectURL(u));blobUrls=[];
 for(const id of['cover','cover2','save','save2'])$(id).hidden=true;
 try{
  data=await(await post('/share/x/data')).json();const images=data.images||[{filename:data.filename,index:0}];if(![1,2].includes(images.length))throw Error('Número de imágenes no válido.');
  $('text').textContent=data.text;$('count').textContent=data.weightedLength+'/280 caracteres ponderados';$('openX').href=data.composeUrl;$('material').hidden=false;$('previews').style.gridTemplateColumns=images.length===2?'1fr 1fr':'1fr';
  for(let i=0;i<images.length;i++){
   const blob=await(await post(i?'/share/x/image/'+i:'/share/x/image')).blob(),file=new File([blob],images[i].filename,{type:blob.type||'image/png'}),url=URL.createObjectURL(file);files.push(file);blobUrls.push(url);
   const cover=$(i?'cover2':'cover'),save=$(i?'save2':'save');cover.src=url;cover.hidden=false;save.hidden=false;save.href=url;save.download=file.name;save.textContent=images.length===2?'Guardar imagen '+(i+1):'Guardar portada';
  }
  $('share').textContent=files.length===2?'Compartir texto y 2 imágenes':'Compartir texto e imagen';$('imageShare').textContent=files.length===2?'Compartir solo las 2 imágenes':'Compartir solo la imagen';$('share').disabled=!canShare(true);$('imageShare').disabled=!canShare(false);
  status.textContent=canShare(true)?'Listo. Elige X y comprueba que lleguen el texto y '+(files.length===2?'las dos imágenes.':'la imagen.'):'Este navegador no permite compartir todos los archivos. Abre la página en Safari o Chrome, o guarda las imágenes y copia el texto.';
  if(!canShare(true))document.querySelector('details').open=true;
 }catch(e){$('material').hidden=!data;if(data)document.querySelector('details').open=true;status.textContent=data?.images?.length===2?'No se pudieron cargar las dos imágenes. Vuelve a cargar antes de compartir.':e.message;$('retry').hidden=false;}
}
async function share(onlyImage){
 if(!complete())return;
 if(!canShare(!onlyImage)){status.textContent='Abre esta página en Safari o Chrome, o guarda todas las imágenes.';return;}
 try{const result=navigator.share(onlyImage?{files}:{files,text:data.text});$('share').disabled=true;$('imageShare').disabled=true;await result;status.textContent='Revisa el borrador en X y comprueba texto y '+(files.length===2?'las dos imágenes.':'la imagen.')+' Desde aquí no podemos confirmar una publicación.';}
 catch(e){status.textContent=e.name==='AbortError'?'Compartir cancelado. Puedes volver a intentarlo.':'No se pudo compartir. Copia el texto y guarda todas las imágenes.';document.querySelector('details').open=true;}
 finally{$('share').disabled=!canShare(true);$('imageShare').disabled=!canShare(false);}
}
$('share').addEventListener('click',()=>share(false));$('imageShare').addEventListener('click',()=>share(true));$('retry').addEventListener('click',load);
$('copy').addEventListener('click',async()=>{try{await navigator.clipboard.writeText(data.text);status.textContent='Texto copiado. Si hace falta, pégalo en el borrador de X.';}catch{const range=document.createRange();range.selectNodeContents($('text'));const selection=window.getSelection();selection.removeAllRanges();selection.addRange(range);status.textContent='Mantén pulsado el texto seleccionado y elige Copiar.';}});
load();`;
const client=shareClient;
