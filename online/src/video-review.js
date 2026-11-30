import {Buffer} from 'node:buffer';
import {store} from './store.js';
import {shareOrigin,shareHeaders,shareSignature,matchesShareSignature,WEEK} from './share-x.js';
import {readBounded,telegram,network} from './io.js';

const route='/review/video';
const headers={...shareHeaders,'Content-Type':'text/html; charset=utf-8','Content-Security-Policy':"default-src 'none'; script-src 'self'; style-src 'unsafe-inline'; media-src blob:; connect-src 'self'; base-uri 'none'; frame-ancestors 'none'; form-action 'none'"};
async function material(env,id){
 const row=await store(env.DB).first("SELECT j.story_id,j.state,j.delivery,j.error,j.updated_at,j.duration,j.plan,COUNT(c.position) AS chunks,COALESCE(SUM(length(c.bytes)),0) AS size FROM video_jobs j JOIN video_chunks c ON c.story_id=j.story_id WHERE j.story_id=? AND (j.state='ready' OR j.state='blocked' AND j.delivery='uncertain') GROUP BY j.story_id",id);
 return row&&row.chunks>0&&row.size>=100&&row.size<=20000000?row:null;
}
const signature=(env,row,expires)=>shareSignature(env,['wacapital-video-review-v1',row.story_id,expires,row.updated_at,row.duration,row.chunks,row.size]);
export async function videoReviewUrl(env,id,now=Date.now()){
 if(!shareOrigin(env)||!env.ADMIN_TOKEN||!/^[a-f0-9]{32}$/.test(id))return null;
 const row=await material(env,id);if(!row)return null;
 const expires=now+WEEK;return shareOrigin(env)+route+'#'+[id,expires,await signature(env,row,expires)].join('.');
}
export async function notifyVideoAccess(env,id,{fetcher=fetch,now=Date.now}={}){
 const url=await videoReviewUrl(env,id,now());if(!url)return{state:'not-ready'};
 const db=store(env.DB),key='video_access_notice:'+id;
 if(!(await db.run('INSERT OR IGNORE INTO runtime(key,value) VALUES(?,?)',key,JSON.stringify({state:'sending',at:now()}))).meta?.changes)return{state:'already-notified'};
 try{
  const bot=telegram(env,network(fetcher));
  const sent=await bot.send('🎬 Tu vídeo está terminado y guardado.\n\nTelegram no confirmó el envío del MP4. Puedes abrirlo y descargarlo aquí, sin volver a generar las escenas. No se ha publicado en redes.',{inline_keyboard:[[{text:'Abrir y descargar vídeo',url}]]});
  await db.set(key,{state:'sent',at:now(),messageId:sent?.message_id||null});return{state:'notified'};
 }catch{await db.set(key,{state:'uncertain',at:now()});return{state:'notice-unconfirmed'};}
}
export async function videoReviewRequest(request,env,{now=Date.now}={}){
 const path=new URL(request.url).pathname;
 if(path===route&&request.method==='GET')return new Response(page,{headers});
 if(path===route+'/app.js'&&request.method==='GET')return new Response(client,{headers:{...shareHeaders,'Content-Type':'text/javascript; charset=utf-8'}});
 if(![route+'/data',route+'/file'].includes(path)||request.method!=='POST')return new Response('No encontrado',{status:404,headers:shareHeaders});
 const origin=shareOrigin(env),caller=request.headers.get('Origin');
 if(!origin||!env.ADMIN_TOKEN||!env.DB||caller&&caller!==origin)return new Response('No autorizado',{status:403,headers:shareHeaders});
 let input;try{input=JSON.parse(await readBounded(request,1024));}catch{return new Response('No autorizado',{status:403,headers:shareHeaders});}
 const {id,expires,sig}=input||{},instant=now();
 if(!/^[a-f0-9]{32}$/.test(id||'')||!Number.isSafeInteger(expires)||expires<=instant||expires>instant+WEEK||!/^[a-f0-9]{64}$/.test(sig||''))return new Response('Enlace inválido o caducado',{status:403,headers:shareHeaders});
 const row=await material(env,id);
 if(!row||!matchesShareSignature(await signature(env,row,expires),sig))return new Response('Material no disponible',{status:403,headers:shareHeaders});
 if(path.endsWith('/data')){
  const plan=JSON.parse(row.plan);return Response.json({title:plan.title,filename:'WaCapital-'+id.slice(0,8)+'.mp4',duration:row.duration,bytes:row.size,aiGenerated:true},{headers:shareHeaders});
 }
 const chunks=await store(env.DB).all('SELECT bytes FROM video_chunks WHERE story_id=? ORDER BY position',id),bytes=Buffer.concat(chunks.map(p=>Buffer.from(p.bytes)));
 if(bytes.length!==row.size||bytes.subarray(4,8).toString()!=='ftyp')return new Response('Material no disponible',{status:409,headers:shareHeaders});
 return new Response(bytes,{headers:{...shareHeaders,'Content-Type':'video/mp4','Content-Length':String(bytes.length),'Content-Disposition':'attachment; filename="WaCapital-'+id.slice(0,8)+'.mp4"'}});
}
const page='<!doctype html><html lang="es"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>WaCapital · Revisar vídeo</title><style>body{margin:0;background:#07121c;color:#f3f7ff;font:18px system-ui}[hidden]{display:none!important}main{max-width:640px;margin:auto;padding:24px}h1{font-size:28px}video{display:block;max-height:65vh;width:100%;background:#000}a{display:block;padding:16px;margin-top:20px;background:#62dcfb;color:#07121c;text-align:center;border-radius:12px;font-weight:700}small{display:block;margin:20px 0;color:#c4d0df}</style><main><p>WA CAPITAL</p><h1>Tu vídeo, listo para revisar</h1><p id="status" role="status">Cargando el vídeo guardado…</p><video id="video" controls playsinline hidden></video><a id="download" hidden>Descargar MP4</a><small>Escenas y narración generadas con IA. Revisa el contenido antes de publicarlo. Esta página no publica en redes. El enlace privado caduca en siete días.</small></main><script src="/review/video/app.js" defer></script></html>';
const client=`(()=>{const status=document.getElementById('status');async function load(){try{const parts=location.hash.slice(1).split('.');if(parts.length!==3)throw Error('missing');const payload={id:parts[0],expires:Number(parts[1]),sig:parts[2]};const post=s=>fetch('/review/video/'+s,{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify(payload),cache:'no-store',credentials:'omit',referrerPolicy:'no-referrer'});const data=await post('data');if(!data.ok)throw Error('expired');const info=await data.json();status.textContent=info.title;const file=await post('file');if(!file.ok)throw Error('file');const url=URL.createObjectURL(await file.blob()),video=document.getElementById('video'),download=document.getElementById('download');video.src=url;video.hidden=false;download.href=url;download.download=info.filename;download.hidden=false;addEventListener('pagehide',()=>URL.revokeObjectURL(url),{once:true});}catch{status.textContent='No se pudo abrir el vídeo. El enlace puede haber caducado. Vuelve a la tarjeta de la noticia en Telegram.';}}load();})();`;
