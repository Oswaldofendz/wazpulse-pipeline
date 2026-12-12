import {digest} from './domain.js';
import {store} from './store.js';

export function videoRequestText(result){
 if(result.state==='source-fetch-pending')return'El RSS no incluye el texto completo. La solicitud está guardada: estoy recuperando el artículo original y volveré a intentarlo automáticamente.';
 if(result.delivery==='uncertain')return result.error==='video-delivery-unconfirmed'?'El vídeo está terminado. No se confirmó su entrega en Telegram; el archivo guardado se puede recuperar sin volver a generarlo.':'No se confirmó el aviso inicial de preparación. La solicitud está guardada para revisión; todavía no hay un vídeo terminado confirmado.';
 if(result.resumed)return'Vídeo reanudado. Se conservan la narración y las imágenes terminadas.';
 const special={disabled:'La creación de vídeo está desactivada temporalmente.','approval-required':'Abre la tarjeta original de esta noticia y pulsa su botón de vídeo.','source-detail-required':'Esta noticia necesita más datos para preparar el vídeo.','storage-paused':'El vídeo espera a que se libere espacio. El borrador se conserva.',blocked:'La preparación está detenida. El material terminado se conserva.',review:'Este vídeo ya está preparado y enviado en este chat.',approved:'Este vídeo ya está preparado y revisado en este chat.',rejected:'La edición anterior fue descartada. No se ha reemplazado.',existing:'La solicitud ya está guardada. El bot la está comprobando.'};
 if(result.scenes)return 'Vídeo añadido a la cola. Recibirás los avances en este chat.';
 if(special[result.state])return special[result.state];
 const stage={'motion-drafting':'preparando el borrador','motion-narration':'preparando el guion, la voz y los subtítulos','motion-images':'creando las imágenes de referencia','motion-clips':'creando escenas con movimiento','motion-wait':'esperando al generador','motion-encoding':'montando el vídeo','motion-rendering':'montando el vídeo',ready:'preparando el envío'}[result.state]||'comprobando su estado';
 if(['script-budget','voice-budget','alignment-budget','motion-daily-cap'].includes(result.error))return'El vídeo está guardado. Se está revisando una espera antigua para reanudarlo.';
 return 'El vídeo ya está en cola: '+stage+'.'+(Number.isInteger(result.clips_ready)&&result.clips_total?' Escenas: '+result.clips_ready+'/'+result.clips_total+'.':'');
}

export function videoPhase(reason,state=''){
 if(['review','approved','rejected','blocked'].includes(state))return state;
 if(['motion-encoding','motion-rendering'].includes(state))return'encoding';
 if(state==='ready')return'narration-ready';
 if(/script|guion/.test(reason||'')||/^script/.test(state))return'script';
 if(/align/.test(reason||'')||/^align/.test(state))return'alignment';
 if(/voice|speech/.test(reason||'')||/^voice/.test(state))return'voice';
 if(state==='motion-narration')return'script';
 if(/image/.test(reason||'')||state==='motion-images')return'images';
 return'clips';
}
export function videoProgressText({phase,reason,until,ready,total}){
 const titles={script:'Preparando el guion',voice:'Preparando la narración',alignment:'Sincronizando los subtítulos',images:'Creando imágenes de referencia',clips:'Creando escenas con movimiento',encoding:'Montando el vídeo','narration-ready':'Narración preparada'};
 let body={script:'El guion se prepara con los datos de la noticia.',voice:'Se prepara una narración continua en español.',alignment:'El bot está ajustando los subtítulos a las palabras del audio.',images:'Cada imagen se prepara para el contenido concreto de la noticia.',clips:'El bot está creando movimiento de personas y objetos a partir de las referencias.',encoding:'Las escenas y la narración se están uniendo en el vídeo vertical.','narration-ready':'La voz y los subtítulos están listos. Continúa la preparación del vídeo.'}[phase]||'El trabajo continúa.';
 if(['browser-rate-limit','browser-concurrency'].includes(reason))body='El servicio está limitando las aperturas simultáneas o su frecuencia. El material está guardado y se reintentará tras una espera breve.';
 else if(reason==='browser-provider-quota')body='El servicio de montaje indicó que agotó su tiempo gratuito. El guion, la voz y las escenas están guardados; no se volverán a generar.';
 else if(/retry-cooldown/.test(reason||''))body='Este paso falló varias veces y hará una pausa breve. Las otras noticias siguen en la cola y el material preparado se conserva.';
 else if(reason==='script-budget')body='Se alcanzó el límite de guiones de hoy del bot. El trabajo preparado está guardado.';
 else if(reason==='voice-budget')body='Se alcanzó el límite de locuciones o caracteres de hoy del bot. El guion está guardado.';
 else if(reason==='alignment-budget')body='Se alcanzó el límite de sincronizaciones de hoy del bot. El audio está guardado.';
 else if(reason==='motion-daily-cap')body='Se alcanzó el límite de vídeos nuevos de hoy del bot. El material preparado está guardado.';
 else if(/shared-gpu-quota|free-speech-quota|provider-quota/.test(reason||''))body='El proveedor indicó una cuota agotada. Las escenas y el audio terminados se conservan.';
 else if(/verification/.test(reason||''))body='No se pudo comprobar la cuenta del generador. El bot volverá a comprobarla automáticamente.';
 else if(reason)body='El generador todavía no confirmó este paso o está temporalmente indisponible. El material terminado se conserva.';
 const progress=Number.isInteger(ready)&&Number.isInteger(total)?`\nEscenas con movimiento listas: ${ready}/${total}.`:'';
 const retry=reason&&Number.isFinite(until)?'\nPróxima revisión: '+new Date(until).toISOString().replace('T',' ').slice(0,16)+' UTC.':'';
 return '🎬 Vídeo · '+(titles[phase]||'Preparando')+'\n\n'+body+progress+retry;
}
export function videoProgress(env,bot){
 const db=store(env.DB);
 return {async report(job,data){
  if(!job.draft_message||job.delivery!=='sent'||job.approved_at||job.file_id||job.message_id)return false;
  const text=videoProgressText(data),signature=await digest(text),key='video_progress:'+job.story_id,old=await db.first('SELECT value FROM runtime WHERE key=?',key);
  if(old&&JSON.parse(old.value).signature===signature)return true;
  try{await bot.edit(job.draft_message,text);await db.set(key,{signature,phase:data.phase,reason:data.reason||null,until:data.until||null});return true;}catch{return false;}
 }};
}
