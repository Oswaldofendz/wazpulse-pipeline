import {digest} from './domain.js';
import {store} from './store.js';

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
 if(reason==='script-budget')body='Se alcanzó el límite de guiones de hoy del bot. El trabajo preparado está guardado.';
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
