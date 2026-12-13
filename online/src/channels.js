import{createNewsContext,needsNewsContext}from'./news-context.js';
import{spanishEditorialReady}from'./headline-language.js';
import {store} from './store.js';
import {network, telegram, ServiceError} from './io.js';
import {visualBrief, visualHtml, visualDimensions, selectedXText, xDraftOptions, xPublication} from './publication.js';
import {socialKit, socialKitV2, socialHtml, socialDimensions} from './social.js';
import {createImages} from './image-providers.js';
import {createStorage} from './storage.js';
import {shareXUrl,xButtons} from './share-x.js';
import {shareTikTokUrl} from './share-tiktok.js';
import {FAST_EDITORIAL_PROVIDER,ORIGINAL_HEADLINE_PROVIDER} from './fast-editorial.js';
import {SOURCE_BRIEF_PROVIDER} from './source-briefs.js';
import {draftTikTok} from './tiktok-content.js';
import {NEWS_CAROUSEL} from './news-layout.js';
import {createCarouselImages,ensureCarouselSchema} from './carousel-images.js';
import{digest}from'./domain.js';
import {SCENE_VERSION} from './scene-plan.js';
import{createXPairImages,xPairHtml,xPairFormatKey,xPairControlKey,isXPair}from'./x-pair.js';

const platforms={x:'Twitter/X',i:'Instagram',t:'TikTok'};
const names={x:'x',i:'instagram',t:'tiktok'};
const codes={x:'x',instagram:'i',tiktok:'t'};
const xCopyKey = id => 'channel_x_copy:' + id;
const tiktokControlKey = id => 'channel_review_control:'+id+':tiktok';
const jobWithCopy = "SELECT j.*, (SELECT value FROM runtime WHERE key='channel_x_copy:'||j.story_id AND j.platform='x') AS x_copy,(SELECT value FROM runtime WHERE key='channel_x_revision:'||j.story_id AND j.platform='x') AS x_revision,(SELECT value FROM runtime WHERE key='channel_x_format:'||j.story_id AND j.platform='x') AS x_format, COALESCE((SELECT value FROM runtime WHERE key='channel_social_kit:'||j.story_id||':'||j.platform),(SELECT value FROM runtime WHERE key='channel_social_kit:'||j.story_id AND j.platform!='x')) AS social_kit FROM channel_jobs j";
const xRevision=job=>{try{const n=JSON.parse(job?.x_revision||'0');return Number.isSafeInteger(n)&&n>0?n:0;}catch{return 0;}};
const xPrepareButtons=(id,choices)=>choices.map(option=>[{text:choices.length===1?'Preparar portada':'Portada · '+option.label,callback_data:'gen'+option.code+':'+id},{text:choices.length===1?'Doble imagen':'Doble · '+option.label,callback_data:'pair'+option.code+':'+id}]);
const xForJob = (story, job) => xPublication(story, selectedXText(job.x_copy));
const kitForJob = (story,job) => socialKit({...story,social_kit:job.social_kit});
export function imageWaitNotice(result,platform){
  const kind=result.waitKind||'provider-unavailable',titles={'internal-cap':'Límite temporal de solicitudes',unconfirmed:'Comprobando una imagen','provider-quota':'Cuota de un proveedor agotada','provider-unavailable':'Reintentando la generación'};
  const descriptions={'internal-cap':'Se alcanzó un límite de intentos del bot. Las imágenes terminadas están guardadas.',unconfirmed:'Un generador no confirmó el resultado. Las imágenes terminadas están guardadas; los respaldos se comprueban por separado.','provider-quota':'Un proveedor indicó que agotó su cuota. Los respaldos todavía no han completado las imágenes que faltan.','provider-unavailable':'Un generador está tardando o no responde. Las imágenes terminadas están guardadas.'};
  const progress=result.progress?`\nImágenes listas: ${result.progress.ready}/${result.progress.total}.`:'';
  const retry=Number.isFinite(result.retryAt)?'\nPróxima revisión automática: '+new Date(result.retryAt).toISOString().replace('T',' ').slice(0,16)+' UTC.':'';
  return '⏳ '+platform+' · '+titles[kind]+'\n\n'+descriptions[kind]+progress+retry;
}
export function newsCard(story) {
  const e=JSON.parse(story.editorial);
  const date=new Date(story.published_at).toLocaleDateString('es-ES',{timeZone:'UTC',day:'2-digit',month:'short'});
  if(e.provider==='owner-test-es')return['🧪 PRUEBA · '+story.source,e.headline,date+' · '+new Date(story.published_at).toISOString().slice(11,16)+' UTC'].join('\n\n');
  if(e.provider===ORIGINAL_HEADLINE_PROVIDER)return['📰 TITULAR ORIGINAL · '+story.source,e.headline,'Traducción pendiente · '+date+' · '+new Date(story.published_at).toISOString().slice(11,16)+' UTC'].join('\n\n');
  if (e.provider === FAST_EDITORIAL_PROVIDER) {
    const time = new Date(story.published_at).toISOString().slice(11, 16);
    return ['🚨 ÚLTIMA HORA · ' + story.source, e.headline, date + ' · ' + time + ' UTC'].join('\n\n');
  }
  if(e.provider===SOURCE_BRIEF_PROVIDER)return['📰 NOTICIA RECIENTE · '+story.source,e.headline,date+' · '+new Date(story.published_at).toISOString().slice(11,16)+' UTC'].join('\n\n');
  return ['📰 '+e.headline,story.source+' · '+date+(e.marketSnapshot?' · '+new Date(e.marketSnapshot.at).toISOString().slice(11,16)+' UTC':'')].join('\n\n');
}
export function newsButtons(id) {
  return {inline_keyboard:[[{text:'Twitter',callback_data:'pickx:'+id},
    {text:'TikTok',callback_data:'pickt:'+id},{text:'Instagram',callback_data:'picki:'+id}],
    [{text:'Video',callback_data:'vid:'+id},{text:'Descartar',callback_data:'reject:'+id}]]};
}
function draftText(story,platform,xCopy=null,savedKit=null) {
  const kit=savedKit||socialKit(story);
  const choices=xCopy ? (xCopy.selected ? xCopy.options.filter(option => option.code === xCopy.selected) : xCopy.options) : [];
  const xText=choices.length ? choices.map(option => {
    const x=xPublication(story,option.text);
    return option.label+'\n'+x.text+'\n'+x.weightedLength+'/280 caracteres ponderados';
  }).join('\n\n') : kit.x.text+'\n\n'+kit.x.weightedLength+'/280 caracteres ponderados';
  const body=platform==='x' ? xText+(xCopy?.visualSubjects?'\n\nDoble imagen: '+xCopy.visualSubjects.join(' + ')+'.':'')+'\n\nElige texto y formato: portada o dos imágenes complementarias para adjuntar juntas en X.' :
    kit[platform].caption+'\n\n'+(kit.quality?.ready===false?'El guion necesita más contexto o una redacción más breve. Pulsa «Completar guion» para prepararlo con el titular y el extracto guardados.':kit.slides.length+' láminas:\n'+kit.slides.map((s,i)=>(i+1)+'. '+s.title+'\n'+s.body).join('\n\n'));
  const text=['📝 Borrador · '+platforms[codes[platform]],body,
    ...(platform==='x'?['Fuente: '+story.source_url]:[]),
    'Fecha original: '+kit.source.publishedAt.slice(0,10),
    platform==='tiktok'?'Formato: carrusel vertical 1080 × 1920; no vídeo.':platform==='instagram'?'Formato: 1080 × 1350.':'',
    JSON.parse(story.editorial).marketSnapshot?'Base: cotizaciones guardadas con hora de corte. Revisa precios y fecha antes de publicar.':'Base: titular y extracto. Revisa la fuente. No publica en redes.'].filter(Boolean).join('\n\n');
  // Telegram's limit is explicit; preserve complete copy in the on-demand file
  // rather than silently cutting a sentence to fit a chat bubble.
  return text.length<=3900?text:null;
}
export function createChannels(env,{fetcher=fetch,now=Date.now,render,generate}={}) {
  const db=store(env.DB),bot=telegram(env,network(fetcher));
  const images=createImages(env,{fetcher,now,generate}),revisedImages=createImages(env,{fetcher,now,generate,cache:'carousel'}),storage=createStorage(env,{fetcher,now});
  const carouselImages=createCarouselImages(env,{fetcher,now,generate});
  const pairImages=createXPairImages(env,{fetcher,now,generate});
  const getJob=(id,p)=>db.first(jobWithCopy+' WHERE j.story_id=? AND j.platform=?',id,p);
  const enabled=()=>env.MEDIA_ENABLED==='true'&&env.PIPELINE_ENABLED==='true';
  async function currentDraftKit(story,job){
    const prior=kitForJob(story,job);
    if(prior.marketSnapshot||prior.presentation===NEWS_CAROUSEL)return prior;
    const saved=await db.first('SELECT COUNT(*) AS n FROM channel_assets WHERE story_id=? AND platform=?',job.story_id,job.platform);
    if(saved.n)return prior; // Never mix new and old compositions in one album.
    const kit=socialKitV2(story,{platform:job.platform});
    job.social_kit=JSON.stringify(kit);
    await db.set('channel_social_kit:'+job.story_id+':'+job.platform,kit);
    return kit;
  }
  async function edit(job,text,buttons) {
    if(!job.draft_message)return false;
    // Editing an existing message is safe to repeat; sending an upload is not.
    try {await bot.edit(job.draft_message,text,buttons);return true;}
    catch{return false;}
  }
  async function editCoverButtons(cover, buttons) {
    if (!cover?.message_id) return true;
    try { await bot.buttons(cover.message_id, buttons); return true; }
    catch { return false; }
  }
  async function tiktokControl(job,text,buttons,{create=true}={}) {
    const pair=isXPair(job);if((job.platform!=='tiktok'&&!pair)||!['review','approved'].includes(job.state)||job.delivery!=='sent')return null;
    const story=await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",job.story_id);
    if(!story)return null;
    const assets=await db.all("SELECT position,file_id,message_id FROM channel_assets WHERE story_id=? AND platform=? ORDER BY position",job.story_id,job.platform);
    const count=pair?2:kitForJob(story,job).slides.length;
    if(assets.length!==count||assets.some((a,i)=>a.position!==i||!a.file_id||!Number.isSafeInteger(Number(a.message_id))||Number(a.message_id)<=0))return null;
    const albumMessage=String(assets.at(-1).message_id),key=pair?xPairControlKey(job.story_id):tiktokControlKey(job.story_id);
    const row=await db.first('SELECT value FROM runtime WHERE key=?',key);
    if(row){
      let saved;try{saved=JSON.parse(row.value);}catch{return {updated:false,uncertain:true};}
      if(saved.state!=='sent'||saved.albumMessage!==albumMessage||!Number.isSafeInteger(Number(saved.messageId))||Number(saved.messageId)<=0)return {updated:false,uncertain:true};
      return {messageId:saved.messageId,updated:await edit({draft_message:saved.messageId},text,buttons)};
    }
    if(!create)return null;
    // A group cannot carry sendMediaGroup reply_markup. Send one small, silent
    // control reply after its confirmed last image. Never resend an ambiguous send.
    const claim=await db.run('INSERT OR IGNORE INTO runtime(key,value) VALUES(?,?)',key,JSON.stringify({state:'sending',albumMessage,at:now()}));
    if(!claim.meta?.changes)return {updated:false,uncertain:true};
    try{
      const sent=await bot.send(text,buttons,{replyTo:Number(albumMessage),silent:true});
      if(!Number.isSafeInteger(sent?.message_id)||sent.message_id<=0)throw new ServiceError('telegram-control');
      const saved={state:'sent',albumMessage,messageId:String(sent.message_id),at:now()};
      await db.set(key,saved);return {messageId:saved.messageId,updated:true};
    }catch{await db.set(key,{state:'uncertain',albumMessage,at:now()});return {updated:false,uncertain:true};}
  }
  async function refreshReview(id,platform) {
    const job=await getJob(id,platform);
    if(!job||platform!=='tiktok'||!['review','approved'].includes(job.state)||job.delivery!=='sent')return {state:'not-editable',updated:false};
    if(job.state==='approved')return {state:'approved',updated:await refreshTikTok(id)};
    const story=await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",id);
    if(!story)return {state:'approval-required',updated:false};
    return await showReview(job,story);
  }
  async function showReview(job,story) {
    job=await getJob(job.story_id,job.platform);
    if(job?.state!=='review'||job.delivery!=='sent')return;
    const x=job.platform==='x'?xForJob(story,job):null;
    const pair=isXPair(job);
    const kit=x?null:kitForJob(story,job);
    const approveLabel=x?'Aprobar y compartir en X':job.platform==='tiktok'?'Aprobar y compartir en TikTok':'Aprobar versión final';
    const approval={text:approveLabel,callback_data:'ok'+codes[job.platform]+':'+job.story_id};
    const success=await edit(job,'✅ '+platforms[codes[job.platform]]+' · Listo para revisar\n\n'+(job.platform==='x'?x.text+'\n\n'+x.weightedLength+'/280 caracteres ponderados.':kit[job.platform].caption)+
      (x?'\n\nRevisa el texto y '+(pair?'las dos imágenes':'la portada')+'. Pulsa «Aprobar y compartir en X» para habilitar los botones de compartir.':'\n\nRevisa el grupo de '+kit.slides.length+' láminas recibido. Aprobar confirma el material; no publica.'),
      {inline_keyboard:[[approval],[{text:'Video',callback_data:'vid:'+job.story_id}],[{text:'Descartar',callback_data:'cancel'+codes[job.platform]+':'+job.story_id}]]});
    const cover=x&&!pair?await db.first("SELECT message_id FROM channel_assets WHERE story_id=? AND platform='x' AND position=0 AND length(file_id)>0",job.story_id):null;
    const imageSuccess=await editCoverButtons(cover,{inline_keyboard:[[approval]]});
    const control=job.platform==='tiktok'?await tiktokControl(job,'✅ TikTok · '+kit.slides.length+' láminas listas\n\n'+kit.title+'\n\nRevisa el carrusel de arriba. Aprueba para abrir el envío a TikTok; no publica automáticamente.',{inline_keyboard:[[approval],[{text:'Video',callback_data:'vid:'+job.story_id}],[{text:'Ver texto y fuente',callback_data:'infot:'+job.story_id},{text:'Descartar',callback_data:'cancelt:'+job.story_id}]]}):pair?await tiktokControl(job,'✅ Twitter/X · Doble imagen lista\n\n'+x.text+'\n\nRevisa las dos imágenes de arriba. Aprobar habilita compartir; no publica.',{inline_keyboard:[[approval],[{text:'Descartar',callback_data:'cancelx:'+job.story_id}]]}):null;
    const complete=control?control.updated:success&&imageSuccess;
    const saved=await db.run("UPDATE channel_jobs SET error=? WHERE story_id=? AND platform=? AND state='review'",
      control?.uncertain?'review-control-unconfirmed':complete?null:'review-edit-pending',job.story_id,job.platform);
    if(x&&!saved.meta?.changes)await refreshX(job.story_id);
    if(job.platform==='tiktok'&&!saved.meta?.changes)await refreshTikTok(job.story_id);
    return {state:'review',updated:Boolean(control?.updated),messageId:control?.messageId||null};
  }
  async function refreshX(id) {
    const job=await getJob(id,'x');
    if(job?.state!=='approved'||job.delivery!=='sent')return false;
    const story=await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",id);
    const cover=await db.first("SELECT file_id,filename,message_id FROM channel_assets WHERE story_id=? AND platform='x' AND position=0 AND length(file_id)>0",id);
    if(!story||!cover)return false;
    const pair=isXPair(job);if(pair){cover.files=await db.all("SELECT file_id,filename,message_id FROM channel_assets WHERE story_id=? AND platform='x' AND length(file_id)>0 ORDER BY position",id);if(cover.files.length!==2)return false;}
    const x=xForJob(story,job),shareUrl=await shareXUrl(env,story,cover,pair?'p':'c',now(),selectedXText(job.x_copy));
    const buttons=xButtons(x,shareUrl);
    const textSuccess=await edit(job,'✅ Twitter/X · Material aprobado\n\n'+x.text+'\n\n'+x.weightedLength+'/280 · '+
      (shareUrl?pair?'Comparte el texto y las dos imágenes desde el móvil; revisa que X reciba las tres cosas.':'Comparte texto y portada desde el móvil; revisa que X reciba ambos.':pair?'Adjunta las dos imágenes recibidas al abrir X.':'Adjunta la portada recibida al abrir X.')+
      '\n\nFuente: '+story.source_url+'\nNo se ha publicado en redes.',buttons);
    const imageSuccess=pair?Boolean((await tiktokControl(job,'✅ Twitter/X · Doble imagen aprobada\n\n'+x.text+'\n\nComparte las dos imágenes y el texto. Revisa el borrador en X antes de publicar.',buttons))?.updated):await editCoverButtons(cover,buttons);
    const complete=textSuccess&&imageSuccess;
    const attempt=Number(/^share-edit-pending:(\d+)$/.exec(job.error||'')?.[1]||0)+1;
    await db.run("UPDATE channel_jobs SET error=?,lease_until=? WHERE story_id=? AND platform='x' AND state='approved'",
      complete?null:attempt<3?'share-edit-pending:'+attempt:'share-edit-failed',complete?0:now()+60_000,id);
    return complete;
  }
  async function refreshTikTok(id) {
    const job = await getJob(id, 'tiktok');
    if (job?.state !== 'approved' || job.delivery !== 'sent') return false;
    const story = await db.first("SELECT * FROM stories WHERE id=? AND state='approved'", id);
    if (!story) return false;
    const url = await shareTikTokUrl(env, id, now());
    const kit=kitForJob(story,job),caption=kit.tiktok.caption;
    const buttons={inline_keyboard: url ? [[{text: 'Compartir en TikTok', url}], [{text: 'Renovar enlace', callback_data: 'okt:' + id}],[{text:'Video',callback_data:'vid:'+id}]] : [[{text:'Video',callback_data:'vid:'+id}]]};
    const originalSuccess = await edit(job, '✅ TikTok · Carrusel aprobado\n\n' + caption +
      '\n\n' + (url ? 'Comparte las '+kit.slides.length+' láminas y la descripción desde el botón. Con la cuenta conectada, podrás enviarlas como borrador a TikTok y terminar allí.' : 'Puedes cargar las láminas del grupo anterior en TikTok.'),buttons);
    const control=await tiktokControl(job,'✅ TikTok · Carrusel aprobado\n\n'+kit.title+'\n\n'+(url?'Lleva las '+kit.slides.length+' láminas y el texto a TikTok desde el botón.':'El enlace no está disponible; conserva las láminas del grupo.'),buttons);
    const success=control?control.updated:originalSuccess;
    const attempt=Number(/^share-edit-pending:(\d+)$/.exec(job.error||'')?.[1]||0)+1;
    await db.run("UPDATE channel_jobs SET error=?,lease_until=? WHERE story_id=? AND platform='tiktok' AND state='approved'",
      success?null:attempt<3?'share-edit-pending:'+attempt:'share-edit-failed',success?0:now()+60_000,id);
    return success;
  }
  async function pickNotice(job,messageId){
    const text=job.error==='translation-pending'?'Estoy recuperando la traducción al español con los servicios de respaldo. La solicitud queda guardada y se reintentará automáticamente.':job.error==='context-pending'?'Estoy recuperando hechos de la fuente para completar esta noticia.':job.state==='blocked'?'La preparación se ha interrumpido. El material guardado se conserva; revisa el aviso de recuperación.':'La solicitud está en cola. '+(job.error?.match(/(\d+\/\d+)$/)?.[1]?'Imágenes listas: '+job.error.match(/(\d+\/\d+)$/)[1]+'. ':'')+'Los archivos terminados se conservan.';
    const key='channel_pick_notice:'+job.story_id+':'+job.platform,prior=await db.first('SELECT value FROM runtime WHERE key=?',key),old=prior&&JSON.parse(prior.value);if(old&&old.text===text&&now()-old.at<90000)return;await db.set(key,{text,at:now()});await bot.send(platforms[codes[job.platform]]+' · '+text,undefined,{replyTo:Number(messageId),silent:true}).catch(()=>{});
  }
  async function pick(id,code,messageId) {
    const platform=names[code];
    if(!platform)return false;
    let story=await db.review(id,messageId,true,now())||await db.first("SELECT * FROM stories WHERE id=? AND state='approved' AND message_id=?",id,String(messageId));
    if(!story)return false;
    const inserted=await db.run('INSERT OR IGNORE INTO channel_jobs(story_id,platform,created_at) VALUES(?,?,?)',id,platform,now());
    if(!inserted.meta?.changes){
      const current=await getJob(id,platform);
      if(platform==='x'&&current?.state==='rejected'&&current.delivery==='sent'&&!current.approved_at){
        const owner=crypto.randomUUID();if(!await db.lock('visual',owner,now(),180000)){await bot.send('Twitter · La preparación anterior está terminando. Vuelve a pulsar Twitter en unos segundos.',undefined,{replyTo:Number(messageId),silent:true});return false;}
        try{
          const previous=await getJob(id,'x');if(previous?.state!=='rejected'||previous.delivery!=='sent'||previous.approved_at)return false;
          const assets=await db.all('SELECT position,filename,file_id,message_id FROM channel_assets WHERE story_id=? AND platform=\'x\' ORDER BY position',id),revision=xRevision(previous);
          const control=await db.first('SELECT value FROM runtime WHERE key=?',xPairControlKey(id));
          await env.DB.batch([
            env.DB.prepare('INSERT OR IGNORE INTO runtime(key,value) VALUES(?,?)').bind('channel_x_archive:'+id+':'+revision,JSON.stringify({at:now(),draftMessage:previous.draft_message,copy:previous.x_copy,format:previous.x_format,control:control?.value||null,assets})),
            env.DB.prepare("DELETE FROM channel_assets WHERE story_id=? AND platform='x'").bind(id),
            env.DB.prepare('DELETE FROM runtime WHERE key IN (?,?,?)').bind(xCopyKey(id),xPairFormatKey(id),xPairControlKey(id)),
            env.DB.prepare('INSERT INTO runtime(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value').bind('channel_x_revision:'+id,JSON.stringify(revision+1)),
            env.DB.prepare("UPDATE channel_jobs SET state='draft',draft_message=NULL,delivery='new',error=NULL,lease_until=0,created_at=? WHERE story_id=? AND platform='x' AND state='rejected' AND approved_at IS NULL").bind(now(),id)
          ]);
        }finally{await db.unlock('visual',owner);}
      }else if(current?.state==='draft'&&current.delivery==='new'&&!current.draft_message){
      }else if(current?.state==='blocked'&&current.delivery==='new'&&current.error==='preparation-failed'){await db.run("UPDATE channel_jobs SET state='draft',error=NULL WHERE story_id=? AND platform=?",id,platform);
      }else{if(platform==='x'&&!current?.approved_at&&current?.delivery==='sent'&&!spanishEditorialReady(story)){const repaired=await repairX(id,{format:isXPair(current)?'pair':'single'});return repaired.state==='queued';}if(['queued','rendering','blocked'].includes(current?.state)||current?.error==='context-pending')await pickNotice(current,messageId);if(platform==='x'){if(current?.state==='approved')await refreshX(id);else if(current?.state==='review')await showReview(current,story);else await refreshDraft(id,'x');}return true;}
    }
    const preparationLease=now()+60000,preparation=await db.run("UPDATE channel_jobs SET error='draft-preparing',lease_until=? WHERE story_id=? AND platform=? AND delivery='new' AND draft_message IS NULL AND (COALESCE(error,'')!='draft-preparing' OR lease_until<=?)",preparationLease,id,platform,now());if(!preparation.meta?.changes)return true;
    let sendStarted=false;
    try {
      const context=await createNewsContext(env,{fetcher,now}).prepare(story);if(context.state!=='ready'){await db.run("UPDATE channel_jobs SET state='draft',delivery='new',error='context-pending',lease_until=? WHERE story_id=? AND platform=?",context.until||now()+900000,id,platform);await pickNotice({story_id:id,platform,error:'context-pending'},messageId);return true;}if(context.editorial){story=context.story;await db.run('UPDATE stories SET editorial=?,snippet=? WHERE id=?',JSON.stringify(context.editorial),story.snippet,id);await bot.edit(story.message_id,newsCard(story),newsButtons(id)).catch(()=>{});}
      const choices=platform==='x'?xDraftOptions(story,{now:now()}):[];
      if(platform==='x'&&!choices.length)throw Error('channel-copy-incomplete');
      const currentX=platform==='x'?await getJob(id,'x'):null,description=platform==='x'?await pairImages.describe({...story,visualRevision:xRevision(currentX)}):null;
      const xCopy=choices.length?{options:choices,selected:null,visualSubjects:description.plan.frames.map(f=>f.label)}:null;
      if(xCopy)await db.set(xCopyKey(id),xCopy);
      let kit=null;
      if(platform!=='x'){
        const key='channel_social_kit:'+id+':'+platform;
        let prepared=story;
        if(['tiktok','instagram'].includes(platform)&&!JSON.parse(story.editorial).marketSnapshot&&!JSON.parse(story.editorial).socialSlides) {
          const copy=await draftTikTok(story,env,db,now());
          if(copy)prepared={...story,editorial:JSON.stringify(copy)};
        }
        kit=socialKitV2(prepared,{platform});
        await db.run('INSERT OR IGNORE INTO runtime(key,value) VALUES(?,?)',key,JSON.stringify(kit));
      }
      const full=draftText(story,platform,xCopy,kit);
      const prepare=platform==='x'?xPrepareButtons(id,choices):kit.quality?.ready===false?[[{text:'Completar guion',callback_data:'write'+code+':'+id}]]:[[ {text:'Preparar '+kit.slides.length+' láminas',callback_data:'gen'+code+':'+id}]];
      const keyboard={inline_keyboard:[...(enabled()?prepare:[]),
        [{text:'Ver texto completo y fuente',callback_data:'info'+code+':'+id}],
        [{text:'Cancelar este formato',callback_data:'cancel'+code+':'+id}]]};
      const sending=await db.run("UPDATE channel_jobs SET delivery='sending' WHERE story_id=? AND platform=? AND error='draft-preparing' AND lease_until=? AND delivery='new'",id,platform,preparationLease);if(!sending.meta?.changes)return true;sendStarted=true;
      const sent=await bot.send(full||('📝 Borrador · '+platforms[code]+'\n\n'+JSON.parse(story.editorial).headline+'\n\nEl texto completo está disponible en el botón inferior; supera el tamaño de un mensaje.'),keyboard);
      if(!Number.isSafeInteger(sent?.message_id))throw new ServiceError('telegram-draft');
      await db.run("UPDATE channel_jobs SET draft_message=?,delivery='sent',error=NULL,lease_until=0 WHERE story_id=? AND platform=?",String(sent.message_id),id,platform);
    }catch {
      await db.run("UPDATE channel_jobs SET state='blocked',delivery=?,error=? WHERE story_id=? AND platform=?",sendStarted?'uncertain':'new',sendStarted?'draft-uncertain':'preparation-failed',id,platform);if(!sendStarted)await pickNotice({story_id:id,platform,state:'blocked'},messageId);
    }
    return true;
  }
  async function action(action,id,messageId) {
    if(!/^(gen[qh]|pair[xqh]|(?:gen|ok|cancel|info|recover|write)[xit])$/.test(action))return false;
    const verb=action.slice(0,-1),code=action.at(-1),platform=names[code]||'x',job=await getJob(id,platform);
    if(!job)return false;
    if(job.draft_message!==String(messageId)) {
      if(!['review','approved'].includes(job.state)||job.delivery!=='sent')return false;
      if((platform==='tiktok'||isXPair(job))&&['ok','info','cancel'].includes(verb)){
        const row=await db.first('SELECT value FROM runtime WHERE key=?',isXPair(job)?xPairControlKey(id):tiktokControlKey(id));
        let control;try{control=row&&JSON.parse(row.value);}catch{return false;}
        if(control?.state!=='sent'||control.messageId!==String(messageId))return false;
        const last=await db.first("SELECT message_id FROM channel_assets WHERE story_id=? AND platform=? ORDER BY position DESC LIMIT 1",id,platform);
        if(last?.message_id!==control.albumMessage)return false;
      }else{
        if(action!=='okx')return false;
        const cover=await db.first("SELECT 1 AS valid FROM channel_assets WHERE story_id=? AND platform='x' AND position=0 AND message_id=? AND length(file_id)>0",id,String(messageId));
        if(!cover)return false;
      }
    }
    const story=await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",id);
    if(!story)return false;
    if(platform==='x'&&!job.approved_at&&!spanishEditorialReady(story)&&['gen','pair','ok'].includes(verb)){const repaired=await repairX(id,{format:verb==='pair'||isXPair(job)?'pair':'single'});return repaired.state==='queued';}
    if(verb==='recover')return recover(id,platform,messageId);
    if(verb==='write'&&['tiktok','instagram'].includes(platform)&&job.state==='draft'&&job.delivery==='sent') {
      if((await db.first('SELECT COUNT(*) AS n FROM channel_assets WHERE story_id=? AND platform=?',id,platform)).n)return false;
      const script=await draftTikTok(story,env,db,now(),{retry:true});
      if(!script){await edit(job,'⏳ '+platforms[code]+' · Guion pendiente\n\nEl cupo de redacción o el contexto disponible no permitió completar el guion. El texto original está guardado.',{inline_keyboard:[[{text:'Completar guion',callback_data:'write'+code+':'+id}],[{text:'Ver texto completo y fuente',callback_data:'info'+code+':'+id}]]});return true;}
      const kit=socialKitV2({...story,editorial:JSON.stringify(script)},{platform});
      if(!kit.quality.ready)return false;
      await db.set('channel_social_kit:'+id+':'+platform,kit);
      await edit(job,draftText(story,platform,null,kit)||kit[platform].caption,{inline_keyboard:[[{text:'Preparar '+kit.slides.length+' láminas',callback_data:'gen'+code+':'+id}],[{text:'Ver texto completo y fuente',callback_data:'info'+code+':'+id}]]});
      return true;
    }
    if(['gen','pair'].includes(verb)&&job.state==='draft'&&enabled()) {
      if(platform!=='x'&&(await currentDraftKit(story,job)).quality?.ready===false){await refreshDraft(id,platform);return false;}
      const queue=env.DB.prepare("UPDATE channel_jobs SET state='queued',lease_until=0,error=NULL WHERE story_id=? AND platform=? AND state='draft'").bind(id,platform);
      const format=env.DB.prepare("INSERT INTO runtime(key,value) SELECT ?,? WHERE EXISTS(SELECT 1 FROM channel_jobs WHERE story_id=? AND platform='x' AND state='draft') ON CONFLICT(key) DO UPDATE SET value=excluded.value").bind(xPairFormatKey(id),JSON.stringify({kind:verb==='pair'?'pair':'single',version:1}),id);
      let queued;
      if(platform==='x'&&job.x_copy) {
        const draft=JSON.parse(job.x_copy);
        const option=draft.options.find(item=>item.code===code);
        if(!option||!xPublication(story,option.text).ready)return false;
        const selected=env.DB.prepare("UPDATE runtime SET value=? WHERE key=? AND EXISTS(SELECT 1 FROM channel_jobs WHERE story_id=? AND platform='x' AND state='draft')")
          .bind(JSON.stringify({...draft,selected:code}),xCopyKey(id),id);
        [,,queued]=await env.DB.batch([selected,format,queue]);
      } else {
        if(platform==='x'&&(code!=='x'||!xPublication(story).ready))return false;
        queued=platform==='x'?(await env.DB.batch([format,queue]))[1]:await queue.run();
      }
      if(!queued.meta?.changes)return false;
      await edit(job,'⏳ Preparando '+platforms[codes[platform]]+'\n\n'+JSON.parse(story.editorial).headline+'\n\nRecibirás '+(platform==='x'?verb==='pair'?'dos imágenes complementarias.':'una portada.':'las '+kitForJob(story,job).slides.length+' láminas en un solo grupo.')+' No publica en redes.');
    } else if(verb==='ok'&&['review','approved'].includes(job.state)&&job.delivery==='sent') {
      await db.run("UPDATE channel_jobs SET state='approved',approved_at=?,error=? WHERE story_id=? AND platform=? AND state='review'",now(),platform==='x'?'share-edit-pending:0':null,id,platform);
      if(platform==='x')await refreshX(id);
      else if(platform==='tiktok')await refreshTikTok(id);
      else await edit(job,'✅ '+platforms[code]+' · Material aprobado\n\n'+kitForJob(story,job)[platform].caption+'\n\nFuente: '+story.source_url+'\nNo se ha publicado en redes.');
    } else if(verb==='cancel'&&['draft','review','queued','rendering','blocked'].includes(job.state)&&job.delivery==='sent'&&!job.approved_at) {
      const rejected=await db.run("UPDATE channel_jobs SET state='rejected' WHERE story_id=? AND platform=? AND state IN ('draft','review','queued','rendering','blocked') AND delivery='sent' AND approved_at IS NULL",id,platform);if(!rejected.meta?.changes)return false;
      await edit(job,'Formato descartado · '+platforms[code]+'.');
      if(platform==='tiktok')await tiktokControl(job,'TikTok · Carrusel descartado',{inline_keyboard:[]},{create:false});
      if(platform==='x') {
        if(isXPair(job))await tiktokControl(job,'Twitter/X · Doble imagen descartada',{inline_keyboard:[]},{create:false});
        else{const cover=await db.first("SELECT message_id FROM channel_assets WHERE story_id=? AND platform='x' AND position=0",id);await editCoverButtons(cover,{inline_keyboard:[]});}
      }
    } else if(verb==='info') {
      // This download is requested explicitly, never sent as part of approval.
      const kit=kitForJob(story,job);
      const text=platform==='x'?draftText(story,platform,job.x_copy?JSON.parse(job.x_copy):null):[kit[platform].caption,...kit.slides.map((s,i)=>(i+1)+'. '+s.title+'\n'+s.body),
        ...(platform==='tiktok'?['Guion opcional (no incluye vídeo)',...kit.video.beats.map(b=>b.role+': '+b.text)]:[]),
        'Fuente: '+story.source_url,'Fecha: '+kit.source.publishedAt].join('\n\n');
      const key='channel_info:'+id+':'+platform+':'+messageId;
      const claimed=await db.run('INSERT OR IGNORE INTO runtime(key,value) VALUES(?,?)',key,JSON.stringify({state:'sending',at:now()}));
      if(claimed.meta?.changes) {
        try {await bot.document(text,'WaCapital-'+id.slice(0,8)+'-'+platform+'.txt');await db.set(key,{state:'sent',at:now()});}
        catch {await db.set(key,{state:'uncertain',at:now()});}
      }
    }
    return true;
  }
  async function recoveryNotice(id,platform) {
    const job=await getJob(id,platform);
    if(!job||job.state!=='blocked'||!['uncertain','sent'].includes(job.delivery)||!job.draft_message)return false;
    const assets=await db.all('SELECT position,png,file_id,message_id FROM channel_assets WHERE story_id=? AND platform=? ORDER BY position',id,platform);
    const story=await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",id);
    const expected=platform==='x'?1:story?kitForJob(story,job).slides.length:0;
    if(!story||assets.length!==expected||assets.some((a,i)=>a.position!==i||!a.png||a.file_id||a.message_id))return false;
    const uncertain=job.delivery==='uncertain';
    return edit(job,'⚠️ '+platforms[codes[platform]]+' · '+(uncertain?'Entrega sin confirmar':'Entrega pendiente')+'\n\n'+(uncertain?'No llegó la confirmación de Telegram. Comprueba el chat antes de recuperar el archivo: el envío anterior podría haber llegado.':'Telegram rechazó el envío. El archivo sigue guardado y puedes volver a intentarlo.')+'\nReferencia: '+id.slice(0,8),{inline_keyboard:[
      [{text:uncertain?'Recuperar archivo · puede duplicarse':'Reintentar archivo guardado',callback_data:'recover'+codes[platform]+':'+id}],
      [{text:'Ver texto completo y fuente',callback_data:'info'+codes[platform]+':'+id}]
    ]});
  }
  async function refreshDraft(id,platform) {
    const job=await getJob(id,platform);
    if(!job||!['x','tiktok','instagram'].includes(platform)||job.state!=='draft'||job.delivery!=='sent')return {state:'not-editable'};
    const assets=await db.first('SELECT COUNT(*) AS n FROM channel_assets WHERE story_id=? AND platform=?',id,platform);
    if(assets.n)return {state:'not-editable'};
    const story=await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",id);
    if(!story)return {state:'approval-required'};
    if(platform==='x'){let copy={...(job.x_copy?JSON.parse(job.x_copy):{}),options:xDraftOptions(story,{now:now()}),selected:null};await db.set(xCopyKey(id),copy);if(!copy.visualSubjects){copy.visualSubjects=(await pairImages.describe({...story,visualRevision:xRevision(job)})).plan.frames.map(f=>f.label);await db.set(xCopyKey(id),copy);}await edit(job,draftText(story,'x',copy),{inline_keyboard:[...xPrepareButtons(id,copy.options),[{text:'Ver texto completo y fuente',callback_data:'infox:'+id}],[{text:'Cancelar este formato',callback_data:'cancelx:'+id}]]});return{state:'draft',ready:true,formats:['single','pair']};}
    const source=JSON.parse(story.editorial);
    const script=source.marketSnapshot?null:await draftTikTok(story,env,db,now(),{retry:true});
    const kit=socialKitV2(script?{...story,editorial:JSON.stringify(script)}:story,{platform});
    await db.set('channel_social_kit:'+id+':'+platform,kit);
    await edit(job,draftText(story,platform,null,kit)||kit.tiktok.caption,{inline_keyboard:[
      [{text:kit.quality.ready?'Preparar '+kit.slides.length+' láminas':'Completar guion',callback_data:(kit.quality.ready?'gen':'write')+codes[platform]+':'+id}],
      [{text:'Ver texto completo y fuente',callback_data:'info'+codes[platform]+':'+id}],
      [{text:'Cancelar este formato',callback_data:'cancel'+codes[platform]+':'+id}]
    ]});
    return {state:'draft',ready:kit.quality.ready,slides:kit.slides.length};
  }
  async function recover(id,platform,messageId) {
    if(!enabled())return false;
    const job=await getJob(id,platform);
    if(!job||job.state!=='blocked'||!['uncertain','sent'].includes(job.delivery)||job.draft_message!==String(messageId))return false;
    const assets=await db.all('SELECT position,png,file_id,message_id FROM channel_assets WHERE story_id=? AND platform=? ORDER BY position',id,platform);
    const story=await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",id);
    const expected=platform==='x'?1:story?kitForJob(story,job).slides.length:0;
    if(!story||assets.length!==expected||assets.some((a,i)=>a.position!==i||!a.png||a.file_id||a.message_id))return false;
    const changed=await db.run("UPDATE channel_jobs SET state='rendering',delivery='sent',error=NULL,lease_until=0 WHERE story_id=? AND platform=? AND state='blocked' AND draft_message=?",id,platform,String(messageId));
    if(!changed.meta?.changes)return false;
    await edit(job,'⏳ Recuperando '+platforms[codes[platform]]+'\n\nEl archivo guardado está en cola para una nueva entrega.');
    return true;
  }
  async function resumeImage(id){
    if(!enabled())return {state:'disabled',resumed:0};
    const owner=crypto.randomUUID(),instant=now();if(!await db.lock('visual',owner,instant,90000))return {state:'busy',resumed:0};
    try{
      const story=await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",id);
      if(!story)return {state:'approval-required',resumed:0};
      const jobs=await db.all("SELECT platform FROM channel_jobs j WHERE story_id=? AND approved_at IS NULL AND delivery='sent' AND (state IN ('queued','rendering') OR (state='blocked' AND error IN ('cloudflare-unavailable','ai-binding','ai-image','horde-timeout','horde-unavailable','horde-submission-uncertain'))) AND NOT EXISTS(SELECT 1 FROM channel_assets a WHERE a.story_id=j.story_id AND a.platform=j.platform)",id);
      if(!jobs.length)return {state:'not-editable',resumed:0};
      // Wake unfinished formats independently. Cached images and approved
      // sibling formats are never reset, even when they share the news item.
      for(const job of jobs)await db.run("UPDATE channel_jobs SET state='queued',lease_until=0,error=NULL WHERE story_id=? AND platform=? AND delivery='sent'",id,job.platform);
      return {state:'queued',resumed:jobs.length};
    }finally{await db.unlock('visual',owner);}
  }
  async function renderPng(html,dimensions,format='png') {
    if(render)return new Uint8Array(await render(html,dimensions));
    const {launch}=await import('@cloudflare/playwright');
    const browser=await launch(env.BROWSER,{keep_alive:10_000});
    try {
      const page=await browser.newPage({viewport:dimensions,deviceScaleFactor:1});
      await page.route('**/*',r=>r.request().url().startsWith('data:')||r.request().url()==='about:blank'?r.continue():r.abort());
      await page.setContent(html,{waitUntil:'load',timeout:15_000});
      const fits=await page.evaluate(async()=>{await document.fonts.ready;await Promise.all([...document.images].map(i=>i.decode()));return document.documentElement.dataset.fits==='true';});
      if(!fits)throw new ServiceError('layout-overflow');
      return new Uint8Array(await page.screenshot(format==='jpeg'?{type:'jpeg',quality:92}:{type:'png'}));
    }finally{await browser.close();}
  }
  async function previewPair(id,position,{proposal=false}={}){
    if(!enabled())return{state:'disabled'};if(![0,1].includes(position))return{state:'invalid-position'};
    const owner=crypto.randomUUID();if(!await db.lock('visual',owner,now(),180000))return{state:'busy'};
    try{
      const story=await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",id);if(!story)return{state:'approval-required'};
      if(!await storage.allow(7200000))return{state:'storage-paused'};
      const last=await db.first("SELECT value FROM runtime WHERE key='visual_last_browser'"),instant=now();
      if(last&&instant-JSON.parse(last.value)<25000)return{state:'browser-cooldown',retryAt:JSON.parse(last.value)+25000};
      const previewJob=await getJob(id,'x'),result=await pairImages.next({...story,visualRevision:xRevision(previewJob)},{proposal});if(result.state!=='ready')return result;
      await db.set('visual_last_browser',now());
      const bytes=await renderPng(xPairHtml(story,result.frames[position],position),{width:1080,height:1350},'jpeg');
      if(bytes.length>1900000||!(bytes[0]===255&&bytes[1]===216&&bytes[2]===255||[137,80,78,71,13,10,26,10].every((n,i)=>bytes[i]===n)))throw new ServiceError('png-size-or-format');
      return{state:'preview',bytes};
    }finally{await db.unlock('visual',owner);}
  }
  async function repairX(id,{format='pair'}={}){
    const story=await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",id),job=await getJob(id,'x');if(!story||!job||job.state==='approved'||job.approved_at||job.delivery!=='sent'||job.state==='sending')return{state:'not-repairable'};
    const context=await createNewsContext(env,{fetcher,now}).prepare(story);if(context.state!=='ready'){if(context.reason==='translation-pending'){await db.set('channel_language_repair:'+id,{id,format,retryAt:context.until||now()+300000});await pickNotice({story_id:id,platform:'x',error:'translation-pending'},story.message_id);}return context;}const owner=crypto.randomUUID();if(!await db.lock('visual',owner,now(),180000))return{state:'busy'};
    try{const current=await getJob(id,'x');if(current.approved_at||current.state==='approved'||current.delivery!=='sent')return{state:'not-repairable'};const assets=await db.all('SELECT position,filename,file_id,message_id FROM channel_assets WHERE story_id=? AND platform=\'x\' ORDER BY position',id),revision=xRevision(current);const stamp=now()+60000,guard="EXISTS(SELECT 1 FROM channel_jobs WHERE story_id=? AND platform='x' AND delivery='new' AND error='repair-reserved' AND lease_until=? AND approved_at IS NULL)",result=await env.DB.batch([
      env.DB.prepare("UPDATE channel_jobs SET state='draft',delivery='new',error='repair-reserved',lease_until=? WHERE story_id=? AND platform='x' AND state=? AND draft_message IS ? AND approved_at IS NULL AND delivery='sent'").bind(stamp,id,current.state,current.draft_message),
      env.DB.prepare('INSERT OR IGNORE INTO runtime(key,value) SELECT ?,? WHERE '+guard).bind('channel_x_archive:'+id+':'+revision,JSON.stringify({at:now(),draftMessage:current.draft_message,copy:current.x_copy,format:current.x_format,assets}),id,stamp),
      env.DB.prepare("DELETE FROM channel_assets WHERE story_id=? AND platform='x' AND "+guard).bind(id,id,stamp),
      env.DB.prepare('DELETE FROM runtime WHERE key IN (?,?,?) AND '+guard).bind(xCopyKey(id),xPairFormatKey(id),xPairControlKey(id),id,stamp),
      env.DB.prepare('INSERT INTO runtime(key,value) SELECT ?,? WHERE '+guard+' ON CONFLICT(key) DO UPDATE SET value=excluded.value').bind('channel_x_revision:'+id,JSON.stringify(revision+1),id,stamp),
      env.DB.prepare("UPDATE channel_jobs SET state='draft',draft_message=NULL,delivery='new',error=NULL,lease_until=0 WHERE story_id=? AND platform='x' AND error='repair-reserved' AND lease_until=? AND approved_at IS NULL").bind(id,stamp)
    ]);if(!result[0].meta?.changes)return{state:'not-repairable'};
    }finally{await db.unlock('visual',owner);}
    if(!await pick(id,'x',Number(story.message_id)))return{state:'preparation-pending'};const next=await getJob(id,'x');if(!next?.draft_message||next.delivery!=='sent')return{state:next?.error||'preparation-pending'};const copy=JSON.parse(next.x_copy),code=copy.options[0]?.code;if(!code)return{state:'copy-needs-context'};const queued=await action((format==='single'?'gen':'pair')+code,id,next.draft_message);if(queued)await db.run('DELETE FROM runtime WHERE key=?','channel_language_repair:'+id);return{state:queued?'queued':'not-queued'};
  }
  async function step() {
    if(!enabled())return {state:'disabled'};
    const repair=await db.first("SELECT key,value FROM runtime WHERE key GLOB 'channel_language_repair:*' AND json_extract(value,'$.retryAt')<=? ORDER BY json_extract(value,'$.retryAt') LIMIT 1",now());
    if(repair){const claim=await db.run("UPDATE runtime SET value=json_set(value,'$.retryAt',?) WHERE key=? AND value=?",now()+90000,repair.key,repair.value);if(claim.meta?.changes){const pending=JSON.parse(repair.value),result=await repairX(pending.id,{format:pending.format});if(result.state==='not-repairable')await db.run('DELETE FROM runtime WHERE key=?',repair.key);return{state:'language-recovery',outcome:result.state};}}
    const owner=crypto.randomUUID(),instant=now();
    if(!await db.lock('visual',owner,instant,180_000))return {state:'busy'};
    let job, renderPosition;
    try {
      // One-time reconciliation for old generic quota notices, without
      // disturbing a confirmed or uncertain Telegram delivery.
      await db.run("UPDATE channel_jobs SET lease_until=0,error='image-wait:recheck' WHERE state='queued' AND delivery='sent' AND approved_at IS NULL AND error='quota-notice' AND lease_until>? AND NOT EXISTS(SELECT 1 FROM channel_assets a WHERE a.story_id=channel_jobs.story_id AND a.platform=channel_jobs.platform)",instant);
      job=await db.first(jobWithCopy+" WHERE j.lease_until<=? AND (j.state IN ('queued','rendering','sending') OR (j.state='draft' AND j.delivery='new' AND j.error='context-pending') OR (j.state='review' AND j.error='review-edit-pending') OR (j.platform IN ('x','tiktok') AND j.state='approved' AND j.error GLOB 'share-edit-pending:*')) ORDER BY j.lease_until,j.created_at LIMIT 1",instant);
      if(!job)return {state:'idle'};
      if(job.error==='image-wait:recheck'){
        await edit(job,'🎨 '+platforms[codes[job.platform]]+' · Recuperando imágenes\n\nEstoy comprobando el trabajo que quedó pendiente. Las imágenes terminadas se conservan; este aviso no confirma que todas las IA hayan agotado su cuota.');
        await db.run("UPDATE channel_jobs SET error='image-wait:recovering' WHERE story_id=? AND platform=?",job.story_id,job.platform);
      }
      const story=await db.first("SELECT * FROM stories WHERE id=? AND state='approved'",job.story_id);
      if(!story)throw new ServiceError('approval-required');
      if(job.error==='context-pending'&&job.delivery==='new'){await pick(job.story_id,codes[job.platform],Number(story.message_id));return{state:'context-recovery'};}
      if(job.state==='approved')return {state:await (job.platform==='x'?refreshX(job.story_id):refreshTikTok(job.story_id))?'approved':'share-edit-pending'};
      if(job.state==='review'){await showReview(job,story);return {state:'review'};}
      if(job.state==='sending')throw new ServiceError('delivery-uncertain');
      if(job.platform!=='x'&&(await currentDraftKit(story,job)).quality?.ready===false){
        await db.run("UPDATE channel_jobs SET state='draft',error=NULL,lease_until=0 WHERE story_id=? AND platform=?",job.story_id,job.platform);
        await refreshDraft(job.story_id,job.platform);return {state:'source-detail-required'};
      }
      let kit=job.platform==='x'?null:kitForJob(story,job);
      if(kit&&!kit.marketSnapshot&&kit.presentation!==NEWS_CAROUSEL){
        await db.run("UPDATE channel_jobs SET lease_until=?,error='legacy-images-paused' WHERE story_id=? AND platform=?",instant+86400000,job.story_id,job.platform);
        await edit(job,'⏳ Esta edición usa el formato de imágenes anterior. Los archivos se conservan; hace falta una edición nueva para generar todas las imágenes con IA.');
        return {state:'legacy-images-paused'};
      }
      const assets=await db.all('SELECT * FROM channel_assets WHERE story_id=? AND platform=? ORDER BY position',job.story_id,job.platform);
      if(assets.length&&kit?.visualPlan&&kit.visualPlan.version!==SCENE_VERSION){
        await db.run("UPDATE channel_jobs SET state='blocked',error='scene-edition-changed' WHERE story_id=? AND platform=?",job.story_id,job.platform);
        await edit(job,'⏳ Edición en revisión visual. Los archivos se conservan; la corrección se preparará como una edición nueva.');
        return {state:'scene-edition-changed'};
      }
      const pair=isXPair(job),complete=pair?assets.length===2:kit?.presentation===NEWS_CAROUSEL&&assets.length===kit.slides.length;
      if(!await storage.allow(complete?0:pair?7200000:kit?.presentation===NEWS_CAROUSEL?kit.slides.length*1700000:2400000))return {state:'storage-paused'};
      let result;
      if(complete)result={state:'ready',brief:{...visualBrief(story),art:{mediaKind:'carousel-ai'}},provider:'saved-files'};
      else if(pair)result=await pairImages.next({...story,visualRevision:xRevision(job)});
      else if(kit?.presentation===NEWS_CAROUSEL)result=await carouselImages.next(story,kit);
      else{
        const prior=await db.all("SELECT manifest FROM channel_images WHERE state='ready' ORDER BY created_at DESC LIMIT 2");
        const brief=visualBrief(story,{recent:prior.map(r=>JSON.parse(r.manifest))}),revision=xRevision(job);
        if(job.platform==='x'&&revision){await ensureCarouselSchema(env.DB);const imageId=(await digest(job.story_id+'|x-cover|'+revision)).slice(0,32);await db.run('INSERT OR IGNORE INTO carousel_images(image_id,parent_id,plan_id,position,manifest,created_at,updated_at) VALUES(?,?,?,?,?,?,?)',imageId,job.story_id,'x-cover-r'+revision,0,JSON.stringify(brief),instant,instant);result=await revisedImages.next(imageId,brief);}
        else result=await images.next(job.story_id,brief);
      }
      if(!await db.first("SELECT 1 AS active FROM channel_jobs WHERE story_id=? AND platform=? AND draft_message=? AND state IN ('queued','rendering') AND delivery='sent'",job.story_id,job.platform,job.draft_message))return{state:'cancelled'};
      if(result.state==='blocked')throw new ServiceError(result.reason);
      const waitKey='image-wait:'+(result.waitKind||'provider-unavailable')+':'+(result.progress?result.progress.ready+'/'+result.progress.total:'cover');
      if(result.state==='daily-limit'&&job.error!==waitKey) {
        const edited=await edit(job,imageWaitNotice(result,platforms[codes[job.platform]]));
        if(edited)await db.run('UPDATE channel_jobs SET error=? WHERE story_id=? AND platform=?',waitKey,job.story_id,job.platform);
      }
      if(result.state==='daily-limit')await db.run('UPDATE channel_jobs SET lease_until=? WHERE story_id=? AND platform=?',Number.isFinite(result.retryAt)?Math.max(instant+60000,result.retryAt):Date.parse(new Date(instant+86_400_000).toISOString().slice(0,10)+'T00:00:00Z'),job.story_id,job.platform);
      else if(result.state==='pending')await db.run('UPDATE channel_jobs SET lease_until=? WHERE story_id=? AND platform=?',instant+60_000,job.story_id,job.platform);
      if(result.state==='pending'&&result.provider==='horde'&&job.error!=='horde-queue-notice') {
        const edited=await edit(job,'⏳ '+platforms[codes[job.platform]]+' · Esperando imagen\n\nEl proveedor principal no pudo completar la imagen. El respaldo gratuito está en cola.'+
          '\nEl carrusel se completará cuando estén disponibles todas sus imágenes de IA.');
        if(edited)await db.run("UPDATE channel_jobs SET error='horde-queue-notice' WHERE story_id=? AND platform=?",job.story_id,job.platform);
      }
      if(result.state==='pending'&&result.provider==='hf-spaces'&&job.error!=='hf-queue-notice'){
        if(await edit(job,'🎨 '+platforms[codes[job.platform]]+' · Generando con otra IA\n\nHay una solicitud en curso en el respaldo de Hugging Face. El bot comprobará su resultado.'))await db.run("UPDATE channel_jobs SET error='hf-queue-notice' WHERE story_id=? AND platform=?",job.story_id,job.platform);
      }
      if(result.state!=='ready')return result;
      if(kit&&result.plan&&JSON.stringify(kit.visualPlan)!==JSON.stringify(result.plan)){
        kit={...kit,visualPlan:result.plan};
        await db.set('channel_social_kit:'+job.story_id+':'+job.platform,kit);
      }
      const count=job.platform==='x'?(pair?2:1):kit.slides.length;
      if(assets.length<count) {
        const last=await db.first("SELECT value FROM runtime WHERE key='visual_last_browser'");
        if(last&&instant-JSON.parse(last.value)<25_000)return {state:'browser-cooldown'};
        if(!await storage.allow(1_900_000))return {state:'storage-paused'};
        const position=assets.length;
        renderPosition=position;
        await db.set('visual_last_browser',instant);
        const renderedKit=result.brief.art?.mediaKind==='editorial-vector'?{...kit,editorialArt:result.brief.art}:kit;
        const html=pair?xPairHtml(story,result.frames[position],position):job.platform==='x'?visualHtml(result.brief,result.image):socialHtml(renderedKit,result.frames?.[position]||result.image,position,job.platform);
        const dims=pair?{width:1080,height:1350}:job.platform==='x'?visualDimensions(result.brief,0):socialDimensions(job.platform);
        const png=await renderPng(html,dims,pair?'jpeg':'png'),jpeg=png[0]===255&&png[1]===216&&png[2]===255;
        if(png.length>1_900_000||!(pair&&jpeg||[137,80,78,71,13,10,26,10].every((n,i)=>png[i]===n)))throw new ServiceError('png-size-or-format');
        const [saved]=await env.DB.batch([
          env.DB.prepare("INSERT INTO channel_assets(story_id,platform,position,filename,png) SELECT ?,?,?,?,? WHERE EXISTS(SELECT 1 FROM channel_jobs WHERE story_id=? AND platform=? AND draft_message=? AND state IN ('queued','rendering') AND delivery='sent')").bind(job.story_id,job.platform,position,'WaCapital-'+job.story_id.slice(0,8)+'-'+job.platform+'-'+(position+1)+(jpeg?'.jpg':'.png'),png.buffer.slice(png.byteOffset,png.byteOffset+png.byteLength),job.story_id,job.platform,job.draft_message),
          env.DB.prepare("UPDATE channel_jobs SET state='rendering',error=NULL WHERE story_id=? AND platform=? AND draft_message=? AND state IN ('queued','rendering') AND delivery='sent'").bind(job.story_id,job.platform,job.draft_message)
        ]);if(!saved.meta?.changes)return{state:'cancelled'};
        return {state:'rendered',platform:job.platform,position};
      }
      const sending=await db.run("UPDATE channel_jobs SET state='sending',delivery='sending' WHERE story_id=? AND platform=? AND draft_message=? AND state IN ('queued','rendering') AND delivery='sent'",job.story_id,job.platform,job.draft_message);if(!sending.meta?.changes)return{state:'cancelled'};
      const kind=pair?'Doble imagen · Sujeto y contexto':result.brief.art?.mediaKind==='market-chart'?'Gráfico con datos · Corte '+new Date(result.brief.marketSnapshot.at).toISOString().slice(11,16)+' UTC':result.brief.art?.mediaKind==='licensed-context'?'Foto de archivo · IBM Q 2019 · recorte':result.brief.art?.mediaKind==='official-portraits'?'Montaje editorial · Retratos oficiales':result.brief.art?.mediaKind==='editorial-vector'?'Ilustración editorial':'Ilustración con IA';
      const x=job.platform==='x'?xForJob(story,job):null,caption=x?'🖼 Twitter/X · Borrador\n\n'+x.text+'\n\n'+x.weightedLength+'/280 · '+kind:
        platforms[codes[job.platform]]+' · '+count+' láminas · Borrador\n'+JSON.parse(story.editorial).headline+'\n'+kind+' · '+job.story_id.slice(0,8);
      const sent=job.platform==='x'&&!pair?[await bot.imageDocument(new Uint8Array(assets[0].png),assets[0].filename,caption)]:
        await bot.album(assets.map(a=>({...a,png:new Uint8Array(a.png)})),caption);
      if(!Array.isArray(sent)||sent.length!==count||sent.some(s=>!s.document?.file_id||!Number.isSafeInteger(s.message_id)))throw new ServiceError('delivery-uncertain');
      // Commit the entire confirmed group together. Never release uncertain buffers.
      await env.DB.batch(assets.map((a,i)=>env.DB.prepare('UPDATE channel_assets SET file_id=?,message_id=?,png=NULL WHERE story_id=? AND platform=? AND position=?').bind(sent[i].document.file_id,String(sent[i].message_id),job.story_id,job.platform,a.position)));
      await db.run("UPDATE channel_jobs SET state='review',delivery='sent',error='review-edit-pending' WHERE story_id=? AND platform=?",job.story_id,job.platform);
      await showReview(job,story);
      return {state:'review',platform:job.platform};
    }catch(error) {
      if(job) {
        const current=await getJob(job.story_id,job.platform),category=error instanceof ServiceError?error.service:'preparation-unavailable';
        if(current.state==='sending'&&error.rejected&&error.status===429) {
          const attempt=Number(/^delivery-retry:(\d+)$/.exec(current.error||'')?.[1]||0)+1;
          if(attempt<=2) {
            await db.run("UPDATE channel_jobs SET state='rendering',delivery='sent',error=?,lease_until=? WHERE story_id=? AND platform=?",'delivery-retry:'+attempt,now()+error.retryAfter*1000,job.story_id,job.platform);
            await edit(job,'⏳ '+platforms[codes[job.platform]]+' · Telegram pide una pausa\n\nReintentaré el archivo guardado cuando termine la espera.');
            return {state:'delivery-deferred'};
          }
        }
        // Browser network errors retry the saved illustration at most twice.
        const attempt=Number(/^render-retry:(\d+)$/.exec(current.error||'')?.[1]||0)+1;
        if(current.state!=='sending'&&!(error instanceof ServiceError)&&attempt<=2) {
          await db.run('UPDATE channel_jobs SET error=? WHERE story_id=? AND platform=?','render-retry:'+attempt,job.story_id,job.platform);
          return {state:'render-deferred'};
        }
        const uncertain=current.state==='sending'&&!error.rejected;
        await db.run("UPDATE channel_jobs SET state='blocked',error=?,delivery=? WHERE story_id=? AND platform=?",category,uncertain?'uncertain':'sent',job.story_id,job.platform);
        if(uncertain||(current.state==='sending'&&error.rejected)){await recoveryNotice(job.story_id,job.platform);return {state:'blocked'};}
        const overflow=category==='layout-overflow'&&current.state!=='sending';
        let message='No se pudo completar la imagen. El borrador y la fuente siguen guardados.';
        if(current.state==='sending')message='La entrega no se pudo confirmar. No se reenviará automáticamente.';
        if(overflow) {
          const asset=job.platform==='x'?'la portada':Number.isInteger(renderPosition)?'la lámina '+(renderPosition+1):'una lámina';
          message='El texto no cabe en '+asset+'. La ilustración, el borrador y la fuente siguen guardados.';
        }
        await edit(job,'⚠️ '+platforms[codes[job.platform]]+' · Preparación pendiente de revisión\n\n'+message+
          '\nReferencia: '+job.story_id.slice(0,8),overflow?{inline_keyboard:[[
            {text:'Ver texto completo y fuente',callback_data:'info'+codes[job.platform]+':'+job.story_id}
          ]]}:undefined);
      }
      return {state:'blocked'};
    }finally{await db.unlock('visual',owner);}
  }
  return {pick,action,step,repairX,refreshX,refreshTikTok,refreshReview,recover,recoveryNotice,refreshDraft,resumeImage,previewPair};
}
