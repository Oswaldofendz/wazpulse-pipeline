import {BACKEND, DAY, normalizeStory, validateEditorial, isOwner, makePack,clean,publicSourceUrl} from './domain.js';
import{createNewsContext}from'./news-context.js';
import{prepareSpanishStory}from'./story-language.js';
import{spanishEditorialReady}from'./headline-language.js';
import {store} from './store.js';
import {network, telegram, ServiceError} from './io.js';
import {createMedia} from './media.js';
import {createChannels, newsCard, newsButtons} from './channels.js';
import {createVideos} from './videos.js';
import {createMotionVideos} from './motion-videos.js';
import {createFast} from './fast.js';
import {FAST_EDITORIAL_PROVIDER,fastEditorial} from './fast-editorial.js';
import {shareOrigin} from './share-x.js';
import {tiktokConnectUrl} from './tiktok-auth.js';
import {videoRequestText} from './video-progress.js';
import {videoReviewUrl} from './video-review.js';
import {sourceBriefs,SOURCE_BRIEF_PROVIDER} from './source-briefs.js';
import{reserveNewsDelivery,releaseNewsDelivery}from'./news-delivery.js';

const enabled = value => value === 'true';
const boundedInt = (value, fallback, max) => {
  if (value === undefined || value === '') return fallback;
  const n = Number(value);
  return Number.isInteger(n) && n >= 0 && n <= max ? n : fallback;
};

export function createPipeline(env, {fetcher = fetch, now = Date.now} = {}) {
  const db = store(env.DB), net = network(fetcher), bot = telegram(env, net);
  const media = createMedia(env, {fetcher, now});
  const channels = createChannels(env, {fetcher, now});
  const active = () => enabled(env.PIPELINE_ENABLED);
  const minimum = () => boundedInt(env.MIN_PRIORITY, 65, 100);
  const strength = () => boundedInt(env.MIN_STRENGTH, 4, 5);

  async function status() {
    const rows = await db.all('SELECT state,COUNT(*) AS count FROM stories GROUP BY state');
    const last = await db.first("SELECT value FROM runtime WHERE key='last_tick'");
    const budget = await db.first('SELECT used FROM daily_budget WHERE day=?', new Date(now()).toISOString().slice(0, 10));
    return {enabled: active(), aiEnabled: enabled(env.AI_ENABLED), states: rows,
      lastTick: last ? JSON.parse(last.value) : null, dailyBackendCalls: budget?.used || 0,
      dailyLimit: boundedInt(env.DAILY_LLM_LIMIT, 6, 16)};
  }

  async function sendReview(id, force = false) {
    const candidate=await db.first("SELECT * FROM stories WHERE id=? AND state IN ('ready','pending')",id);
    if(candidate){const prepared=await createNewsContext(env,{fetcher,now}).prepare(candidate);if(prepared.state!=='ready')return false;if(prepared.editorial&&prepared.story.editorial!==candidate.editorial)await db.run('UPDATE stories SET editorial=?,snippet=? WHERE id=?',JSON.stringify(prepared.editorial),prepared.story.snippet,id);}
    if(!force) {
      const fast=await db.first("SELECT s.* FROM stories s JOIN fast_events f ON f.story_id=s.id WHERE s.id=? AND s.state='ready' AND s.notification='sent' AND length(s.message_id)>0 AND f.kind='news'",id);
      if(fast) {
        const claim=await db.first("UPDATE stories SET notification='sending' WHERE id=? AND state='ready' AND notification='sent' RETURNING id",id);
        if(!claim)return false;
        try {await bot.edit(fast.message_id,newsCard(fast),newsButtons(id,fast.source_url));await db.notified(id,Number(fast.message_id));return true;}
        catch {await db.uncertain(id);return false;}
      }
    }
    let slot=null;
    if(!force){const candidate=await db.first("SELECT priority FROM stories WHERE id=? AND state IN ('ready','pending') AND notification='new'",id);if(!candidate)return false;slot=await reserveNewsDelivery(db,now(),id,candidate.priority>=95);if(!slot)return false;}
    const story = await db.notification(id, force);
    if (!story){await releaseNewsDelivery(db,slot);return false;}
    try {
      await db.run('INSERT INTO fast_budget(day,alerts_used) VALUES(?,1) ON CONFLICT(day) DO UPDATE SET alerts_used=alerts_used+1',new Date(now()).toISOString().slice(0,10));
      const source = [FAST_EDITORIAL_PROVIDER,SOURCE_BRIEF_PROVIDER].includes(JSON.parse(story.editorial).provider) ? story.source_url : null;
      const result = await bot.send(newsCard(story), newsButtons(story.id, source));
      if (!Number.isSafeInteger(result?.message_id)) throw new Error('Missing message ID');
      await db.notified(story.id, result.message_id);
      return true;
    } catch {
      // A failed response may follow a delivered message. Never blindly resend.
      await db.uncertain(story.id);
      return false;
    }
  }

  async function refreshNewsControls({translate=false,id=null,headline=null}={}) {
    if(!active())return{state:'disabled',updated:0};
    const rows=id&&/^[a-f0-9]{32}$/.test(id)?await db.all("SELECT * FROM stories WHERE id=? AND notification='sent' AND state='pending' AND length(message_id)>0",id):await db.all(translate?"SELECT * FROM stories s WHERE notification='sent' AND state='pending' AND json_extract(editorial,'$.provider')='source-original' AND length(message_id)>0 AND published_at>=? AND NOT EXISTS(SELECT 1 FROM channel_jobs j WHERE j.story_id=s.id AND (j.state='approved' OR j.approved_at IS NOT NULL)) ORDER BY published_at DESC LIMIT 4":"SELECT * FROM stories WHERE notification='sent' AND state IN ('pending','ready','approved') AND length(message_id)>0 AND published_at>=? ORDER BY published_at DESC LIMIT 24",now()-2*DAY);
    let updated=0,failed=0,translated=0;
    for(const row of rows)try{if(translate&&row.state==='pending'){const language=await prepareSpanishStory(env,row,{fetcher,now,reviewedHeadline:headline});if(language.state==='ready'&&language.editorial){await bot.edit(row.message_id,newsCard(language.story),newsButtons(row.id));translated++;updated++;continue;}if(headline){failed++;continue;}}await bot.buttons(row.message_id,newsButtons(row.id));updated++;}catch(error){failed++;if(error.status===429)break;}
    return{state:failed?'partial':'updated',selected:rows.length,updated,failed,...(translate?{translated}:{})};
  }

  // Explicit owner test: a reviewed translation of an already collected source.
  // No AI, quota reset, invented source or overwrite of a reviewed edition.
  async function sendTestNews(id,headline) {
    if(!active())return{state:'disabled'};
    if(!/^[a-f0-9]{32}$/.test(id||'')||typeof headline!=='string'||headline!==clean(headline,500)||headline.length<8)return{state:'invalid'};
    const story=await db.first('SELECT * FROM stories WHERE id=?',id),key='manual_news_test:'+id;
    if(!story)return{state:'not-found'};
    const previous=await db.first('SELECT value FROM runtime WHERE key=?',key);
    if(previous)return{state:story.notification==='sent'?'already-sent':story.notification==='uncertain'?'unconfirmed':'in-progress',id};
    if(story.state!=='new'||story.notification!=='new'||story.editorial||story.priority<minimum()||!publicSourceUrl(story.source_url)||story.published_at>now()||story.published_at<now()-DAY)return{state:'not-editable'};
    const numbers=value=>(value.match(/\d+(?:[.,]\d+)*/g)||[]).map(n=>n.replace(',','.'));
    const known=new Set(numbers(story.title+' '+story.snippet));if(numbers(headline).some(n=>!known.has(n)))return{state:'unsupported-number'};
    const editorial={...fastEditorial(headline,story.source),provider:'owner-test-es',strength:null,reasoning:'Traducción manual de prueba del titular recogido; conserva la fuente original.'};
    const reserved=await db.run('INSERT OR IGNORE INTO runtime(key,value) VALUES(?,?)',key,JSON.stringify({at:now()}));if(!reserved.meta?.changes)return{state:'in-progress',id};
    const prepared=await db.first("UPDATE stories SET state='ready',editorial=?,lease_until=0 WHERE id=? AND state='new' AND notification='new' AND editorial IS NULL RETURNING id",JSON.stringify(editorial),id);
    if(!prepared)return{state:'not-editable'};
    await sendReview(id,true);
    const delivered=await db.first('SELECT notification,message_id FROM stories WHERE id=?',id);
    return{state:delivered.notification==='sent'?'sent':delivered.notification==='uncertain'?'unconfirmed':'pending',id,...(delivered.notification==='sent'?{messageId:delivered.message_id}:{})};
  }

  async function deliverPack(id, force = false) {
    const story = await db.claimPack(id, force);
    if (!story) return false;
    try {
      await bot.document(makePack(story), 'WaCapital-' + story.id + '.txt');
      await db.packDone(story.id);
      return true;
    } catch {
      await db.packUncertain(story.id);
      return false;
    }
  }

  async function handleUpdate(update) {
    if (!isOwner(update, env)) return;
    const callback = update.callback_query;
    if (callback) {
      const [action, id] = callback.data.split(':');
      if(action==='vid'){
        const result=await createMotionVideos(env,{fetcher,now}).enqueue(id,callback.message.message_id),text=videoRequestText(result);
        await db.set('video_request:'+id,{at:now(),state:result.state,id:result.id||null,reason:result.reason||result.error||null});
        await bot.answer(callback.id,text).catch(()=>{});
        if(!result.scenes){
          const key='video_click_notice:'+(result.id||id),instant=now();
          const claimed=await db.first("INSERT INTO runtime(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE json_extract(runtime.value,'$.at')<=? OR json_extract(runtime.value,'$.text')!=? RETURNING key",key,JSON.stringify({at:instant,text}),instant-90000,text);
          if(claimed){
            // Reserve before sending: an uncertain status notice must not spam
            // the chat when Telegram retries the same callback.
            const access=result.id&&result.delivery==='uncertain'?await videoReviewUrl(env,result.id,instant):null;
            await bot.send('🎬 '+text,access?{inline_keyboard:[[{text:'Abrir y descargar vídeo',url:access}]]}:undefined,{replyTo:Number(callback.message.message_id),silent:true}).catch(()=>{});
          }
        }
        return;
      }
      await bot.answer(callback.id, 'Procesando revisión').catch(() => {});
      if(action==='vidok'||action==='vidno'){await createVideos(env,{fetcher,now}).review(id,callback.message.message_id,action==='vidok');return;}
      if (/^pick[xit]$/.test(action)) {
        await channels.pick(id,action.at(-1),callback.message.message_id);
        return;
      }
      if (/^(gen[qh]|pair[xqh]|(?:gen|ok|cancel|info|recover|write)[xit])$/.test(action)) {
        await channels.action(action,id,callback.message.message_id);
        return;
      }
      if(action==='approve'&&env.LEGACY_APPROVAL_ENABLED!=='true') {
        const story=await db.first("SELECT * FROM stories WHERE id=? AND state IN ('pending','approved') AND message_id=?",id,String(callback.message.message_id));
        if(story)await bot.edit(callback.message.message_id,newsCard(story),newsButtons(id));
        return;
      }
      if (action === 'visualok' || action === 'visualno') {
        await media.review(id, callback.message.message_id, action === 'visualok');
        return;
      }
      // Resume an interrupted approval without approving a different message
      // or sending a package twice. Both delivery claims remain idempotent.
      const story = await db.review(id, callback.message.message_id, action === 'approve', now()) ||
        (action === 'approve' ? await db.first("SELECT * FROM stories WHERE id=? AND state='approved' AND message_id=?", id, String(callback.message.message_id)) : null);
      if (story?.state === 'approved') {
        await deliverPack(id);
        if (await media.enqueue(id)) await bot.send('🎨 Texto aprobado. Prepararé una ilustración con IA, la portada para X y cinco láminas. Llegarán durante los próximos minutos; después podrás aprobar la versión visual.');
      }
      return;
    }
    const command = update.message?.text?.trim();
    if (command === '/estado' || command === '/start') {
      const result = await status();
      await bot.send('WaCapital · ' + (active() ? 'Activo' : 'Pausado') +
        '\nLlamadas editoriales hoy: ' + result.dailyBackendCalls + '/' + result.dailyLimit +
        '\nEstados: ' + result.states.map(x => x.state + ': ' + x.count).join(', ') +
        '\n/rapido · /pendientes · /paquetes · /revisar ID · /paquete ID · /imagenes ID · /reenviar ID · /publicar ID · /tiktok ID · /auditoria · /redes ID');
    } else if (command === '/conectartiktok') {
      const url = await tiktokConnectUrl(env,now());
      await bot.send(url ? (env.TIKTOK_MODE==='sandbox'?'Conexión de prueba · Sandbox\n\n':'')+'Conecta la cuenta de WaCapital para recibir los carruseles aprobados en TikTok. El enlace caduca en 15 minutos.' :
        'La carga automática necesita activar la aplicación de WaCapital en TikTok for Developers. Mientras se completa, usa «Compartir en TikTok» en un carrusel aprobado para compartir o guardar las láminas desde el móvil.',
        url ? {inline_keyboard:[[{text:'Conectar cuenta de TikTok',url}]]} : undefined);
    } else if (command === '/auditoria') {
      const origin = shareOrigin(env);
      if (origin) await bot.send('📊 WaCapital · Auditoría de redes\n\nRegistra y compara X, Instagram y TikTok. Los datos se guardan en el navegador donde los captures.', {
        inline_keyboard: [[{text: 'Abrir auditor de cuentas', url: origin + '/auditoria'}]]
      });
    } else if(command==='/rapido') {
      const s=await createFast(env,{fetcher,now}).status(),fresh=s.quotes.filter(q=>q.ageSeconds!==null&&q.ageSeconds<=180);
      await bot.send('⚡ WaCapital · Vía rápida\n'+(s.enabled?(s.alertsEnabled?'Avisos activos':'Observación sin avisos'):'Pausada')+
        '\nÚltima revisión: '+(s.last?new Date(s.last.at).toISOString().slice(11,19)+' UTC':'pendiente')+
        '\nAvisos hoy: '+(s.budget?.alerts_used||0)+' · Sin tope diario de noticias'+
        '\nCotizaciones recientes: '+fresh.map(q=>q.name+' ('+q.ageSeconds+' s)').join(', ')+
        '\nFuentes directas: '+s.feeds.filter(f=>f.lastSuccess&&now()-f.lastSuccess<5*60_000).length+'/'+s.feeds.length+
        '\nLas alertas no publican en redes.');
    } else if (command === '/pendientes') {
      const rows = await db.all("SELECT id,title FROM stories WHERE state IN ('ready','pending') AND published_at>=? ORDER BY priority DESC LIMIT 5", now() - DAY);
      await bot.send(rows.length ? rows.map(x => x.title.slice(0, 180) + '\n/revisar ' + x.id).join('\n\n') : 'No hay materiales pendientes recientes.');
    } else if (command === '/paquetes') {
      const rows = await db.all("SELECT id,title,pack_delivery FROM stories WHERE state='approved' ORDER BY approved_at DESC LIMIT 5");
      await bot.send(rows.length ? rows.map(x => x.title.slice(0, 160) + '\nEntrega: ' + x.pack_delivery + '\n/paquete ' + x.id).join('\n\n') : 'Todavía no hay paquetes aprobados.');
    } else if (/^\/revisar [a-f0-9]{32}$/.test(command || '')) {
      const id = command.split(' ')[1];
      // Explicit user retry; old buttons stop working once the new ID is saved.
      if (!await sendReview(id, true)) await bot.send('No se pudo enviar la revisión. Consulta /estado.');
    } else if (/^\/paquete [a-f0-9]{32}$/.test(command || '')) {
      if (!await deliverPack(command.split(' ')[1], true)) await bot.send('No hay un paquete aprobado disponible o falló el envío.');
    } else if (/^\/imagenes [a-f0-9]{32}$/.test(command || '')) {
      const result = await media.status(command.split(' ')[1]);
      const labels = {queued: 'En cola', rendering: 'Preparando imágenes', review: 'Pendiente de tu revisión', approved: 'Versión final aprobada', rejected: 'Imágenes descartadas', blocked: 'Preparación interrumpida'};
      await bot.send(result ? '🎨 Imágenes: ' + labels[result.state] + '\nOriginales entregados: ' + result.assets.filter(x => x.delivery === 'sent').length + '/6' : 'No hay imágenes en preparación para esa noticia.');
    } else if (/^\/reenviar [a-f0-9]{32}$/.test(command || '')) {
      if (!await media.resend(command.split(' ')[1])) await bot.send('No hay imágenes disponibles para reenviar.');
    } else if (/^\/publicar [a-f0-9]{32}$/.test(command || '')) {
      const id=command.split(' ')[1];
      if (!await channels.refreshX(id) && !await media.prepareX(id)) await bot.send('Primero aprueba la versión visual y confirma la entrega de su portada. No se ha publicado nada.');
    } else if (/^\/tiktok [a-f0-9]{32}$/.test(command || '')) {
      if (!await channels.refreshTikTok(command.split(' ')[1])) await bot.send('Aprueba primero las cinco láminas de TikTok para recuperar su botón.');
    } else if (/^\/redes [a-f0-9]{32}$/.test(command || '')) {
      if(!await media.sendSocial(command.split(' ')[1]))await bot.send('Elige una noticia cuyo texto ya hayas aprobado. No se ha publicado nada.');
    }
  }

  async function drainInbox(max = 2) {
    if (!active()) return 0;
    let processed=0;
    for (let n = 0; n < max; n++) {
      const row = await db.claimUpdate(now());
      if (!row) break;
      processed++;
      try {
        await handleUpdate(JSON.parse(row.payload));
        await db.finishUpdate(row.update_id);
      } catch { await db.failUpdate(row.update_id, row.attempts, now()); }
    }
    return processed;
  }

  async function tick({collect=true,inbox=true}={}) {
    if (!active()) return {state: 'paused'};
    const owner = crypto.randomUUID(), instant = now();
    if (!await db.lock('tick', owner, instant, 8 * 60_000)) return {state: 'busy'};
    const result = {at: new Date(instant).toISOString(), state: 'ok', inserted: 0, editorial: 0, notifications: 0};
    let stage = 'inbox';
    try {
      if(inbox)await drainInbox(2);
      stage = 'capacity';
      const size = await db.first('SELECT count FROM story_stats WHERE id=1');
      if (size.count >= 5000) {
        result.state = 'storage-cap';
      } else if(collect) {
        try {
        // This existing endpoint performs RSS aggregation; no provider keys move.
        stage = 'source';
        const source = await net.json(BACKEND + '/api/market/impact-alerts');
        result.sourceStatus = source.status || 'unknown';
        if (['ok', 'partial'].includes(source.status) && Array.isArray(source.alerts)) {
          const candidates = source.alerts.slice(0, 40).filter(a => typeof a.priority === 'number' && a.priority >= minimum())
            .sort((a, b) => b.priority - a.priority || Date.parse(b.publishedAt) - Date.parse(a.publishedAt));
          const incoming=[];
          for (const article of candidates.slice(0, 8)) {
            stage = 'normalize';
            const story = await normalizeStory(article, instant);
            if (story) {
              incoming.push(story);
            }
          }
          stage='insert';result.inserted+=await db.insertMany(incoming,instant);
        }
        }catch(error){result.state='source-unavailable';if(error instanceof ServiceError){result.failure=error.service;result.upstreamStatus=error.status;}}
      }
      if (enabled(env.AI_ENABLED)) {
        stage = 'editorial';
        const pending = await db.next(instant, instant - 6 * 3_600_000);
        if(pending)result.selection=pending.audienceFit;
        const day = new Date(instant).toISOString().slice(0, 10);
        const cap=boundedInt(env.DAILY_LLM_LIMIT,6,16);
        const allowed=env.FAST_ENABLED==='true'&&pending?.priority<95?Math.max(0,cap-2):cap;
        const reserved=pending&&await db.reserve(day,allowed);
        if(pending&&!reserved&&cap>0)result.sourceBrief=await sourceBriefs(env,{now,fetcher}).prepare();
        if (reserved) {
          const story = await db.claim(pending.id, instant);
          if (story) {
            try {
              const raw = await net.json(BACKEND + '/api/analysis/news-angle', {
                method: 'POST', headers: {'Content-Type': 'application/json'},
                body: JSON.stringify({title: story.title, summary: story.snippet, link: story.source_url, tickers: JSON.parse(story.assets), lang: 'es'})
              }, 25_000);
              const editorial = validateEditorial(raw);
              if (!editorial||!spanishEditorialReady({editorial})) throw new Error('Invalid editorial language');
              if (editorial.strength >= strength()) {
                await db.ready(story.id, editorial);
                result.editorial++;
              } else await db.ignore(story.id);
            } catch {
              await db.retry(story.id, instant, story.attempts);
              result.state = 'editorial-unavailable';
            }
          }
        }
      }
      if(!result.editorial&&!result.sourceBrief)result.sourceBrief=await sourceBriefs(env,{now,fetcher}).prepare();
      stage = 'review';
      const review = await db.first("SELECT id FROM stories WHERE state='ready' AND (notification='new' OR (notification='sent' AND EXISTS(SELECT 1 FROM fast_events f WHERE f.story_id=stories.id AND f.kind='news'))) AND published_at>=? AND NOT EXISTS(SELECT 1 FROM runtime c WHERE c.key='news_context:complete-news-v1:'||stories.id AND json_extract(c.value,'$.state')='waiting' AND json_extract(c.value,'$.until')>?) ORDER BY priority DESC,published_at DESC LIMIT 1", instant - DAY,instant);
      if (review && env.TELEGRAM_BOT_TOKEN && env.TELEGRAM_CHAT_ID) {
        result.notifications = Number(await sendReview(review.id));
      }
      {const repair=await sourceBriefs(env,{now,fetcher}).repair();if(repair.story){try{await bot.edit(repair.story.message_id,newsCard(repair.story),newsButtons(repair.story.id));await db.run("UPDATE stories SET editorial=json_remove(editorial,'$.translationNoticePending') WHERE id=? AND state='pending' AND editorial=?",repair.story.id,repair.story.editorial);result.translation='updated';}catch{result.translation='edit-pending';}}}
    } catch (error) {
      result.state = 'source-or-storage-unavailable';
      result.failedStage = stage;
      if (error instanceof ServiceError) {
        result.failure = error.service;
        result.upstreamStatus = error.status;
      }
    }
    finally {
      await db.set('last_tick', result);
      await db.unlock('tick', owner);
    }
    return result;
  }
  return {tick, status, drainInbox, handleUpdate, sendReview, deliverPack,refreshNewsControls,sendTestNews};
}
