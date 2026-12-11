import {store} from './store.js';
import{licensedNewsPath}from'./news-archive-scenes.js';
import {readBounded, ServiceError} from './io.js';
import {trump} from './portraits.js';
import {CHART_PIXEL} from './market-graph.js';
import {backupImage,configuredImageBackups,imageLimit} from './image-backups.js';
import {Buffer} from 'node:buffer';
import {submitHfImage,pollHfImage,hfAccount,HF_SPACE,HF_ZSPACE} from './hf-images.js';
import {withHfConnection} from './hf-connection.js';
import {hfFailure,nextUtcDay} from './media-quota.js';
import {primaryImage,cloudflareQuotaError,PRIMARY_ATTEMPTS} from './image-primary.js';
import{classicImage,classicLimit}from'./free-image-backup.js';
import{nextModelScope,modelscopeEnabled}from'./modelscope.js';

const HORDE = 'https://aihorde.net/api/v2';
const headers = {'Content-Type': 'application/json', apikey: '0000000000', 'Client-Agent': 'WaCapital:1.0:https://github.com/Oswaldofendz/wazpulse-pipeline'};
export const validImage = image => {
  if(typeof image!=='string'||image.length<100||image.length>2400000||!/^[A-Za-z0-9+/=]+$/.test(image))return false;
  const bytes=Buffer.from(image.slice(0,32),'base64');
  return bytes[0]===255&&bytes[1]===216&&bytes[2]===255||[137,80,78,71,13,10,26,10].every((v,i)=>bytes[i]===v)||bytes.toString('ascii',0,4)==='RIFF'&&bytes.toString('ascii',8,12)==='WEBP';
};
export const quotaError = cloudflareQuotaError;
// Horde's published terms restrict cryptocurrency/blockchain uses. Restrict the
// integration to non-crypto subjects, including when crypto appears in extract.
export const hordeEligible = brief => !/\b(?:bitcoin|btc|ethereum|eth|crypto\w*|cripto\w*|blockchain|nfts?|bybit|binance|coinbase|kraken|okx|stablecoins?|defi|altcoins?|solana|dogecoin|token\w*)\b/i.test(JSON.stringify({title:brief.sourceTitle||'',headline:brief.title,extract:brief.sourceExtract||''}));

// Every submission is claimed before contacting a provider. An uncertain call
// never repeats that provider; another eligible generator can finish it.
export function createImages(env, {fetcher = fetch, now = Date.now, generate,cache='story',connection=env.HF_PERSISTENT_CONNECTION_ENABLED==='true'?withHfConnection:null} = {}) {
  const database = store(env.DB);
  // Both caches share provider budgets and failure claims. The internal cache
  // selector is fixed, never an SQL identifier supplied by a request.
  const query=sql=>cache==='carousel'?sql.replace(/\bchannel_images\b/g,'carousel_images').replace(/\bstory_id\b/g,'image_id'):sql;
  const db={...database,first:(sql,...args)=>database.first(query(sql),...args),run:(sql,...args)=>database.run(query(sql),...args)};
  async function ready(id,brief,image,provider,instant){
    if(!validImage(image)||cache==='carousel'&&image.length>1700000)throw new ServiceError('invalid-image');
    await db.run("UPDATE channel_images SET state='ready',manifest=?,image=?,provider=?,request_id=NULL,error=NULL,updated_at=? WHERE story_id=?",JSON.stringify(brief),image,provider,instant,id);
    return {state:'ready',image,brief,provider};
  }
  async function local(id,brief,reason,instant){
    // No icon/template substitution when generators are unavailable. Completed
    // factual market charts and previously approved assets remain readable.
    const circuits=await db.all("SELECT value FROM runtime WHERE key GLOB 'hf_space_circuit:*'");
    const waits=circuits.map(r=>JSON.parse(r.value).until).filter(n=>n>instant);
    const day=new Date(instant).toISOString().slice(0,10),record=await db.first('SELECT value FROM runtime WHERE key=?','image_primary:'+id+':'+day),primary=record?JSON.parse(record.value):null;
    if(env.POLLINATIONS_CLASSIC_ENABLED==='true'&&classicLimit(env)){
      const [a,h,s,b]=await Promise.all([db.first('SELECT value FROM runtime WHERE key=?','image_attempt:'+id+':pollinations-classic:'+day),db.first("SELECT value FROM runtime WHERE key='image_health:pollinations-classic'"),db.first("SELECT value FROM runtime WHERE key='pollinations_classic_slot'"),db.first("SELECT used FROM image_provider_budget WHERE day=? AND provider='pollinations-classic'",day)]);
      const attempt=a?JSON.parse(a.value):null;
      if((attempt?.attempts||0)<3&&(b?.used||0)<classicLimit(env))waits.push(Math.max(instant+60000,attempt?.retryAt||0,h?JSON.parse(h.value).until:0,s?JSON.parse(s.value).until:0));
    }
    const primaryRetry=primary?primary.attempts>=PRIMARY_ATTEMPTS?nextUtcDay(instant):primary.retryAt:null;
    const waitKind=/daily.cap/.test(reason)?'internal-cap':/unconfirmed|uncertain/.test(reason)?'unconfirmed':primary?.kind==='provider-quota'?'provider-quota':'provider-unavailable';
    return {state:'daily-limit',waitKind,reason,retryAt:Math.max(instant+60000,Math.min(nextUtcDay(instant),primaryRetry||instant+300000,...(waits.length?waits:[instant+300000])))};
  }
  async function external(id,brief,day,instant){
    for(const provider of configuredImageBackups(env)){
      const circuit=await db.first('SELECT value FROM runtime WHERE key=?','image_circuit:'+day+':'+provider.id);
      if(circuit&&JSON.parse(circuit.value).until>instant)continue;
      const key='image_attempt:'+id+':'+provider.id;
      if(!(await db.run('INSERT OR IGNORE INTO runtime(key,value) VALUES(?,?)',key,JSON.stringify({state:'claimed',at:instant}))).meta?.changes)continue;
      await db.run('INSERT OR IGNORE INTO image_provider_budget(day,provider,used) VALUES(?,?,0)',day,provider.id);
      const reserved=await db.first('UPDATE image_provider_budget SET used=used+1 WHERE day=? AND provider=? AND used<? RETURNING used',day,provider.id,imageLimit(env[provider.limit]));
      if(!reserved){await db.set(key,{state:'skipped',reason:'daily-cap',at:instant});continue;}
      await db.run("UPDATE channel_images SET state='calling',provider=?,request_id=NULL,updated_at=? WHERE story_id=?",provider.id,instant,id);
      try{
        const image=await backupImage(provider,brief,env,fetcher);await db.set(key,{state:'ready',at:instant});
        return await ready(id,brief,image,provider.id,instant);
      }catch(error){
        const status=Number.isInteger(error?.status)?error.status:0;
        await db.set(key,{state:status?'failed':'uncertain',status,reason:error instanceof ServiceError?error.service:'network',at:instant});
        await db.set('image_circuit:'+day+':'+provider.id,{until:[401,402,403,429].includes(status)?Date.parse(day+'T00:00:00Z')+86400000:instant+300000,status});
        await db.run("UPDATE channel_images SET state='fallback',error=?,updated_at=? WHERE story_id=?",provider.id+'-unavailable',instant,id);
      }
    }
    return null;
  }
  async function json(path, options = {}) {
    const response = await fetcher(HORDE + path, {...options, headers, redirect:'manual', signal:AbortSignal.timeout(15_000)});
    if (!response.ok) throw new ServiceError('horde-http', response.status);
    return JSON.parse(await readBounded(response, 2_500_000));
  }
  async function next(id, brief, {primaryOnly=false}={}) {
    const instant = now(), day = new Date(instant).toISOString().slice(0,10);
    await db.run('INSERT OR IGNORE INTO channel_images(story_id,manifest,created_at,updated_at) VALUES(?,?,?,?)',id,JSON.stringify(brief),instant,instant);
    let row = await db.first('SELECT * FROM channel_images WHERE story_id=?',id);
    if(brief.art?.mediaKind==='licensed-context'&&row.state==='new'&&licensedNewsPath(brief.art.archivePath)){
      try{const r=await env.ASSETS.fetch(new Request('https://assets.local'+brief.art.archivePath)),image=Buffer.from(await r.arrayBuffer()).toString('base64');if(r.ok&&validImage(image))return ready(id,brief,image,'licensed-context',instant);}catch{}
      return{state:'daily-limit',waitKind:'provider-unavailable',reason:'archive-resource-unavailable',retryAt:instant+300000};
    }
    if(row.state==='ready'&&row.provider==='editorial-local'){
      await db.run("UPDATE channel_images SET state='new',image=NULL,provider=NULL,manifest=?,updated_at=? WHERE story_id=?",JSON.stringify(brief),instant,id);
      row={...row,state:'new',image:null,provider:null,manifest:JSON.stringify(brief)};
    }
    if(brief.art?.mediaKind==='market-chart'&&row.state==='new') {
      await db.run("UPDATE channel_images SET state='ready',image=?,provider='data-chart',updated_at=? WHERE story_id=?",CHART_PIXEL,instant,id);
      return {state:'ready',image:CHART_PIXEL,brief,provider:'data-chart'};
    }
    if(brief.art?.mediaKind==='official-portraits'&&row.state==='new') {
      await db.run("UPDATE channel_images SET state='ready',image=?,provider='official-portraits',updated_at=? WHERE story_id=?",trump,instant,id);
      return {state:'ready',image:trump,brief,provider:'official-portraits'};
    }
    if(row.state==='ready'&&!row.image) {
      await db.run("UPDATE channel_images SET state='new',provider=NULL,request_id=NULL,updated_at=? WHERE story_id=?",instant,id);
      await db.run("DELETE FROM runtime WHERE key=?",'retention_channel:'+id);
      row={...row,state:'new'};
    }
    if(row.state==='ready')return {state:'ready',image:row.image,brief:JSON.parse(row.manifest),provider:row.provider};
    if(row.state==='blocked')return {state:'blocked',reason:row.error||'submission-uncertain'};
    if(row.state==='calling'){
      const ownedHorde=row.provider==='horde'&&/^[a-f0-9-]{36}$/.test(row.request_id||'');
      const ownedHf=row.provider==='hf-spaces'&&/^(?:z\|)?[a-f0-9]{32}(?::[a-zA-Z0-9-]{1,100})?$/.test(row.request_id||'');
      if(ownedHorde||ownedHf){row={...row,state:ownedHorde?'waiting':'waiting-hf'};await db.run('UPDATE channel_images SET state=? WHERE story_id=?',row.state,id);}
      else{
        if(row.request_id)await db.set('image_orphan:'+id,{provider:row.provider,requestId:row.request_id,at:row.updated_at,reason:'request-owner-mismatch'});
        await db.set('image_attempt:'+id+':'+row.provider,{state:'uncertain',at:row.updated_at});
        await db.run("UPDATE channel_images SET state='fallback',request_id=NULL,error='submission-uncertain' WHERE story_id=?",id);row={...row,state:'fallback',request_id:null};
      }
    }
    if(['waiting','waiting-hf'].includes(row.state)){
      const validOwner=row.state==='waiting'?row.provider==='horde'&&/^[a-f0-9-]{36}$/.test(row.request_id||''):row.provider==='hf-spaces'&&/^(?:z\|)?[a-f0-9]{32}(?::[a-zA-Z0-9-]{1,100})?$/.test(row.request_id||'');
      if(!validOwner){if(row.request_id)await db.set('image_orphan:'+id,{provider:row.provider,requestId:row.request_id,at:row.updated_at,reason:'request-owner-mismatch'});await db.run("UPDATE channel_images SET state='fallback',request_id=NULL,error='request-owner-mismatch' WHERE story_id=?",id);row={...row,state:'fallback',request_id:null};}
    }
    const saved = JSON.parse(row.manifest);
    if(modelscopeEnabled(env,'image')){
      const existing=await db.first('SELECT value FROM runtime WHERE key=?','modelscope_job:image:'+id);
      if(existing&&JSON.parse(existing.value).taskId){const result=await nextModelScope(env,'image',id,saved.prompt,{fetcher,now,portrait:saved.height>saved.width,onReady:image=>ready(id,saved,image,'modelscope',now())});return result.state==='ready'?{...result,brief:saved}:{...result,state:'pending',provider:'modelscope'};}
    }
    if(row.state==='waiting-hf'){
      try{
        const account=await hfAccount(env,fetcher,instant),token=account.usable?env.HF_SPACES_TOKEN:undefined;
        if(account.configured&&!account.usable)return {state:'pending',provider:'hf-spaces'};
        const result=connection?await connection(env,apiFetch=>pollHfImage(row.request_id,apiFetch,token),row.request_id.startsWith('z|')?HF_ZSPACE:HF_SPACE):await pollHfImage(row.request_id,fetcher,token);
        if(result.state==='ready')return await ready(id,saved,result.image,'hf-spaces',instant);
        if(result.state==='pending'&&instant-row.updated_at>180000){await db.set('image_orphan:'+id,{provider:'hf-spaces',requestId:row.request_id,at:row.updated_at,reason:'provider-timeout'});await db.run("UPDATE channel_images SET state='fallback',request_id=NULL,error='hf-timeout',updated_at=? WHERE story_id=?",instant,id);return{state:'pending'};}
        if(result.state==='failed'){
          const model=row.request_id.startsWith('z|')?'z-image-turbo':'flux',failure=await hfFailure(env,account.identity,result,instant,model);
          await db.set('image_attempt:'+id+':hf-spaces:'+model+':'+account.identity,{state:'failed',at:instant,retryAt:failure.until});
          await db.run("UPDATE channel_images SET state='fallback',error=?,updated_at=? WHERE story_id=?",'hf-unavailable:'+result.reason,instant,id);
        }
      }catch{await db.run("UPDATE channel_images SET state='fallback',error='hf-unavailable',updated_at=? WHERE story_id=?",instant,id);}
      return {state:'pending',provider:'hf-spaces'};
    }
    if(['new','fallback'].includes(row.state)){
      const result=await primaryImage(env,id,saved,{now:instant,generate,previous:row,valid:image=>validImage(image)&&(cache!=='carousel'||image.length<=1700000),onReady:image=>ready(id,saved,image,'cloudflare',instant),onClaim:()=>db.run("UPDATE channel_images SET state='calling',provider='cloudflare',request_id=NULL,error=NULL,updated_at=? WHERE story_id=?",instant,id)});
      if(result.state==='ready')return{state:'ready',image:result.image,brief:saved,provider:'cloudflare'};
      if(result.kind==='content-rejected'){await db.run("UPDATE channel_images SET state='blocked',error='content-rejected',request_id=NULL WHERE story_id=?",id);return{state:'blocked',reason:'content-rejected'};}
      if(row.state==='new'||result.state==='failed')await db.run("UPDATE channel_images SET state='fallback',error=? WHERE story_id=?",result.kind,id);
      row={...row,state:'fallback'};
      if(primaryOnly)return{state:'pending',reason:result.kind,retryAt:result.retryAt};
    }
    if(row.state==='fallback') {
      const alternative=await external(id,saved,day,instant);if(alternative)return alternative;
      const scoped=await nextModelScope(env,'image',id,saved.prompt,{fetcher,now,portrait:saved.height>saved.width,onReady:image=>ready(id,saved,image,'modelscope',now())});
      if(scoped.state==='ready')return{...scoped,brief:saved};
      if(scoped.state==='pending')return scoped;
      const independent=await classicImage(env,id,saved,{fetcher,now,onReady:image=>ready(id,saved,image,'pollinations-classic',now())});
      if(independent.state==='ready')return{...independent,brief:saved};
      if(env.HF_SPACES_ENABLED==='true')for(const model of env.HF_SPACES_MODEL==='z-image-turbo'?['z-image-turbo','flux']:['flux','z-image-turbo']){
        const account=await hfAccount(env,fetcher,instant),token=account.usable?env.HF_SPACES_TOKEN:undefined;
        if(account.configured&&!account.usable)break;
        const circuits=await db.all('SELECT value FROM runtime WHERE key IN (?,?)','hf_space_circuit:'+account.identity,'hf_space_circuit:'+account.identity+':'+model);
        const claim='image_attempt:'+id+':hf-spaces:'+model+':'+account.identity;
        // D1 limits LIKE/GLOB patterns to 50 bytes. Real image IDs make the
        // legacy-attempt pattern longer than that; use an indexed key range.
        const prefix='image_attempt:'+id+':hf-spaces:'+model+':',suffix=':'+account.identity;
        const prior=await db.first("SELECT value FROM runtime WHERE key>=? AND key<? AND substr(key,-?)=? ORDER BY json_extract(value,'$.at') DESC LIMIT 1",prefix,prefix+'\uffff',suffix.length,suffix);
        const previous=prior?JSON.parse(prior.value):null;
        if(previous&&(previous.retryAt||previous.at+86400000)>instant)continue;
        if(!circuits.some(circuit=>JSON.parse(circuit.value).until>instant)&&await db.first("INSERT INTO runtime(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE COALESCE(json_extract(runtime.value,'$.retryAt'),json_extract(runtime.value,'$.at')+86400000)<=? RETURNING key",claim,JSON.stringify({state:'claimed',at:instant,retryAt:instant+86400000}),instant)){
          await db.run("INSERT OR IGNORE INTO image_provider_budget(day,provider,used) VALUES(?,'hf-spaces',0)",day);
          const reserved=await db.first("UPDATE image_provider_budget SET used=used+1 WHERE day=? AND provider='hf-spaces' AND used<? RETURNING used",day,imageLimit(env.DAILY_HF_SPACES_LIMIT,12));
          if(reserved){
            await db.run("UPDATE channel_images SET state='calling',provider='hf-spaces',request_id=NULL,updated_at=? WHERE story_id=?",instant,id);
            let submitted=false;
            try{
              let immediate;
              const begin=async apiFetch=>{const eventId=await submitHfImage(saved,apiFetch,model,token);await db.run("UPDATE channel_images SET state='waiting-hf',request_id=?,error=NULL,updated_at=? WHERE story_id=?",eventId,instant,id);submitted=true;if(connection)immediate=await pollHfImage(eventId,apiFetch,token);};
              if(connection)await connection(env,begin,model==='z-image-turbo'?HF_ZSPACE:HF_SPACE);else await begin(fetcher);
              if(immediate?.state==='ready')return await ready(id,saved,immediate.image,'hf-spaces',instant);
              if(immediate?.state==='failed'){
                const failure=await hfFailure(env,account.identity,immediate,instant,model);
                await db.set(claim,{state:'failed',at:instant,retryAt:failure.until});
                await db.run("UPDATE channel_images SET state='fallback',request_id=NULL,error='hf-confirmed-failure',updated_at=? WHERE story_id=?",instant,id);
                continue;
              }
              return {state:'pending',provider:'hf-spaces'};
            }catch(error){
              if(submitted)return {state:'pending',provider:'hf-spaces'};
              await db.set(claim,{state:'uncertain',at:instant});
              if([401,403,429,503].includes(error?.status))await hfFailure(env,account.identity,{reason:error.message},instant,model);
              await db.run("UPDATE channel_images SET state='fallback',error=?,updated_at=? WHERE story_id=?",'hf-submission-unconfirmed:'+Number(error.status||0),instant,id);
            }
          }else await db.set(claim,{state:'skipped',at:instant,retryAt:nextUtcDay(instant)});
        }
      }
      if(env.HORDE_ENABLED!=='true')return local(id,saved,'ai-providers-unavailable',instant);
      if(!hordeEligible(saved))return local(id,saved,'horde-subject-restricted',instant);
      const cap=imageLimit(env.DAILY_HORDE_LIMIT,2);
      await db.run("INSERT OR IGNORE INTO image_provider_budget(day,provider,used) VALUES(?,'horde',0)",day);
      const claim='image_attempt:'+id+':horde',previous=await db.first('SELECT value FROM runtime WHERE key=?',claim);
      if(previous&&instant-JSON.parse(previous.value).at<86400000)return local(id,saved,'horde-submission-uncertain',instant);
      if(!(await db.first("INSERT INTO runtime(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE json_extract(runtime.value,'$.at')<=? RETURNING key",claim,JSON.stringify({state:'calling',at:instant}),instant-86400000)))return local(id,saved,'horde-submission-uncertain',instant);
      if(!await db.first("UPDATE image_provider_budget SET used=used+1 WHERE day=? AND provider='horde' AND used<? RETURNING used",day,cap)){await db.run('DELETE FROM runtime WHERE key=?',claim);return local(id,saved,'ai-daily-cap',instant);}
      await db.run("UPDATE channel_images SET state='calling',provider='horde',request_id=NULL,updated_at=?,error='submission-uncertain' WHERE story_id=?",instant,id);
      try {
        const result=await json('/generate/async',{method:'POST',body:JSON.stringify({prompt:saved.prompt,params:{width:512,height:512,steps:4,n:1,sampler_name:'k_euler',cfg_scale:1},models:['Flux.1-Schnell fp8 (Compact)'],nsfw:false,censor_nsfw:true,r2:false,shared:true,trusted_workers:true,allow_downgrade:true})});
        if(typeof result.id!=='string'||! /^[a-f0-9-]{36}$/.test(result.id))throw new ServiceError('horde-id');
        await db.run("UPDATE channel_images SET state='waiting',request_id=?,error=NULL,updated_at=? WHERE story_id=?",result.id,instant,id);
        return {state:'pending'};
      } catch {
        await db.set('image_attempt:'+id+':horde',{state:'uncertain',at:instant});
        await db.run("UPDATE channel_images SET state='fallback',request_id=NULL,error='horde-submission-uncertain' WHERE story_id=?",id);
        return local(id,saved,'horde-submission-uncertain',instant);
      }
    }
    if(row.state==='waiting') {
      const wait=/^\d{2,3}$/.test(String(env.IMAGE_BACKUP_WAIT_SECONDS))?Math.max(60,Math.min(600,Number(env.IMAGE_BACKUP_WAIT_SECONDS))):120;
      // Poll failures never start another generation and never notify repeatedly.
      let check;
      try {check=await json('/generate/check/'+row.request_id);}catch{return {state:'pending'};}
      if(check.faulted||check.is_possible===false) {
        await db.run("UPDATE channel_images SET state='fallback',request_id=NULL,error='horde-unavailable',updated_at=? WHERE story_id=?",instant,id);
        return local(id,saved,'horde-unavailable',instant);
      }
      if(!check.done){
        if(instant-row.updated_at>=wait*1000){
          await json('/generate/status/'+row.request_id,{method:'DELETE'}).catch(()=>{});
          await db.run("UPDATE channel_images SET state='fallback',request_id=NULL,error='horde-timeout',updated_at=? WHERE story_id=?",instant,id);
          return local(id,saved,'horde-timeout',instant);
        }
        return {state:'pending',provider:'horde',waitSeconds:Number.isFinite(check.wait_time)?check.wait_time:null};
      }
      let result;
      try {result=await json('/generate/status/'+row.request_id);}catch{return {state:'pending'};}
      const image=result.generations?.[0]?.img;
      if(result.generations?.[0]?.censored||!validImage(image)) {
        await db.run("UPDATE channel_images SET state='blocked',error='horde-image-invalid',updated_at=? WHERE story_id=?",instant,id);
        return {state:'blocked',reason:'horde-image-invalid'};
      }
      await db.run("UPDATE channel_images SET state='ready',image=?,error=NULL,updated_at=? WHERE story_id=?",image,instant,id);
      return {state:'ready',image,brief:saved,provider:'horde'};
    }
    return {state:'pending'};
  }
  return {next};
}
