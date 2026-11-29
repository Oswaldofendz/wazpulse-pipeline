import {store} from './store.js';
import {digest} from './domain.js';
import {createImages,validImage,quotaError} from './image-providers.js';
import {imageLimit} from './image-backups.js';
import {visualBrief} from './publication.js';
import {scenePlan,SCENE_VERSION} from './scene-plan.js';
import{creatorPhotographPrompt}from'./creator-script.js';

const schema=`CREATE TABLE IF NOT EXISTS carousel_images (image_id TEXT PRIMARY KEY,parent_id TEXT REFERENCES stories(id),plan_id TEXT NOT NULL DEFAULT '',position INTEGER NOT NULL DEFAULT 0,state TEXT NOT NULL DEFAULT 'new',manifest TEXT NOT NULL,image TEXT,provider TEXT,request_id TEXT,error TEXT,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL)`;
const schemas=new WeakMap();
export async function ensureCarouselSchema(binding){
  if(!schemas.has(binding))schemas.set(binding,binding.prepare(schema).bind().run().catch(error=>{schemas.delete(binding);throw error;}));
  await schemas.get(binding);
}

export function createCarouselImages(env,{fetcher=fetch,now=Date.now,generate}={}){
  const db=store(env.DB),backup=createImages({...env,DAILY_VISUAL_LIMIT:'0',EDITORIAL_FALLBACK_ENABLED:'false'},{fetcher,now,generate,cache:'carousel'});
  async function next(story,kit){
    await ensureCarouselSchema(env.DB);
    const instant=now(),day=new Date(instant).toISOString().slice(0,10),scenes=scenePlan(story,kit);
    const portrait=kit.videoStyle==='creator-v1';
    const planId=(await digest(JSON.stringify({version:SCENE_VERSION,title:story.title,excerpt:story.snippet,scenes,...(portrait?{aspect:'portrait-creator-v1'}:{})}))).slice(0,32);
    const base=visualBrief(story),briefs=scenes.map(scene=>({...base,photoOnly:true,steps:4,...(portrait?{width:576,height:1024}:{}),prompt:portrait?creatorPhotographPrompt(story,scene):scene.prompt,art:{...base.art,mediaKind:'carousel-ai',sceneId:scene.intent,scene:scene.intent}}));
    let rows=await db.all('SELECT * FROM carousel_images WHERE parent_id=? AND plan_id=? ORDER BY position',story.id,planId);
    if(rows.length!==scenes.length){
      const statements=await Promise.all(scenes.map(async(scene,i)=>env.DB.prepare("INSERT OR IGNORE INTO carousel_images(image_id,parent_id,plan_id,position,manifest,created_at,updated_at) VALUES(?,?,?,?,?,?,?)").bind((await digest(story.id+'|'+planId+'|'+i)).slice(0,32),story.id,planId,i,JSON.stringify(briefs[i]),instant,instant)));
      await env.DB.batch(statements);
      rows=await db.all('SELECT * FROM carousel_images WHERE parent_id=? AND plan_id=? ORDER BY position',story.id,planId);
    }
    // New UTC days can resume failed generations. A crash or lost response
    // never repeats the same provider call within that day.
    const retry=rows.filter(row=>!row.image&&!['waiting','waiting-hf'].includes(row.state)&&instant-row.updated_at>=86400000);
    if(retry.length){
      await env.DB.batch(retry.map(row=>env.DB.prepare("UPDATE carousel_images SET state='new',provider=NULL,request_id=NULL,error=NULL,updated_at=? WHERE image_id=? AND image IS NULL").bind(instant,row.image_id)));
      for(const row of retry)Object.assign(row,{state:'new',provider:null,request_id:null,error:null,updated_at:instant});
    }
    const fresh=rows.filter(row=>row.state==='new');
    if(fresh.length){
      const cap=kit.imageProvider==='hf-spaces'?0:imageLimit(env.DAILY_VISUAL_LIMIT,3,30);
      const reserved=cap>=fresh.length&&await db.first("INSERT INTO visual_budget(day,used) SELECT ?,? WHERE NOT EXISTS(SELECT 1 FROM runtime WHERE key=?) ON CONFLICT(day) DO UPDATE SET used=used+excluded.used WHERE visual_budget.used+excluded.used<=? RETURNING used",day,fresh.length,'cloudflare_exhausted:'+day,cap);
      if(reserved){
        await env.DB.batch(fresh.map(row=>env.DB.prepare("UPDATE carousel_images SET state='calling',provider='cloudflare',updated_at=? WHERE image_id=? AND state='new'").bind(instant,row.image_id)));
        const results=await Promise.all(fresh.map(async row=>{
          let timer;
          try{
            const brief=briefs[row.position];
            if(!env.AI&&!generate)throw Error('binding');
            const task=generate?generate(brief):Promise.resolve(env.AI.run(brief.model,{prompt:brief.prompt,steps:4,...(portrait?{width:576,height:1024}:{})})).then(result=>result.image);
            const image=await Promise.race([task,new Promise((_,reject)=>{timer=setTimeout(()=>reject(Error('timeout')),15000);})]);
            if(!validImage(image)||image.length>1700000)throw Error('invalid-image');
            return {row,image,state:'ready',error:null};
          }catch(error){return {row,image:null,state:'fallback',error:quotaError(error)?'provider-quota':'generation-unconfirmed',quota:quotaError(error)};}
          finally{clearTimeout(timer);}
        }));
        await env.DB.batch(results.map(result=>env.DB.prepare('UPDATE carousel_images SET state=?,image=?,error=?,updated_at=? WHERE image_id=?').bind(result.state,result.image,result.error,instant,result.row.image_id)));
        if(results.some(result=>result.quota))await db.set('cloudflare_exhausted:'+day,true);
        for(const result of results)Object.assign(result.row,{state:result.state,image:result.image,error:result.error,provider:'cloudflare'});
        if(rows.some(row=>row.state!=='ready'))return {state:'preparing-images',planId};
      }else{
        await env.DB.batch(fresh.map(row=>env.DB.prepare("UPDATE carousel_images SET state='fallback',error='daily-image-cap',updated_at=? WHERE image_id=?").bind(instant,row.image_id)));
        return {state:'preparing-images',planId};
      }
    }
    const missing=rows.find(row=>row.state!=='ready'||!row.image);
    if(missing){
      const result=await backup.next(missing.image_id,briefs[missing.position]);
      return {state:result.state==='ready'?'preparing-images':result.state,provider:result.provider,reason:result.reason,waitSeconds:result.waitSeconds,retryAt:result.retryAt,planId};
    }
    return {state:'ready',image:rows[0].image,provider:'carousel-ai',brief:briefs[0],frames:rows.map(row=>row.image),plan:{version:SCENE_VERSION,id:planId,style:'ai',scenes:scenes.map(({index,intent,actor})=>({index,intent,actor}))}};
  }
  return {next};
}
