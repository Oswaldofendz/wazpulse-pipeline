import {store} from './store.js';
import {digest} from './domain.js';
import {createImages} from './image-providers.js';
import {visualBrief} from './publication.js';
import {scenePlan,SCENE_VERSION} from './scene-plan.js';
import{creatorPhotographPrompt}from'./creator-script.js';
import{VIDEO_STORYBOARD_VERSION,storyboardPhotographPrompt}from'./video-storyboard.js';

const schema=`CREATE TABLE IF NOT EXISTS carousel_images (image_id TEXT PRIMARY KEY,parent_id TEXT REFERENCES stories(id),plan_id TEXT NOT NULL DEFAULT '',position INTEGER NOT NULL DEFAULT 0,state TEXT NOT NULL DEFAULT 'new',manifest TEXT NOT NULL,image TEXT,provider TEXT,request_id TEXT,error TEXT,created_at INTEGER NOT NULL,updated_at INTEGER NOT NULL)`;
const schemas=new WeakMap();
export async function ensureCarouselSchema(binding){
  if(!schemas.has(binding))schemas.set(binding,binding.batch([schema,'CREATE INDEX IF NOT EXISTS carousel_images_plan ON carousel_images(parent_id,plan_id,position)','CREATE INDEX IF NOT EXISTS carousel_images_updated ON carousel_images(updated_at DESC)'].map(sql=>binding.prepare(sql).bind())).catch(error=>{schemas.delete(binding);throw error;}));
  await schemas.get(binding);
}

export function createCarouselImages(env,{fetcher=fetch,now=Date.now,generate}={}){
  const db=store(env.DB),normal=createImages(env,{fetcher,now,generate,cache:'carousel'}),hfFirst=createImages({...env,DAILY_VISUAL_LIMIT:'0'},{fetcher,now,generate,cache:'carousel'});
  async function next(story,kit){
    await ensureCarouselSchema(env.DB);
    const instant=now(),day=new Date(instant).toISOString().slice(0,10),board=kit.videoStyle==='creator-v1'&&kit.videoStoryboard?.version===VIDEO_STORYBOARD_VERSION?kit.videoStoryboard:null,scenes=board?board.scenes:scenePlan(story,kit);
    const portrait=kit.videoStyle==='creator-v1';
    const pinned=!portrait&&kit.visualPlan?.style==='ai'&&/^[a-f0-9]{32}$/.test(kit.visualPlan.id||'')?kit.visualPlan:null;
    const planId=pinned?.id||(await digest(JSON.stringify({version:SCENE_VERSION,title:story.title,excerpt:story.snippet,scenes:scenes.map(({visual,...scene})=>scene),...(portrait?{aspect:'portrait-creator-v1'}:{})}))).slice(0,32);
    const positions=scenes.map((s,i)=>board?s.index:i),base=visualBrief(story);let briefs=scenes.map(scene=>({...base,photoOnly:true,steps:4,...(portrait?{width:576,height:1024}:{}),prompt:board?storyboardPhotographPrompt(scene):portrait?creatorPhotographPrompt(story,scene):scene.prompt,art:{...base.art,mediaKind:'carousel-ai',sceneId:scene.intent,scene:scene.intent}}));
    let briefByPosition=new Map(positions.map((position,i)=>[position,briefs[i]]));
    let rows=await db.all('SELECT * FROM carousel_images WHERE parent_id=? AND plan_id=? ORDER BY position',story.id,planId);
    if(pinned){if(rows.length!==scenes.length)return{state:'blocked',reason:'saved-plan-incomplete'};briefs=rows.map(row=>JSON.parse(row.manifest));briefByPosition=new Map(rows.map((row,i)=>[row.position,briefs[i]]));}
    if(rows.length!==scenes.length){
      const statements=await Promise.all(scenes.map(async(scene,i)=>env.DB.prepare("INSERT OR IGNORE INTO carousel_images(image_id,parent_id,plan_id,position,manifest,created_at,updated_at) VALUES(?,?,?,?,?,?,?)").bind((await digest(story.id+'|'+planId+'|'+positions[i])).slice(0,32),story.id,planId,positions[i],JSON.stringify(briefs[i]),instant,instant)));
      await env.DB.batch(statements);
      rows=await db.all('SELECT * FROM carousel_images WHERE parent_id=? AND plan_id=? ORDER BY position',story.id,planId);
    }
    const backup=kit.imageProvider==='hf-spaces'?hfFirst:normal;
    const finished=()=>({state:'ready',image:rows[0].image,provider:'carousel-ai',brief:briefs[0],frames:rows.map(row=>row.image),plan:pinned||{version:SCENE_VERSION,id:planId,style:'ai',scenes:scenes.map(({index,intent,actor})=>({index,intent,actor}))}});
    const complete=()=>rows.every(row=>row.state==='ready'&&row.image);
    const distinct=()=>!board||new Set(rows.map(row=>row.image)).size===rows.length;
    const progress=()=>({ready:rows.filter(row=>row.state==='ready'&&row.image).length,total:rows.length});
    const fresh=rows.filter(row=>row.state==='new').slice(0,3);
    if(fresh.length){
      const results=await Promise.allSettled(fresh.map(row=>backup.next(row.image_id,briefByPosition.get(row.position),{primaryOnly:true})));
      const failure=results.find(r=>r.status==='rejected');if(failure)throw failure.reason;
      rows=await db.all('SELECT * FROM carousel_images WHERE parent_id=? AND plan_id=? ORDER BY position',story.id,planId);
      if(!complete())return{state:'preparing-images',planId,progress:progress()};
      if(!distinct())return{state:'blocked',reason:'storyboard-duplicate-reference'};
    }
    if(!complete()){
      const missing=rows.filter(row=>row.state!=='ready'||!row.image),keys=missing.map(row=>'image_wait:'+row.image_id);
      const saved=await db.all('SELECT key,value FROM runtime WHERE key IN ('+keys.map(()=>'?').join(',')+')',...keys),waits=new Map(saved.map(r=>[r.key,JSON.parse(r.value)]));
      // An unavailable first frame must not stop other distinct frames.
      const due=missing.filter(row=>(waits.get('image_wait:'+row.image_id)?.until||0)<=instant);
      if(!due.length){const wait=missing.map(row=>waits.get('image_wait:'+row.image_id)).sort((a,b)=>a.until-b.until)[0];return{state:'daily-limit',waitKind:wait.kind,reason:wait.reason,retryAt:wait.until,progress:progress(),planId};}
      const image=due[0],result=await backup.next(image.image_id,briefByPosition.get(image.position));
      if(result.state==='ready'){await db.run('DELETE FROM runtime WHERE key=?','image_wait:'+image.image_id);rows=await db.all('SELECT * FROM carousel_images WHERE parent_id=? AND plan_id=? ORDER BY position',story.id,planId);return complete()?!distinct()?{state:'blocked',reason:'storyboard-duplicate-reference'}:finished():{state:'preparing-images',planId,progress:progress()};}
      const until=result.state==='pending'?instant+60000:result.retryAt||instant+300000;
      await db.set('image_wait:'+image.image_id,{until,kind:result.waitKind||'provider-unavailable',reason:result.reason||'generation-pending'});
      return{...result,retryAt:Math.min(until,...due.slice(1).map(()=>instant+1000)),progress:progress(),planId};
    }
    return distinct()?finished():{state:'blocked',reason:'storyboard-duplicate-reference'};
  }
  return {next};
}
