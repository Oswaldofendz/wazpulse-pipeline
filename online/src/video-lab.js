import{VIDEO_LAB_FIXTURE as fixture,VIDEO_LAB_VARIANTS}from'../assets/video-lab-fixture.js';import{creatorPlan}from'./creator-script.js';import{createMotionVideos,ensureMotionSchema}from'./motion-videos.js';import{store}from'./store.js';import{digest}from'./domain.js';
export async function videoLab(env,{variant='after',temperature='0.3',action='create'}={}){
 if(env.VIDEO_LAB_ENABLED!=='true')return{state:'disabled'};
 if(!Object.hasOwn(VIDEO_LAB_VARIANTS,variant)||!['0.3','0.5'].includes(temperature)||!['create','step','status'].includes(action))return{state:'invalid-lab-request'};
 const flags=Object.fromEntries(['VIDEO_SCRIPT_V13_ENABLED','GROQ_STRUCTURED_OUTPUT_ENABLED','VIDEO_VOICE_BALANCED_ENABLED','VIDEO_RELEVANT_FOOTAGE_ENABLED','VIDEO_CLEAN_EDIT_ENABLED','VIDEO_AUDIO_POLISH_ENABLED','VIDEO_QUALITY_METRICS_ENABLED','VIDEO_SHORT_SHOTS_ENABLED','VIDEO_ORIGINAL_BED_ENABLED'].map(k=>[k,'false'])),settings={...env,...flags,...VIDEO_LAB_VARIANTS[variant],VIDEO_SCRIPT_TEMPERATURE:temperature,EDGE_VOICE_SPEAKER:'edge-jorge-flow-es-mx'},id=(await digest('video-lab-v1|'+fixture.version+'|'+variant+'|'+temperature)).slice(0,32),db=store(env.DB);
 await ensureMotionSchema(env.DB);
 let row=await db.first('SELECT state,delivery,error,lease_until,duration,plan FROM video_jobs WHERE story_id=?',id);
 if(!row&&action==='create'){
  const source={name:fixture.source,url:fixture.source_url,publishedAt:new Date(fixture.published_at).toISOString()},kit={title:fixture.title,source,quality:{ready:true},slides:[{title:fixture.title,body:fixture.title},{title:'La instalación de prueba',body:fixture.snippet}]},plan=creatorPlan(fixture,kit,settings),instant=Date.now();plan.reelArt.demo=true;plan.lab={fixture:fixture.version,variant,temperature};
  await env.DB.batch([
   env.DB.prepare("INSERT OR IGNORE INTO stories(id,event_key,title,source,source_url,published_at,priority,snippet,state,notification,created_at,approved_at) VALUES(?,?,?,?,?,?,0,?,'approved','sent',?,?)").bind(id,'lab:'+id,fixture.title,fixture.source,fixture.source_url,fixture.published_at,fixture.snippet,instant,instant),
   env.DB.prepare("INSERT OR IGNORE INTO video_jobs(story_id,state,delivery,kit,plan,created_at,updated_at) VALUES(?,'motion-narration','sample',?,?,?,?)").bind(id,JSON.stringify(kit),JSON.stringify(plan),instant,instant),
   env.DB.prepare('INSERT OR IGNORE INTO motion_sources(story_id,parent_id) VALUES(?,?)').bind(id,id)
  ]);return{id,state:'motion-narration',variant,synthetic:true,automaticDelivery:false};
 }
 if(!row)return{id,state:'not-created'};
 if(action==='step')return{id,...await createMotionVideos(settings).step({sampleId:id})};
 const plan=JSON.parse(row.plan);return{id,state:row.state,error:row.error,retryAt:row.lease_until,duration:row.duration,variant,report:plan.productionReport||null,synthetic:true,automaticDelivery:false};
}
