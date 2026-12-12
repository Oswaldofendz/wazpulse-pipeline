import test from'node:test';import assert from'node:assert/strict';
import{creatorPlan,creatorEvidence,generateCreatorScript,reviewCreatorGrounding,CREATOR_WRITING_VERSION}from'../src/creator-script.js';
const story={title:'Nvidia faces allegations about chips sent to China',snippet:'An executive is accused of diverting chips to China. Megaspeed is based in Singapore. The components were valued at billions of dollars.'},kit={source:{name:'Fixture',url:'https://example.test'},slides:[{title:'La acusación sobre Nvidia',body:story.title},{title:'Megaspeed',body:story.snippet}]},plan=creatorPlan(story,kit);plan.scenes=plan.scenes.slice(0,3);
const candidate={writingPolicy:CREATOR_WRITING_VERSION,provider:'groq-free',beats:[{headline:'Nvidia y el caso',voice:'Nvidia aparece en una acusación por un presunto desvío de chips a China.',evidenceIds:['source.t0']},{headline:'La sede de Megaspeed',voice:'Megaspeed es una empresa que tiene su sede en Singapur, según el contexto publicado.',evidenceIds:['source.e1']},{headline:'El valor de los componentes',voice:'Los componentes estaban valorados en miles de millones de dólares, según los datos de la noticia.',evidenceIds:['source.e2']}]};
const ok=content=>Response.json({choices:[{finish_reason:'stop',message:{content:JSON.stringify(content)}}]});
test('unsupported consequences fail the separate fact review before narration and preserve actionable feedback',async()=>{
 const draft={...candidate,beats:[{voice:'Megaspeed facilitó el traslado y sus operaciones podrían verse afectadas.',headline:'El impacto',evidence:story.snippet}]};
 await assert.rejects(reviewCreatorGrounding({AI:{run:async()=>({response:{supported:false,issues:[{beat:0,reason:'La evidencia no atribuye esas acciones ni consecuencias.'}]}})}},draft,creatorEvidence(story,plan)),e=>e.message==='script-grounding'&&e.draft===draft&&e.reviewIssues[0].beat===0);
});
test('a provider wait during fact review keeps the candidate and resumes only its review',async()=>{
 const env={GROQ_API_KEY:'test-private-key',GROQ_FREE_VERIFIED:'true',AI:{run:async()=>{throw Error('cloudflare-shared-neuron-quota');}}};let calls=0,pending;
 await assert.rejects(generateCreatorScript(env,story,plan,{fetcher:async()=>++calls===1?ok(candidate):new Response('',{status:429,headers:{'retry-after':'60'}})}),e=>{pending=e.pendingCandidate;return e.message==='editorial-text-providers-wait'&&Boolean(pending);});
 assert.equal(calls,2);const checked=await generateCreatorScript(env,story,plan,{feedback:{reason:'script-grounding-pending',draft:pending},fetcher:async(url,request)=>{calls++;assert.ok(JSON.parse(JSON.parse(request.body).messages[1].content).beats);return ok({supported:true,issues:[]});}});
 assert.equal(calls,3);assert.equal(checked.grounding.version,'evidence-review-v1');assert.equal(checked.provider,'groq-free');
});
