import test from'node:test';import assert from'node:assert/strict';
import{directedPrompt,withDirections,SCRIPT_V13}from'../src/creator-prompt-v13.js';import{closeSchema,groqPayload}from'../src/groq-structured.js';import{creatorPlan}from'../src/creator-script.js';
const story={title:'Una cooperativa abre una instalación solar',snippet:'Los socios financiaron el proyecto. El mantenimiento se revisará cada mes.'},kit={source:{name:'Ficha de prueba'},slides:[{title:story.title,body:story.snippet},{title:'El mantenimiento',body:story.snippet}]};
test('the opt-in prompt keeps instructions in system, data in user, and removes inherited case-specific rules',()=>{
 const plan=creatorPlan(story,kit,{VIDEO_SCRIPT_V13_ENABLED:'true'});assert.equal(plan.scriptPolicy,SCRIPT_V13);assert.equal(creatorPlan(story,kit).scriptPolicy,undefined);const p=directedPrompt({...story,snippet:'dato '.repeat(350)},plan,[{id:'e0',text:'Un hecho'}]);
 assert.deepEqual(Object.keys(p.input),['source','newsContext','evidence']);assert.ok(p.input.newsContext.excerpt.length>650&&p.input.newsContext.excerpt.length<=2200);assert.doesNotMatch(p.system,/Denholm|Tesla|190-200|16–28|14 a 25/);assert.match(p.system,/12–24/);assert.equal(p.schema.properties.beats.items.properties.voice.minLength,1);
});
test('strict schema closes every object and keeps only source-data user messages',()=>{
 const p=directedPrompt(story,creatorPlan(story,kit),[{id:'e0',text:'Un hecho'}]),args={messages:[{role:'system',content:p.system},{role:'user',content:JSON.stringify(p.input)}],response_format:{json_schema:p.schema},temperature:.5},strict=groqPayload(args,{structured:true,strict:true});
 assert.equal(strict.response_format.type,'json_schema');assert.equal(strict.response_format.json_schema.strict,true);assert.equal(strict.messages.length,2);assert.equal(strict.response_format.json_schema.schema.additionalProperties,false);assert.equal(strict.response_format.json_schema.schema.properties.beats.items.additionalProperties,false);assert.equal(p.schema.additionalProperties,undefined);assert.deepEqual(closeSchema({type:'object',properties:{x:{type:'string'}}}).required,['x']);
 assert.equal(groqPayload(args,{structured:true}).messages.filter(m=>m.role==='user').length,1);
});
test('direction metadata survives validation and rejects unknown values before synthesis',()=>{
 const value={beats:[{role:'gancho',tone:'firme',pauseAfter:'corta'},{role:'cierre',tone:'serio',pauseAfter:'media'}]},checked={beats:[{voice:'Un hecho.'},{voice:'Otro hecho.'}]};assert.equal(withDirections(checked,value).beats[1].tone,'serio');value.beats[1].pauseAfter='tres segundos';assert.throws(()=>withDirections(checked,value),/script-direction-metadata/);
});
