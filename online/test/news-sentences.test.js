import test from'node:test';import assert from'node:assert/strict';import{newsSentences}from'../src/news-sentences.js';import{creatorEvidence,creatorPlan,validateCreatorScript}from'../src/creator-script.js';
test('initialisms do not split the subject from its accusation or change exact source evidence',()=>{
 const title='El ejecutivo acusado en EE.UU. de desviar chips de Nvidia a China.',s={title,snippet:'La empresa está en Singapur. Las autoridades investigan los hechos.'},p={scenes:[]};
 assert.deepEqual(newsSentences(title),[title]);assert.equal(creatorEvidence(s,p).filter(e=>e.id.startsWith('source.t')).length,1);assert.equal(creatorEvidence(s,p)[0].text,title);assert.deepEqual(newsSentences('U.S. authorities investigate. Nvidia has responded.'),['U.S. authorities investigate.','Nvidia has responded.']);
});
test('an allegation cannot become an asserted completed action in a new script',()=>{
 const s={title:'Nvidia executive accused of sending chips to China',snippet:'Investigators accused an executive of sending chips to China. The company is based in Singapore.'},k={source:{name:'Fixture'},slides:[{title:s.title,body:s.title},{title:'La investigación',body:s.snippet}]},p=creatorPlan(s,k),d={beats:[{headline:'Nvidia y la acusación',voice:'Nvidia envió chips a China a través de un ejecutivo de la empresa.',evidenceIds:['source.t0']},{headline:'Investigación abierta',voice:'Los investigadores acusan al ejecutivo de enviar chips a China.',evidenceIds:['source.e0']},{headline:'La sede de la empresa',voice:'La empresa tiene su sede en Singapur, según el contexto de la noticia.',evidenceIds:['source.e1']}]};
 p.scenes=p.scenes.slice(0,3);assert.throws(()=>validateCreatorScript(s,p,d,{fresh:true}),/script-allegation/);
 d.beats[0].voice='El ejecutivo acusado envió chips de Nvidia a China y cometió el desvío.';assert.throws(()=>validateCreatorScript(s,p,d,{fresh:true}),/script-allegation/);
});
