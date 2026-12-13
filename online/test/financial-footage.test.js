import test from'node:test';import assert from'node:assert/strict';
import{footageRelevance}from'../src/footage-relevance.js';import{selectResourceFootage}from'../assets/resource-footage.js';
test('a financial forecast can use document footage without confusing weather forecasts',()=>{
 const score=(detail,key)=>footageRelevance({detail,title:''},key,{version:'phrase-match-v2'}).score;
 assert.ok(score('Mantiene sin cambios su previsión anual de ingresos.','report-reading')>=.65);assert.ok(score('Previsión del tiempo: lluvias en el norte.','report-reading')<.65);
 assert.ok(score('Datos sobre el empleo público.','data-centre')<.65);assert.ok(score('Los servidores públicos presentaron el presupuesto.','server-detail')<.65);
});
test('the physical server subject outranks incidental budget words in the same beat',()=>{
 const story={title:'Plan de inversión tecnológica',snippet:'Se prevé una inversión en servidores.'},plan={version:'news-motion-v10',visualSelection:'phrase-match-v2',minimumRelevance:.65,scenes:[{detail:'La empresa prevé invertir 40 millones de euros en nuevos servidores el próximo año.',title:'Plan de inversión'}]},out=selectResourceFootage(story,plan);
 assert.equal(out.scenes[0].resourceKey,'data-centre');assert.ok(out.scenes[0].visualRelevance.matchedTags.includes('servers'));
});
