import test from'node:test';import assert from'node:assert/strict';
import{scriptQuantities,validateScriptQuality,SCRIPT_GUARDS}from'../src/script-quality.js';
import{creatorPlan,creatorEvidence,validateCreatorScript,normalizeCreatorNumbers}from'../src/creator-script.js';

const evidence=[{text:'The value locked fell 92% in 17 days.'},{text:'Staked BTC dropped from 41,600 to 5,400 in eight days, with an exchange withdrawing an estimated 33,000 bitcoin before discontinuing service.'}];
const hook={voice:'Un exchange retira miles de bitcoins de un servicio de staking.',headline:'Salida del servicio'};
test('quantity reader retains typed values and spans in digits and spoken Spanish',()=>{
 const text='De cuarenta y un mil seiscientos bitcoins a cinco mil cuatrocientos bitcoins, un noventa y dos por ciento en ocho días.';
 const q=scriptQuantities(text);assert.deepEqual(q.map(({value,unit})=>({value,unit})),[{value:41600,unit:'btc'},{value:5400,unit:'btc'},{value:92,unit:'percent'},{value:8,unit:'days'}]);assert.equal(text.slice(q[2].start,q[2].end),'noventa y dos por ciento');
 assert.deepEqual(scriptQuantities('3.3 billion dollars; 1,250 BTC; 1.250 euros; 2,5%; mil euros.').map(q=>[q.value,q.unit]),[[3300000000,'usd'],[1250,'btc'],[1250,'eur'],[2.5,'percent'],[1000,'eur']]);
});
test('a percentage cannot migrate from the title period to an excerpt period',()=>{
 const beat={voice:'En ocho días los depósitos pasaron de cuarenta y un mil seiscientos a cinco mil cuatrocientos bitcoins, una disminución del noventa y dos por ciento.',headline:'Cambian los depósitos'};
 assert.throws(()=>validateScriptQuality([hook,beat],evidence),e=>e.message==='script-period-binding'&&e.beatIndex===1&&e.reviewIssues[0].reason.includes('periodo'));
 assert.throws(()=>validateScriptQuality([hook,{...beat,voice:'Los depósitos cayeron 92% en 8 días.'}],evidence),/script-period-binding/);
});
test('punctuation separates quantities instead of adding adjacent spoken numbers',()=>{
 assert.deepEqual(scriptQuantities('ocho, dos por ciento').map(q=>[q.value,q.unit]),[[8,null],[2,'percent']]);
 assert.deepEqual(scriptQuantities('twenty-one percent').map(q=>[q.value,q.unit]),[[21,'percent']]);
});
test('amounts and periods can be reported separately without inventing a percentage',()=>{
 const beats=[hook,{voice:'El valor depositado bajó 92% en 17 días.',headline:'El valor depositado cae'},{voice:'En ocho días el saldo pasó de 41,600 a 5,400 bitcoins.',headline:'Menos bitcoins en staking'}];
 assert.equal(validateScriptQuality(beats,evidence).version,SCRIPT_GUARDS);
});
test('an arithmetically inconsistent percent is rejected even when its period exists',()=>{
 const beat={voice:'Los depósitos pasaron de 41,600 bitcoins a 5,400 bitcoins, una caída de 92%.',headline:'Caída de depósitos'};
 assert.throws(()=>validateScriptQuality([hook,beat],evidence),/script-change-binding/);
 assert.throws(()=>validateScriptQuality([hook,{...beat,voice:'Los depósitos pasaron de 41,600 a 5,400 bitcoins, una caída de 92%.'}],evidence),/script-change-binding/);
 assert.equal(validateScriptQuality([hook,{...beat,voice:'El valor cayó 92% en 17 días, según la fuente.'}],evidence).quantityBindingsChecked,true);
});
test('a missing percent written in words cannot bypass the check',()=>{
 assert.throws(()=>validateScriptQuality([hook,{voice:'El saldo cayó noventa y cinco por ciento.',headline:'El cambio'}],evidence),/script-quantity-binding/);
});
test('a fluent closing cannot invent a comparison with other companies',()=>{
 const facts=[{text:'La empresa no publica un objetivo de precio.'}],beat={voice:'A diferencia de otras firmas, no publica un objetivo de precio.',headline:'La previsión',evidence:facts[0].text};
 assert.throws(()=>validateScriptQuality([hook,beat],facts),e=>e.message==='script-peer-comparison'&&e.beatIndex===1);
 assert.equal(validateScriptQuality([hook,{...beat,voice:'La empresa no publica un objetivo de precio para sus acciones.'}],facts).quantityBindingsChecked,true);
});
test('editorial labels are directions, never additional factual evidence in guarded plans',()=>{
 const story={title:'Bitcoin deposits fall as an exchange leaves a service',snippet:'The exchange withdrew bitcoins before discontinuing its staking service.'},kit={source:{name:'Fixture',url:'https://example.test'},slides:[{title:'36.000 bitcoins evaporados',body:story.title},{title:'Un titular editorial',body:story.snippet}]},plan=creatorPlan(story,kit,{VIDEO_SCRIPT_GUARDS_ENABLED:'true'});
 const evidence=creatorEvidence(story,plan);assert.ok(evidence.every(e=>e.id.startsWith('source.')));assert.ok(!evidence.some(e=>e.text.includes('36.000')));assert.ok(evidence.some(e=>e.text===story.snippet));
});
test('implicit shared scales are left to factual review rather than guessed arithmetic',()=>{
 const data=[{text:'Revenue grew 20%. It moved from 180 to 216 million euros.'}];assert.equal(validateScriptQuality([hook,{voice:'Los ingresos pasaron de 180 a 216 millones euros, un aumento del 20%.',headline:'Ingresos del trimestre'}],data).quantityBindingsChecked,true);
});
test('typographic thousands separators normalize only to a value documented by the source',()=>{
 const story={title:'Bitcoin deposits decrease',snippet:'Staked BTC dropped from 41,600 to 5,400; an estimated 33,000 bitcoin left.'},value={beats:[{voice:'De 41\u202f600 a 5\u00a0400, tras la retirada de 33 000 bitcoins.',headline:'Salen 34\u202f000 bitcoins'}]};
 const r=normalizeCreatorNumbers(story,value,{groupedNumbers:true});assert.equal(r.beats[0].voice,'De 41600 a 5400, tras la retirada de 33000 bitcoins.');assert.equal(r.beats[0].headline,'Salen 34\u202f000 bitcoins');assert.equal(normalizeCreatorNumbers(story,value).beats[0].voice,value.beats[0].voice);
});
test('a source-named company can lead a Bitcoin story; invented actors still fail',()=>{
 const story={title:'Bitcoin staking pioneer Babylon loses deposits as Kraken exits',snippet:'Kraken withdrew bitcoins before discontinuing the staking service.'},kit={source:{name:'Fixture',url:'https://example.test'},slides:[{title:story.title,body:story.title},{title:'El servicio',body:story.snippet}]},plan=creatorPlan(story,kit,{VIDEO_SCRIPT_GUARDS_ENABLED:'true'});plan.scenes=plan.scenes.slice(0,3);
 const data={beats:[{voice:'Babylon registra una salida de depósitos de su plataforma de staking.',headline:'Salida de depósitos',evidenceIds:['source.t0']},{voice:'Kraken retiró los bitcoins que tenía depositados antes de abandonar ese servicio.',headline:'Kraken retira los fondos',evidenceIds:['source.e0']},{voice:'Ese exchange ha dejado de ofrecer el servicio de staking a sus clientes.',headline:'El servicio finaliza',evidenceIds:['source.e0']}]};
 assert.equal(validateCreatorScript(story,plan,data).quality.version,SCRIPT_GUARDS);assert.throws(()=>validateCreatorScript(story,plan,{beats:[{...data.beats[0],voice:'EmpresaInventada registra una salida de depósitos de su plataforma de staking.'},...data.beats.slice(1)]}),/script-subject/);
});
test('presupuesto is not supuesto; a real possibility still needs modal language',()=>{
 const story={title:'Bitcoin project presents its budget',snippet:'El presupuesto ha sido aprobado por el consejo. El proyecto podría ampliar los servicios el próximo año.'},kit={source:{name:'Fixture',url:'https://example.test'},slides:[{title:story.title,body:story.title},{title:'El presupuesto',body:story.snippet}]},plan=creatorPlan(story,kit,{VIDEO_SCRIPT_GUARDS_ENABLED:'true'});plan.scenes=plan.scenes.slice(0,3);
 const data={beats:[{voice:'Bitcoin aparece en el proyecto que ha presentado este presupuesto.',headline:'El presupuesto del proyecto',evidenceIds:['source.t0']},{voice:'El consejo ha aprobado el presupuesto inicial anual presentado para ese proyecto concreto.',headline:'El consejo aprueba',evidenceIds:['source.e0']},{voice:'El proyecto podría ampliar los servicios durante el próximo año.',headline:'Una posible ampliación',evidenceIds:['source.e1']}]};
 assert.equal(validateCreatorScript(story,plan,data).quality.version,SCRIPT_GUARDS);assert.throws(()=>validateCreatorScript(story,plan,{beats:[...data.beats.slice(0,2),{...data.beats[2],voice:'El proyecto ampliará todos los servicios durante el próximo año.'}]}),/script-attribution/);
});
test('oversized opening fails before synthesis; approved legacy plan remains unchanged',()=>{
 const story={title:'Bitcoin deposits fall as an exchange leaves a service',snippet:'The exchange withdrew bitcoins before discontinuing its staking service.'},kit={source:{name:'Fixture',url:'https://example.test'},slides:[{title:'Bitcoin y los depósitos',body:story.title},{title:'El servicio',body:story.snippet}]};
 const plan=creatorPlan(story,kit),guarded=creatorPlan(story,kit,{VIDEO_SCRIPT_GUARDS_ENABLED:'true'});assert.equal(plan.scriptGuards,undefined);assert.equal(guarded.scriptGuards,SCRIPT_GUARDS);
 const opening='Bitcoin registra una retirada importante de fondos de un servicio de staking mientras un exchange abandona esa plataforma por completo.';
 const data={beats:[{voice:opening,headline:'Retirada de bitcoins',evidenceIds:['source.t0']},{voice:'El exchange retiró los bitcoins que tenía depositados antes de abandonar el servicio.',headline:'La retirada del exchange',evidenceIds:['source.e0']},{voice:'Ese exchange ha dejado de ofrecer el servicio de staking a sus clientes.',headline:'El servicio finaliza',evidenceIds:['source.e0']}]};
 assert.equal(validateCreatorScript(story,plan,data).quality,undefined);
 assert.throws(()=>validateCreatorScript(story,guarded,data),/script-opening-density/);
});
