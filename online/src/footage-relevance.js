const norm=s=>String(s||'').normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
// Curated, explainable tags. This is not an embedding probability or evidence
// that illustrative stock footage depicts the reported event/person.
export function footageRelevance(scene,key){
 const text=norm(scene.detail+' '+scene.title),groups={
 solar:[/solar|panel|fotovolta|polisilicio/,['solar-rooftop','solar-field']],
 oil:[/petroleo|crudo|refiner|crude|oil/,['oil-refinery']],
 trade:[/arancel|mercancia|puerto|export|import|logistic|comercio/,['cargo-port']],
 vehicle:[/tesla|coche|vehiculo|carga|electrico/,['tesla-charging']],
 quantum:[/cuantic|quantum|criogen/,['ibm-quantum-2019']],
 security:[/seguridad|brecha|cifrad|criptograf|datos|redes|servidor|infraestructura/,['server-detail','network-ports','data-centre','processor-detail']],
 chip:[/chips?|procesador|semiconductor|gpu|hardware/,['processor-detail','server-detail']],
 finance:[/invers|financi|fondos|euros|dolares|presupuesto|coste|costo|mercado|bolsa|bitcoin|acciones|participacion/,['finance-calculation','finance-paperwork','market-desk','market-analysis','corporate-documents']],
 business:[/negocia|acuerdo|comite|accionista|documento|aprobacion|revision (?:de |del )?(?:cuentas|financ|presupuest|contrato)/,['negotiation-room','corporate-documents','corporate-discussion','finance-paperwork']]
 };
 const matches=Object.entries(groups).filter(([, [pattern,keys]])=>pattern.test(text)&&keys.includes(key)).map(([tag])=>tag),score=matches.length?(['solar','oil','vehicle','quantum','chip'].some(t=>matches.includes(t))?.95:.76):.15;
 return{score,matchedTags:matches,method:'curated-phrase-tags-v1'};
}
export function guardRelevantFootage(plan,script){
 if(plan.visualSelection!=='phrase-match-v1')return null;
 let changed=false;const scenes=plan.scenes.map((scene,i)=>{if(!scene.resourceKey||!script.beats[i])return scene;const b=script.beats[i],visualRelevance=footageRelevance({title:b.headline,detail:b.voice},scene.resourceKey);
  if(visualRelevance.score<(plan.minimumRelevance??.65)){const {resourceKey,resourceAlternatives,sourceCrop,...rest}=scene;changed=true;return{...rest,renderMode:'data-card',visualRelevance};}
  if(JSON.stringify(visualRelevance)!==JSON.stringify(scene.visualRelevance)){changed=true;return{...scene,visualRelevance};}return scene;
 });return changed?{...plan,scenes}:null;
}
