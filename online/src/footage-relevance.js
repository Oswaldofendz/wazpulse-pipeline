const norm=s=>String(s||'').normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
// Curated, explainable tags. This is not an embedding probability or evidence
// that illustrative stock footage depicts the reported event/person.
export function footageRelevance(scene,key,{version='phrase-match-v1'}={}){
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
 if(version==='phrase-match-v2'){
  groups.security[0]=/seguridad|brecha|cifrad|criptograf|redes|\bservidor(?:es)?\b(?!\s+public)|infraestructura informatic|centro de datos|datos personales/;
  groups.vehicle[0]=/tesla|coche|vehiculo|electric.vehicle/;
  const contextSolar=/solar|fotovolta/.test(norm(scene.visualContext)),solar=/\bsolar(?:es)?\b|fotovolta/.test(text)||contextSolar&&/\bpanel(?:es)?\b|cubierta|tejado|instalacion/.test(text),maintenance=/mantenim|revision|tecnic|repar|monta|instala/.test(text),roof=/cubierta|tejado|azotea|rooftop/.test(text);
  if(key==='solar-technician')return{score:(solar||contextSolar)&&maintenance?.94:solar?.80:.15,matchedTags:(solar||contextSolar)&&maintenance?['solar','technical-work']:solar?['solar']:[],method:'curated-phrase-tags-v2'};
  const outlook=/prevision.{0,35}(?:ingresos|ventas|beneficio|financ)|cuentas (?:anual|trimestral)|resultados (?:financ|trimestral)/.test(text),servers=/\bservidor(?:es)?\b(?!\s+public)|centro de datos|data.centre|data.center/.test(text);
  if(servers&&['data-centre','server-detail','network-ports'].includes(key))return{score:key==='data-centre'?.99:key==='server-detail'?.98:.97,matchedTags:['infrastructure','servers'],method:'curated-phrase-tags-v2'};
  if(outlook&&['report-reading','corporate-documents','market-analysis','finance-paperwork'].includes(key))return{score:key==='report-reading'?.9:.84,matchedTags:['finance','outlook'],method:'curated-phrase-tags-v2'};
  if(key==='report-reading')return{score:/informe|reporte|trimestral|documento|report/.test(text)?.88:.15,matchedTags:/informe|reporte|trimestral|documento|report/.test(text)?['documents']:[],method:'curated-phrase-tags-v2'};
  if(['finance-calculation','finance-paperwork'].includes(key)&&/invers|financi|euros|dolares|presupuesto|coste|costo/.test(text))return{score:key==='finance-calculation'?.97:.96,matchedTags:['finance','budget'],method:'curated-phrase-tags-v2'};
  if(['solar-rooftop','solar-roof-close','solar-field'].includes(key))return{score:solar?(roof?(key==='solar-field'?.35:.98):.95):.15,matchedTags:solar?['solar',...(roof?['roof']:[])]:[],method:'curated-phrase-tags-v2'};
 }
 const matches=Object.entries(groups).filter(([, [pattern,keys]])=>pattern.test(text)&&keys.includes(key)).map(([tag])=>tag),score=matches.length?(['solar','oil','vehicle','quantum','chip'].some(t=>matches.includes(t))?.95:.76):.15;
 return{score,matchedTags:matches,method:version==='phrase-match-v2'?'curated-phrase-tags-v2':'curated-phrase-tags-v1'};
}
export function guardRelevantFootage(plan,script){
 if(!['phrase-match-v1','phrase-match-v2'].includes(plan.visualSelection))return null;
 let changed=false;const scenes=plan.scenes.map((scene,i)=>{if(!scene.resourceKey||!script.beats[i])return scene;const b=script.beats[i],visualRelevance=footageRelevance({title:b.headline,detail:b.voice,visualContext:scene.visualContext},scene.resourceKey,{version:plan.visualSelection});
  if(visualRelevance.score<(plan.minimumRelevance??.65)){const {resourceKey,resourceAlternatives,sourceCrop,...rest}=scene;changed=true;return{...rest,renderMode:'data-card',visualRelevance};}
  if(JSON.stringify(visualRelevance)!==JSON.stringify(scene.visualRelevance)){changed=true;return{...scene,visualRelevance};}return scene;
 });return changed?{...plan,scenes}:null;
}
