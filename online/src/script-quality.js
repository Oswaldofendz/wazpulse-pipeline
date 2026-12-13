import{newsSentences}from'./news-sentences.js';

export const SCRIPT_GUARDS='news-script-guards-v1';
export const SCRIPT_GUARD_INSTRUCTIONS='La apertura tiene de 4 a 18 palabras y comunica un solo cambio concreto; desplaza los detalles al desarrollo. Cada bloque aporta un aspecto documental todavía no contado. Reserva un hecho para el cierre; no añadas comparaciones con otras empresas si la evidencia no las hace. El cierre no vuelve a anunciar el último saldo o la misma caída. Conserva juntas magnitud, unidad, sujeto y periodo: un porcentaje del valor en dólares no describe automáticamente el número de monedas, ni un porcentaje de 17 días se puede trasladar a 8 días. Si el titular y el extracto miden cosas o periodos distintos, explícalos por separado u omite la comparación ambigua; nunca los fusiones. No calcules cifras nuevas. Mantén las cifras en dígitos en el JSON; la síntesis puede pronunciarlas naturalmente. Una fuente breve requiere un vídeo breve y completo, sin alargarlo con muletillas.';
const norm=s=>String(s).normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
const small='cero uno dos tres cuatro cinco seis siete ocho nueve diez once doce trece catorce quince dieciseis diecisiete dieciocho diecinueve veinte veintiuno veintidos veintitres veinticuatro veinticinco veintiseis veintisiete veintiocho veintinueve'.split(' ');
const values=Object.fromEntries(small.map((v,i)=>[v,i]));
Object.assign(values,{un:1,una:1,veintiun:21,cien:100,ciento:100,doscientos:200,trescientos:300,cuatrocientos:400,quinientos:500,seiscientos:600,setecientos:700,ochocientos:800,novecientos:900});
for(const[v,i]of [['treinta',30],['cuarenta',40],['cincuenta',50],['sesenta',60],['setenta',70],['ochenta',80],['noventa',90],['one',1],['two',2],['three',3],['four',4],['five',5],['six',6],['seven',7],['eight',8],['nine',9],['ten',10],['eleven',11],['twelve',12],['thirteen',13],['fourteen',14],['fifteen',15],['sixteen',16],['seventeen',17],['eighteen',18],['nineteen',19],['twenty',20],['thirty',30],['forty',40],['fifty',50],['sixty',60],['seventy',70],['eighty',80],['ninety',90]])values[v]=i;
const scales={mil:1000,thousand:1000,millon:1000000,millones:1000000,million:1000000,billion:1000000000};
const units={'%':'percent','percent':'percent','percentage':'percent',btc:'btc',bitcoin:'btc',bitcoins:'btc',dolar:'usd',dolares:'usd',dollar:'usd',dollars:'usd',euro:'eur',euros:'eur',dia:'days',dias:'days',day:'days',days:'days',semana:'weeks',semanas:'weeks',week:'weeks',weeks:'weeks',mes:'months',meses:'months',month:'months',months:'months',ano:'years',anos:'years',year:'years',years:'years'};
const period=q=>['days','weeks','months','years'].includes(q.unit),same=(a,b)=>a.unit===b.unit&&Math.abs(a.value-b.value)<.00001;
const digit=s=>Number(/^\d{1,3}(?:[.,]\d{3})+$/.test(s)?s.replace(/[.,]/g,''):s.replace(/,(?=\d{3}(?:\D|$))/g,'').replace(',','.'));

// Small, conservative number reader for binding checks. It does not write or
// correct the news, infer an absent figure, or convert calendar periods.
export function scriptQuantities(text){
 const tokens=[...norm(text).matchAll(/\d+(?:[.,]\d+)*|[a-z]+|[%$€]/g)].map(m=>({text:m[0],start:m.index,end:m.index+m[0].length})),out=[];
 for(let i=0;i<tokens.length;i++){
  if(['un','una'].includes(tokens[i].text)&&tokens[i+1]?.text in values)continue;
  if(!(tokens[i].text in values)&&!/^\d/.test(tokens[i].text)&&tokens[i].text!=='mil')continue;
  const first=i;let j=i,total=0,group=0,seen=false;
  for(;j<tokens.length;j++){
   const w=tokens[j].text;
   if(j>first&&/[^\w\s-]/.test(String(text).slice(tokens[j-1].end,tokens[j].start)))break;
   if(/^\d/.test(w)){if(seen)break;group=digit(w);seen=true;}
   else if(w in values){group+=values[w];seen=true;}
   else if(w==='hundred'&&seen)group*=100;
   else if(w in scales&&(seen||w==='mil')){if(scales[w]>=1000000){total+=(group||1)*scales[w];group=0;}else group=(group||1)*scales[w];seen=true;}
   else if((w==='y'||w==='and')&&seen&&tokens[j+1]?.text in values)continue;
   else break;
  }
  let unit=units[tokens[j]?.text],end=tokens[j]?.end;
  if(tokens[j]?.text==='por'&&tokens[j+1]?.text==='ciento'){unit='percent';end=tokens[++j].end;}
  if(Number.isFinite(total+group)){out.push({value:total+group,unit:unit||null,start:tokens[first].start,end:unit?end:tokens[j-1].end});i=unit?j:Math.max(i,j-1);}else i=Math.max(i,j-1);
 }
 return out;
}
const fail=(code,beat,reason)=>{throw Object.assign(Error(code),{beatIndex:beat,reviewIssues:[{beat,reason}]});};
export function validateScriptQuality(beats,evidence){
 if(beats[0].voice.trim().split(/\s+/).length>18)fail('script-opening-density',0,'La apertura supera 18 palabras. Conserva el protagonista y un cambio; lleva los detalles al desarrollo.');
 const atoms=[...new Set(evidence.flatMap(e=>newsSentences(e.text)))].map(text=>({text,q:scriptQuantities(text)})),all=atoms.flatMap(a=>a.q);
 for(const[b,beat]of beats.entries()){
  if(/\ba diferencia de (?:otras?|otros?)\b|\b(?:otras?|otros?) (?:empresas|firmas|companias) si\b/.test(norm(beat.voice+' '+beat.headline))&&!/\b(?:other|others|otras?|otros?|competitors?|rivals?|pares|competencia)\b/.test(norm(beat.evidence||evidence.map(e=>e.text).join(' '))))fail('script-peer-comparison',b,'Se ha añadido una comparación con otras empresas que la evidencia no hace. Elimina la comparación y conserva solo el hecho de esta empresa.');
 }
 for(const[b,beat]of beats.entries())for(const sentence of [beat.voice,beat.headline].flatMap(newsSentences)){
  const q=scriptQuantities(sentence);
  for(const p of q.filter(q=>q.unit==='percent')){
   if(!all.some(a=>same(a,p)))fail('script-quantity-binding',b,'Ese porcentaje no aparece documentado. Conserva el dato original u omítelo.');
   const nearby=q.filter(period).filter(t=>Math.abs(t.start-p.start)<240).sort((a,c)=>Math.abs(a.start-p.start)-Math.abs(c.start-p.start)),t=nearby[0];
   if(t&&!atoms.some(a=>a.q.some(v=>same(v,p))&&a.q.some(v=>same(v,t))))fail('script-period-binding',b,'El porcentaje y el periodo proceden de hechos distintos. No traslades un porcentaje de un plazo a otro; conserva las magnitudes por separado.');
   const amounts=q.filter(a=>['btc','usd','eur'].includes(a.unit)&&a.start<p.start);
   if(amounts.length===1){const last=amounts[0],previous=q[q.indexOf(last)-1];if(previous?.unit===null&&/^\s*a\s*$/.test(norm(sentence).slice(previous.end,last.start))&&!/\b(?:mil|millon|millones|million|billion|thousand)\b/.test(norm(sentence).slice(last.start,last.end)))amounts.unshift({...previous,unit:last.unit});}
   if(amounts.length===2&&amounts[0].unit===amounts[1].unit&&amounts[0].value>0&&/\b(?:paso|pasaron|bajo|bajaron|subio|subieron|cayo|cayeron|aumento|aumentaron|disminuyo|disminuyeron)\b/.test(norm(sentence))&&/\ba\b/.test(norm(sentence).slice(amounts[0].end,amounts[1].start))){
    const change=Math.abs(amounts[1].value/amounts[0].value-1)*100;
    if(Math.abs(change-p.value)>1)fail('script-change-binding',b,'El porcentaje no corresponde a los dos saldos comparados. No calcules otro: separa los datos y conserva solo la relación documentada.');
   }
  }
 }
 return{version:SCRIPT_GUARDS,openingWords:beats[0].voice.trim().split(/\s+/).length,quantityBindingsChecked:true};
}
