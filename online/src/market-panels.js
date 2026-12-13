import{directionArtwork}from'./direction-art.js';
import{entityIdentities}from'../assets/entity-identities.js';
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
const pct=n=>(n<0?'−':'+')+Math.abs(n).toFixed(2).replace('.',',')+'%';

// Validate against the stored cut, not the current clock: an approved graphic
// remains a historical record. Never fill gaps with synthetic company quotes.
export function marketPanelSnapshot(snapshot){
 if(snapshot?.version!==1||!Number.isFinite(snapshot.at)||!Array.isArray(snapshot.rows))return null;
 const seen=new Set(),rows=snapshot.rows.filter(r=>{
  if(typeof r.symbol!=='string'||seen.has(r.symbol)||!Number.isFinite(r.price)||r.price<=0||!Number.isFinite(r.previous)||r.previous<=0||!Number.isFinite(r.dayChange)||!Number.isFinite(r.at)||r.at>snapshot.at||snapshot.at-r.at>180000||!['close','24h-ref',undefined].includes(r.basis))return false;
  if(Math.abs((r.price/r.previous-1)*100-r.dayChange)>.15)return false;
  seen.add(r.symbol);return true;
 }).slice(0,24);
 const lead=rows.find(r=>r.symbol===snapshot.trigger?.symbol),t=snapshot.trigger;
 const period=t?.period==='session'||['5m','15m'].includes(t?.period)||Number.isFinite(t?.windowMinutes)&&t.windowMinutes>0&&t.windowMinutes<=120;
 if(!lead||!period||t.period!=='session'&&!Number.isFinite(t.change))return null;
 return{...snapshot,rows,trigger:t.period==='session'?{...t,change:lead.dayChange}:t};
}
export function broadMarketStory(story,pyramid){
 const text=String(story.title||'').normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase();
 return pyramid.primary?.type==='market'||/\b(?:bolsas?|markets?|mercados?|wall street|stock market|indices|acciones estadounidenses)\b/.test(text);
}
export const heatmapEligible=(story,pyramid,snapshot)=>snapshot?.rows?.length>=3&&broadMarketStory(story,pyramid);
export function directionPanelHtml(frame){return '<section data-market-panel="direction" style="position:absolute;inset:0;background:#030608">'+directionArtwork(frame.direction,{label:frame.asset||frame.label})+'</section>';}
const markFor={NVDA:'nvidia',AAPL:'apple',BTC:'bitcoin','BTC-USD':'bitcoin',SOL:'solana','SOL-USD':'solana',MSTR:'strategy',BLK:'blackrock',BNB:'binance','BNB-USD':'binance'};
export function heatmapPanelHtml(input){
 const snapshot=marketPanelSnapshot(input);if(!snapshot||snapshot.rows.length<3)throw Error('Insufficient recorded market data');
 const rows=snapshot.rows,cols=rows.length<=4?2:rows.length<=12?3:4,tileRows=Math.ceil(rows.length/cols),height=Math.floor(850/tileRows),compact=height<190,font=compact?24:rows.length>12?26:34;
 const tiles=rows.map(r=>{
  const c=r.dayChange,red=c<0,zero=Math.abs(c)<.005,intensity=Math.min(1,Math.abs(c)/4),background=zero?'#25333b':red?'rgb('+Math.round(104+intensity*130)+',9,32)':'rgb(0,'+Math.round(80+intensity*88)+',70)';
  const mark=entityIdentities[markFor[r.symbol]],icon=mark&&!compact?'<img alt="'+esc(mark.name)+'" src="'+mark.image+'" style="height:'+Math.min(75,height*.22)+'px;max-width:70%;object-fit:contain;'+(mark.panel?.invert?'filter:brightness(0) invert(1);':'')+(mark.panel?.blend==='screen'?'mix-blend-mode:screen;':'')+'">':'';
  return'<article data-symbol="'+esc(r.symbol)+'" style="height:'+height+'px;background:'+background+';display:flex;flex-direction:column;justify-content:center;align-items:center;text-align:center;padding:'+(compact?8:12)+'px;gap:'+(compact?6:12)+'px;overflow:hidden">'+icon+'<b style="font-size:'+font+'px;max-width:100%;overflow-wrap:anywhere">'+esc(String(r.short||r.symbol).slice(0,22))+'</b><strong style="font-size:'+(font+10)+'px">'+pct(c)+'</strong><small style="font-size:'+(compact?14:17)+'px">'+(r.basis==='24h-ref'?'vs. referencia 24 h':'vs. cierre previo')+'</small></article>';
 }).join('');
 const providers=[...new Set(rows.map(r=>String(r.source||'Cotización guardada').slice(0,70)))],sources=providers.slice(0,3).join(' · ')+(providers.length>3?' · y '+(providers.length-3)+' más':'');
 return'<section data-market-panel="heatmap" style="position:absolute;inset:0;background:#05090f;padding:55px 36px;color:white"><p style="font-size:22px;letter-spacing:3px;color:#bac7d3">MAPA DE MERCADO · '+rows.length+' ACTIVOS</p><h1 style="font-size:46px;margin:18px 0 12px">Variación diaria al corte</h1><p style="font-size:21px;color:#bac7d3;margin:0 0 24px">Panel parcial · áreas iguales, sin peso por capitalización</p><div style="display:grid;grid-template-columns:repeat('+cols+',minmax(0,1fr));gap:5px">'+tiles+'</div><p style="font-size:20px;margin-top:22px;color:#bac7d3">Rojo: baja · verde: sube · gris: sin cambio</p><p style="font-size:18px;margin:12px 0;color:#bac7d3;overflow-wrap:anywhere">Datos: '+esc(sources)+'</p></section>';
}
