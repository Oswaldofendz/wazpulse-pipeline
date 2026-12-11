// Public brand destinations. Keep the two account names separate.
export const BRAND_SOCIALS={tiktok:'@wacapital',instagram:'@wacapital',website:'wastake.vercel.app'};
const esc=s=>String(s??'').replace(/[&<>"']/g,c=>({'&':'&amp;','<':'&lt;','>':'&gt;','"':'&quot;',"'":'&#39;'}[c]));
function removeFooters(html){
 const removed=[];for(;;){let opening;for(const m of html.matchAll(/<(div|footer)\b[^>]*>/gi)){const classes=m[0].match(/\bclass=["']([^"']*)["']/i)?.[1]?.split(/\s+/)||[];if(m[1].toLowerCase()==='footer'||classes.some(c=>['footer','foot','credit'].includes(c))){opening=m;break;}}if(!opening)break;
  const tag=opening[1],pattern=new RegExp('<(/?)'+tag+'\\b[^>]*>','gi');pattern.lastIndex=opening.index;let depth=0,end=-1;for(let m;(m=pattern.exec(html));){depth+=m[1]?-1:1;if(!depth){end=pattern.lastIndex;break;}}if(end<0)break;removed.push(html.slice(opening.index,end));html=html.slice(0,opening.index)+html.slice(end);
 }return{html,removed:removed.join(' ')};
}
export function withSocialFooter(html,{platform='x',width=1080,height=1350,credit=null,note='',marketAt=null,ink='light'}={}){
 if(!['x','instagram','tiktok'].includes(platform)||html.includes('data-wa-social="1"'))return html;
 const pair=html.includes('data-x-pair="'),cleaned=removeFooters(html);html=cleaned.html;
 const tall=height>width,vertical=platform==='tiktok',left=pair?116:platform==='x'&&tall?164:vertical?76:56,right=vertical?178:pair?30:56,footerTop=vertical?1555:null;
 const required=credit&&!['Public domain','Pexels'].includes(credit.license);
 const attribution=required?'Foto de archivo (recorte): '+credit.author+(credit.sourceShort?' · '+credit.sourceShort:'')+' · '+credit.license+(credit.licenseUrl?' · '+credit.licenseUrl.replace('https://','').replace(/\/$/,''):''):'';
 // A news publisher and date belong in the post's source details. Keep actual
 // quote timestamps and synthetic-image labels distinct from that attribution.
 const dataCut=Number.isFinite(marketAt)?'Datos al corte · '+new Date(marketAt).toISOString().slice(0,16).replace('T',' ')+' UTC':'';
 const disclosure=note||(/Ilustración con IA|ILUSTRACIÓN CON IA/.test(cleaned.removed)?'Ilustración con IA':'');
 const meta=[attribution,dataCut,disclosure].filter(Boolean).join(' · '),font=pair?19:tall?24:22;
 const dark=ink==='dark',style=`.wa-social-footer{position:absolute!important;${footerTop!==null?'top:'+footerTop+'px':'bottom:26px'};left:${left}px;right:${right}px;z-index:11;color:${dark?'#101820':'#fff'};font-family:Arial,Helvetica,sans-serif;font-size:${font}px;line-height:1.35;text-shadow:${dark?'none':'0 1px 5px #000,0 1px 2px #000'};pointer-events:none}.wa-social-main{display:flex;align-items:center;gap:12px;flex-wrap:wrap;font-weight:700}.wa-social-site{display:${tall?'block':'inline'};${tall?'margin-top:5px':'margin-left:10px'};font-size:${pair?18:tall?23:22}px;font-weight:700;color:${dark?'#101820':'#e6f4ff'}}.wa-social-meta{display:block;margin-top:7px;max-width:100%;font-size:16px;line-height:1.3;color:${dark?'#17232d':'#d4dfeb'};overflow-wrap:anywhere}.wa-social-footer b{font-weight:700}`;
 const mark='<div class="wa-social-footer" data-wa-social="1"><div class="wa-social-main"><span>TikTok '+esc(BRAND_SOCIALS.tiktok)+'</span><span aria-hidden="true">·</span><span>Instagram '+esc(BRAND_SOCIALS.instagram)+'</span>'+(!tall?'<span class="wa-social-site">'+esc(BRAND_SOCIALS.website)+'</span>':'')+'</div>'+(tall?'<div class="wa-social-site">'+esc(BRAND_SOCIALS.website)+'</div>':'')+(meta?'<small class="wa-social-meta">'+esc(meta)+'</small>':'')+'</div>';
 html=html.replace('</style>',style+'</style>');return html.replace(html.includes('</body>')?'</body>':'</html>',mark+(html.includes('</body>')?'</body>':'</html>'));
}
