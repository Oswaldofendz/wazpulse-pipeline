// Individually reviewed source pages, public download links and licenses.
// Used only as illustrative b-roll, never as footage of the reported event or
// as a portrait/interview of a named person. No video binaries in the bundle.
export const resourceFootage={
 'market-desk':{url:'https://videos.pexels.com/video-files/36950732/15654400_1080_1920_25fps.mp4',page:'https://www.pexels.com/video/financial-analyst-typing-and-writing-in-modern-workspace-36950732/',author:'Jakub Zerdzicki',license:'Pexels',licenseUrl:'https://www.pexels.com/license/',start:1,duration:5,focalX:.5},
 'network-ports':{url:'https://videos.pexels.com/video-files/1085656/1085656-uhd_3840_2160_25fps.mp4',page:'https://www.pexels.com/video/blue-colored-cables-1085656/',author:'Dima Krivoy',license:'Pexels',licenseUrl:'https://www.pexels.com/license/',start:4,duration:5,focalX:.5},
 'server-detail':{url:'https://videos.pexels.com/video-files/7140931/7140931-uhd_3840_2160_24fps.mp4',page:'https://www.pexels.com/video/close-up-shot-of-a-electronic-device-7140931/',author:'MrColo',license:'Pexels',licenseUrl:'https://www.pexels.com/license/',start:1,duration:5,focalX:.5},
 'market-analysis':{url:'https://videos.pexels.com/video-files/6931295/6931295-uhd_3840_2160_25fps.mp4',page:'https://www.pexels.com/video/a-person-working-on-a-graph-6931295/',author:'Mikhail Nilov',license:'Pexels',licenseUrl:'https://www.pexels.com/license/',start:2,duration:5,focalX:.5},
 'data-centre':{url:'https://videos.pexels.com/video-files/5028622/5028622-uhd_3840_2160_25fps.mp4',page:'https://www.pexels.com/video/database-storage-of-a-server-5028622/',author:'ALL IZ Well',license:'Pexels',licenseUrl:'https://www.pexels.com/license/',start:8,duration:5,focalX:.5},
 'processor-detail':{url:'https://videos.pexels.com/video-files/7141174/7141174-uhd_3840_2160_24fps.mp4',page:'https://www.pexels.com/video/close-up-shot-of-a-electronic-processor-7141174/',author:'MrColo',license:'Pexels',licenseUrl:'https://www.pexels.com/license/',start:2,duration:5,focalX:.5,archiveLabel:'Ilustración: hardware informático'},
 'ibm-quantum-2019':{url:'https://upload.wikimedia.org/wikipedia/commons/a/a2/The_World%E2%80%99s_First_Integrated_Quantum_Computing_System.webm',page:'https://commons.wikimedia.org/wiki/File:The_World%E2%80%99s_First_Integrated_Quantum_Computing_System.webm',author:'IBM Research',license:'CC BY 3.0',licenseUrl:'https://creativecommons.org/licenses/by/3.0/',start:29,duration:5,focalX:.5,crop:{x:0,y:.04,width:1,height:.70},archiveLabel:'IBM Q · archivo 2019'}
};
export function resourceCredit(key){const a=resourceFootage[key];if(!a)return null;return{key,author:a.author,license:a.license,licenseUrl:a.licenseUrl,source:a.page,changes:'Fragmento sin audio original y recorte a formato vertical',archiveLabel:a.archiveLabel||'Metraje de recurso'};}
export function resourceAttribution(plan){
 const credits=(plan.resourceCredits||[]).filter(c=>plan.scenes.some(s=>s.resourceKey===c.key));if(!credits.length)return'';
 const lines=[],pexels=credits.filter(c=>c.license==='Pexels');if(pexels.length)lines.push('Metraje de recurso: '+[...new Set(pexels.map(c=>c.author))].join(', ')+' · Pexels. https://www.pexels.com/license/');
 for(const c of credits.filter(c=>c.license!=='Pexels'))lines.push(c.archiveLabel+' · '+c.author+' · fragmento y recorte.\n'+c.source+'\n'+c.license+' · '+c.licenseUrl);
 return'\n\n'+lines.join('\n');
}
export function selectResourceFootage(story,plan){
 if(!['news-motion-v5','news-motion-v6','news-motion-v7','news-motion-v8','news-motion-v9','news-motion-v10'].includes(plan.version))return plan;
 const text=(story.title+' '+story.snippet).normalize('NFD').replace(/[\u0300-\u036f]/g,'').toLowerCase(),financial=/bitcoin|crypto|cripto|nasdaq|stocks?|markets?|mercados?|bolsa|financial|financier/.test(text),quantum=/quantum|cuantic/.test(text),keys={market:'market-desk',custody:'server-detail',servers:'network-ports',analyst:'market-analysis',upgrade:'data-centre',quantum:'ibm-quantum-2019'};
 const seed=[...String(story.source_url||plan.source?.url||story.id||'')].reduce((n,c)=>(n*31+c.charCodeAt(0))>>>0,0),pools={market:['market-desk','market-analysis'],analyst:['market-analysis','market-desk'],custody:['server-detail','network-ports'],servers:['network-ports','server-detail']},used=new Set();
 const scenes=plan.scenes.map((s,i)=>{const eligible=financial&&s.intent!=='quantum'||quantum&&s.intent==='quantum',options=pools[s.intent]||[keys[s.intent]],ordered=options.slice((seed+i)%options.length).concat(options.slice(0,(seed+i)%options.length)),resourceKey=eligible?ordered.find(key=>key&&!used.has(resourceFootage[key].url))||null:null;if(resourceKey)used.add(resourceFootage[resourceKey].url);return{...s,resourceKey,...(s.intent==='quantum'&&resourceKey?{resourceFallbacks:['processor-detail']}:{} )};}),credits=[...new Set(scenes.map(s=>s.resourceKey).filter(Boolean))].map(resourceCredit);
 return{...plan,mediaPlan:'licensed-resources-v2',resourceCredits:credits,scenes};
}
