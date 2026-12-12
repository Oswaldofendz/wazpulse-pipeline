// Keep initialisms inside their sentence: "EE.UU. de desviar chips" must
// remain one claim, including its accusation/attribution and named company.
export function newsSentences(value){
 const marker='\uE000',text=String(value||'').replaceAll(marker,' ').replace(/\b(?:[A-Za-z]{1,3}\.){2,}/g,m=>m.replaceAll('.',marker));
 return text.split(/(?<=[.!?])\s+/u).map(s=>s.replaceAll(marker,'.').trim()).filter(Boolean);
}
