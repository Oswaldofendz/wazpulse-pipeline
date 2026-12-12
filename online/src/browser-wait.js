export function browserWait(error,now,deferrals=0){
 const text=String(error?.message||error||'');if(/resource-transfer|resource-range|resource-download/i.test(text)||!/browser/i.test(text))return null;
 if(/(?:daily|today|per day|for the day|browser time limit)/i.test(text))return{reason:'browser-provider-quota',until:Date.parse(new Date(now).toISOString().slice(0,10)+'T00:00:00Z')+86400000,kind:'daily'};
 const kind=/concurrent|simultaneous|maximum.*sessions/i.test(text)?'concurrency':/rate.?limit|too many requests|code:?\s*429|acquisition.throttled/i.test(text)?'rate':null;
 if(!kind)return null;return{reason:kind==='rate'?'browser-rate-limit':'browser-concurrency',kind,until:now+60000*Math.min(15,2**Math.min(Math.max(0,deferrals),4))};
}
