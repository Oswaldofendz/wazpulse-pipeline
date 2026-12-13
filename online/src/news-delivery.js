export const NEWS_CADENCE={routineMinutes:15,urgentMinutes:5};
const key='news_delivery_slot',gap=urgent=>(urgent?NEWS_CADENCE.urgentMinutes:NEWS_CADENCE.routineMinutes)*60000;
export async function newsDeliveryStatus(db,now,urgent=false){const row=await db.first('SELECT value FROM runtime WHERE key=?',key),last=row?JSON.parse(row.value):null;return{ready:!last||last.at+gap(urgent)<=now,retryAt:last?last.at+gap(urgent):now};}
export async function reserveNewsDelivery(db,now,id,urgent=false){const owner=crypto.randomUUID(),value={at:now,id,owner};const row=await db.first("INSERT INTO runtime(key,value) VALUES(?,?) ON CONFLICT(key) DO UPDATE SET value=excluded.value WHERE CAST(json_extract(runtime.value,'$.at') AS INTEGER)<=? RETURNING key",key,JSON.stringify(value),now-gap(urgent));return row?value:null;}
export async function releaseNewsDelivery(db,slot){if(slot)await db.run("DELETE FROM runtime WHERE key=? AND json_extract(value,'$.owner')=?",key,slot.owner);}
