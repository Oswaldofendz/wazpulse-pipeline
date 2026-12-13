import{Buffer}from'node:buffer';
import{digest}from'./domain.js';
import{resourceFootage}from'../assets/resource-footage.js';
import{store}from'./store.js';
const ready=new WeakMap(),CHUNK=1400000;
async function ensure(binding){if(!ready.has(binding))ready.set(binding,binding.batch([
 binding.prepare('CREATE TABLE IF NOT EXISTS resource_clip_cache(cache_key TEXT,position INTEGER,bytes BLOB NOT NULL,expires_at INTEGER NOT NULL,PRIMARY KEY(cache_key,position))').bind()
]).catch(e=>{ready.delete(binding);throw e;}));await ready.get(binding);}
const valid=b=>b?.length>=12&&b.length<=2200000&&Buffer.from(b.subarray(4,8)).toString()==='ftyp';
export function resourceClipCache(env,{now=Date.now}={}){
 const db=store(env.DB),key=async resource=>{if(!resourceFootage[resource])throw Error('resource-key');return digest(JSON.stringify({version:'resource-720-v1',asset:resourceFootage[resource]}));};
 return{
  async get(resource){await ensure(env.DB);const k=await key(resource),rows=await db.all('SELECT position,hex(bytes) AS encoded FROM resource_clip_cache WHERE cache_key=? AND expires_at>? ORDER BY position LIMIT 3',k,now());if(!rows.length||rows.length>2||rows.some((r,i)=>r.position!==i||typeof r.encoded!=='string'||r.encoded.length>CHUNK*2||r.encoded.length%2||!/^[a-f0-9]+$/i.test(r.encoded)))return null;const bytes=new Uint8Array(Buffer.concat(rows.map(r=>Buffer.from(r.encoded,'hex'))));return valid(bytes)?bytes:null;},
  async put(resource,bytes){if(!valid(bytes))return false;await ensure(env.DB);const k=await key(resource),expires=now()+7*86400000;await db.run('DELETE FROM resource_clip_cache WHERE expires_at<=?',now());const statements=[env.DB.prepare('DELETE FROM resource_clip_cache WHERE cache_key=?').bind(k)];for(let p=0,o=0;o<bytes.length;o+=CHUNK,p++)statements.push(env.DB.prepare('INSERT INTO resource_clip_cache(cache_key,position,bytes,expires_at) VALUES(?,?,?,?)').bind(k,p,bytes.slice(o,o+CHUNK).buffer,expires));statements.push(env.DB.prepare('DELETE FROM resource_clip_cache WHERE cache_key IN (SELECT cache_key FROM resource_clip_cache GROUP BY cache_key ORDER BY CASE WHEN cache_key=? THEN 0 ELSE 1 END,MAX(expires_at) DESC,cache_key LIMIT -1 OFFSET 7)').bind(k));await env.DB.batch(statements);return true;}
 };
}
