import{resourceFootage}from'../assets/resource-footage.js';
import{digest}from'./domain.js';
const manifests=new WeakMap();
export const compiledFootageKey=key=>{if(!resourceFootage[key])throw Error('resource-key');return digest(JSON.stringify({version:'resource-720-v1',asset:resourceFootage[key]}));};
export async function compiledFootage(env,key){
 if(env.VIDEO_STATIC_FOOTAGE_ENABLED!=='true'||!env.ASSETS||!resourceFootage[key])return null;
 try{
  if(!manifests.has(env.ASSETS))manifests.set(env.ASSETS,(async()=>{const r=await env.ASSETS.fetch(new Request('https://assets.local/footage/manifest.json'));if(!r.ok)return null;const t=await r.text();return t.length<=30000?JSON.parse(t):null;})());
  const manifest=await manifests.get(env.ASSETS);if(manifest?.version!=='licensed-footage-assets-v1'){manifests.delete(env.ASSETS);return null;}const entry=manifest.resources?.[key];
  if(!entry||entry.fingerprint!==await compiledFootageKey(key)||!/^\/footage\/[a-z0-9-]+\.mp4$/.test(entry.path)||!Number.isSafeInteger(entry.bytes)||entry.bytes<100||entry.bytes>2200000||!/^[a-f0-9]{64}$/.test(entry.sha256)||entry.duration!==resourceFootage[key].duration||!Number.isInteger(entry.originalFrames)||entry.originalFrames<60||entry.originalFrames>entry.duration*30)return null;
  const r=await env.ASSETS.fetch(new Request('https://assets.local'+entry.path));if(!r.ok)return null;const bytes=new Uint8Array(await r.arrayBuffer());
  if(bytes.length!==entry.bytes||new TextDecoder().decode(bytes.subarray(4,8))!=='ftyp')return null;
  const checksum=Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256',bytes)),b=>b.toString(16).padStart(2,'0')).join('');if(checksum!==entry.sha256)return null;
  return{bytes,originalFrames:entry.originalFrames,provider:'compiled-static-resource'};
 }catch{manifests.delete(env.ASSETS);return null;}
}
