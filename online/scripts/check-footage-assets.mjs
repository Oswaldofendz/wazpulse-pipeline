import{readFileSync}from'node:fs';import{createHash}from'node:crypto';import assert from'node:assert/strict';
import{resourceFootage}from'../assets/resource-footage.js';
const manifest=JSON.parse(readFileSync('public/footage/manifest.json')),hash=x=>createHash('sha256').update(x).digest('hex');let bytes=0;
assert.equal(manifest.version,'licensed-footage-assets-v1');
for(const[key,asset]of Object.entries(resourceFootage)){
 const r=manifest.resources[key];assert.ok(r,'Missing compiled resource: '+key);assert.match(r.path,/^\/footage\/[a-z0-9-]+\.mp4$/);assert.equal(r.fingerprint,hash(JSON.stringify({version:'resource-720-v1',asset})),'Outdated resource: '+key);
 const file=readFileSync('public'+r.path);assert.equal(file.length,r.bytes);assert.equal(hash(file),r.sha256);assert.equal(file.subarray(4,8).toString(),'ftyp');assert.equal(r.duration,asset.duration);assert.equal(r.source,asset.page);assert.equal(r.licenseUrl,asset.licenseUrl);bytes+=file.length;
}
console.log(JSON.stringify({verified:Object.keys(resourceFootage).length,bytes}));
