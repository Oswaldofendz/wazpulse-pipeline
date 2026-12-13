import test from'node:test';import assert from'node:assert/strict';import{Miniflare,convertV4MiniflareOptions}from'miniflare';
import{generateEditorialText}from'../src/editorial-text.js';
test('a legacy Workers runtime accepts the Groq request options before any network request is made',async()=>{
 let request;await generateEditorialText({GROQ_API_KEY:'test-private-key',GROQ_FREE_VERIFIED:'true',AI:{run:async()=>({response:'{}'})}},{messages:[],response_format:{json_schema:{type:'object'}},temperature:.3},{fetcher:async(url,options)=>{request={url,method:options.method,redirect:options.redirect};return Response.json({choices:[{finish_reason:'stop',message:{content:'{}'}}]});}});
 const mf=new Miniflare(convertV4MiniflareOptions({modules:true,compatibilityDate:'2026-10-30',script:'export default {fetch(){ const input='+JSON.stringify(request)+'; new Request(input.url,{method:input.method,redirect:input.redirect,body:"{}"}); return Response.json({accepted:true}); }};'}));
 try{const response=await mf.dispatchFetch('http://example.test/');assert.equal(response.status,200);assert.equal((await response.json()).accepted,true);}finally{await mf.dispose();}
});
