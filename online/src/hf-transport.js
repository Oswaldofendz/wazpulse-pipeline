import{Buffer}from'node:buffer';
const MAX=10000000;
// One verified TLS socket, one HTTP/1.1 keep-alive session. Worker fetch()
// pools and browser proxies cannot promise that all requests share a replica.
export function spaceConnection(socket,origin){
 const reader=socket.readable.getReader(),writer=socket.writable.getWriter();let pending=Buffer.alloc(0),closed=false;
 const deadline=Date.now()+140000;
 async function more(){
  let timer;try{
   const part=await Promise.race([reader.read(),new Promise((_,reject)=>{timer=setTimeout(()=>reject(Error('hf-connection-timeout')),Math.max(1,Math.min(90000,deadline-Date.now())));})]);
   if(part.done)throw Error('hf-connection-closed');pending=Buffer.concat([pending,Buffer.from(part.value)]);if(pending.length>MAX+65536)throw Error('hf-response-size');
  }finally{clearTimeout(timer);}
 }
 async function line(){let index;while((index=pending.indexOf('\r\n'))<0){if(pending.length>65536)throw Error('hf-header-size');await more();}const result=pending.subarray(0,index).toString('latin1');pending=pending.subarray(index+2);return result;}
 async function take(n){if(!Number.isSafeInteger(n)||n<0||n>MAX)throw Error('hf-response-size');while(pending.length<n)await more();const result=pending.subarray(0,n);pending=pending.subarray(n);return result;}
 async function fetcher(target,options={}){
  if(closed)throw Error('hf-connection-closed');const url=new URL(target);if(url.origin!==origin||url.username||url.password||url.hash)throw Error('hf-connection-host');
  const method=options.method||'GET';if(!['GET','POST'].includes(method))throw Error('hf-connection-method');
  const body=options.body?Buffer.from(options.body):Buffer.alloc(0);if(body.length>2500000)throw Error('hf-request-size');
  const h=new Headers(options.headers);h.set('Host',url.host);h.set('Connection','keep-alive');h.set('Accept-Encoding','identity');if(method==='POST')h.set('Content-Length',String(body.length));
  const head=method+' '+url.pathname+url.search+' HTTP/1.1\r\n'+[...h].map(([k,v])=>k+': '+v+'\r\n').join('')+'\r\n';
  await writer.write(Buffer.concat([Buffer.from(head,'latin1'),body]));
  let status,headers;
  do{
   const start=await line(),match=/^HTTP\/1\.[01] (\d{3})(?: |$)/.exec(start);if(!match)throw Error('hf-http-response');status=Number(match[1]);headers=new Headers();let length=0;
   for(let row;(row=await line())!=='';){length+=row.length;if(length>65536)throw Error('hf-header-size');const colon=row.indexOf(':');if(colon<1)throw Error('hf-http-header');headers.append(row.slice(0,colon),row.slice(colon+1).trim());}
  }while(status>=100&&status<200);
  let bytes;
  if(headers.get('transfer-encoding')?.toLowerCase()==='chunked'){
   const parts=[];let size=0;
   while(true){const row=await line();if(!/^[0-9a-f]+(?:;.*)?$/i.test(row))throw Error('hf-http-chunk');const n=parseInt(row.split(';')[0],16);size+=n;if(size>MAX)throw Error('hf-response-size');if(!n){let trailer=0;for(let t;(t=await line())!=='';){trailer+=t.length;if(trailer>65536)throw Error('hf-header-size');}break;}parts.push(await take(n));if((await take(2)).toString()!=='\r\n')throw Error('hf-http-chunk');}
   bytes=Buffer.concat(parts,size);
  }else if(headers.has('content-length')){const length=headers.get('content-length');if(!/^\d+$/.test(length))throw Error('hf-response-size');bytes=await take(Number(length));}
  else if([204,304].includes(status))bytes=Buffer.alloc(0);
  else throw Error('hf-http-length');
  if(headers.get('content-encoding')&&!/^identity$/i.test(headers.get('content-encoding')))throw Error('hf-http-encoding');
  return new Response([204,304].includes(status)?null:bytes,{status,headers});
 }
 async function close(){if(closed)return;closed=true;try{await socket.close();}catch{}finally{try{reader.releaseLock();}catch{}try{writer.releaseLock();}catch{}}}
 return{fetcher,close};
}
