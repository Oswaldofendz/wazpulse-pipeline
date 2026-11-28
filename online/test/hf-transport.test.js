import test from'node:test';import assert from'node:assert/strict';import{spaceConnection}from'../src/hf-transport.js';
const origin='https://akhaliq-z-image-turbo.hf.space';
function fixture(chunks){let writes=[],closed=false;const socket={readable:new ReadableStream({start(c){for(const part of chunks)c.enqueue(Buffer.from(part));}}),writable:new WritableStream({write(data){writes.push(Buffer.from(data));}}),close:async()=>{closed=true;}};return{socket,writes,get closed(){return closed;}};}
test('one TLS connection handles fragmented chunked events then binary image bytes without opening another session',async()=>{
 const f=fixture(['HTTP/1.1 200 OK\r\nTransfer-Encoding: chun','ked\r\n\r\n5\r\nhello\r\n0\r\n\r\nHTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\n',new Uint8Array([255,216,255,224])]),c=spaceConnection(f.socket,origin);
 assert.equal(await(await c.fetcher(origin+'/gradio_api/call/generate_image/id')).text(),'hello');assert.deepEqual(new Uint8Array(await(await c.fetcher(origin+'/gradio_api/file=/tmp/a.jpg')).arrayBuffer()),new Uint8Array([255,216,255,224]));
 assert.equal(f.writes.length,2);assert.ok(f.writes.every(x=>/connection: keep-alive/i.test(x.toString())));await c.close();assert.equal(f.closed,true);
});
test('the persistent transport rejects other hosts, unsupported methods and oversized declared bodies',async()=>{
 const f=fixture(['HTTP/1.1 200 OK\r\nContent-Length: 10000001\r\n\r\n']),c=spaceConnection(f.socket,origin);await assert.rejects(c.fetcher('https://evil.test/'),/hf-connection-host/);await assert.rejects(c.fetcher(origin+'/',{method:'DELETE'}),/hf-connection-method/);await assert.rejects(c.fetcher(origin+'/'),/hf-response-size/);await c.close();
});
