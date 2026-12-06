// SPDX-License-Identifier: LGPL-3.0-only
// JavaScript port of edge_tts/drm.py from edge-tts 7.4.2.
// Original: https://github.com/rany2/edge-tts, copyright 2025- rany.
// Modified for the Workers runtime: generic SHA rounds, uint32 Math.imul,
// fixed public protocol constants, no clock correction or network retries.
// Corresponding source and license notices are distributed with this project:
// licenses/edge-tts-LICENSE.txt and licenses/edge-tts-GPL-3.0.txt.
import {Buffer} from 'node:buffer';
const INITIAL=[1779033703,3144134277,1013904242,2773480762,1359893119,2600822924,528734635,1541459225];
const STATE=[4255104674,2435071207,3192492180,3442351626,1811967817,79508907,4272990180,66059218];
const SCHEDULE=[3945054110,358115615,2696978146,217723578,2787307148,3520959633,3235718560,4192668342,4039316851,1884868174,1904797190,15051571,3529027680,1920361828];
const K=[1116352408,1899447441,3049323471,3921009573,961987163,1508970993,2453635748,2870763221,3624381080,310598401,607225278,1426881987,1925078388,2162078206,2614888103,3248222580,3835390401,4022224774,264347078,604807628,770255983,1249150122,1555081692,1996064986,2554220882,2821834349,2952996808,3210313671,3336571891,3584528711,113926993,338241895,666307205,773529912,1294757372,1396182291,1695183700,1986661051,2177026350,2456956037,2730485921,2820302411,3259730800,3345764771,3516065817,3600352804,4094571909,275423344,430227734,506948616,659060556,883997877,958139571,1322822218,1537002063,1747873779,1955562222,2024104815,2227730452,2361852424,2428436474,2756734187,3204031479,3329325298];
const COEFFICIENTS=[[3895366065,3005677776],[1155409094,2296378653],[1005282748,693190712],[3365689651,3005795295],[2367603217,3557143765],[827258325,652566332],[3911487921,1618477510],[4037392853,2192753147],[101076211,4199654362],[3665427040,545047652],[3201434976,1010595059],[2314848760,3536931681],[905590982,3137643201],[3410617286,3311559015]];
// This identifier is published by the client library, not an account secret.
export const EDGE_PUBLIC_CLIENT='6A5AA1D4EAFF4E9FB37E23D68491D6F4';
export const EDGE_CLIENT_VERSION='143.0.3650.75';
const rot=(x,n)=>(x>>>n|x<<(32-n))>>>0;
const rol16=x=>(x<<16|x>>>16)>>>0;
const mul=(a,b)=>Math.imul(a,b)>>>0;
const sigma0=x=>(rot(x,7)^rot(x,18)^x>>>3)>>>0;
const sigma1=x=>(rot(x,17)^rot(x,19)^x>>>10)>>>0;
function expand(words,start=16){for(let i=start;i<64;i++)words.push((sigma1(words[i-2])+words[i-7]+sigma0(words[i-15])+words[i-16])>>>0);}
function rounds(state,words,first=0){
 let [a,b,c,d,e,f,g,h]=state;
 for(let i=first;i<64;i++){
  const k=first===14&&i===14?0xc9dc06a7:K[i],t1=h+(rot(e,6)^rot(e,11)^rot(e,25))+(g^(e&(f^g)))+k+words[i],t2=(rot(a,2)^rot(a,13)^rot(a,22))+((a&b)|(c&(a|b)));
  [a,b,c,d,e,f,g,h]=[(t1+t2)>>>0,a,b,c,(d+t1)>>>0,e,f,g];
 }
 return[a,b,c,d,e,f,g,h];
}
function initial(data){
 const words=[...Array(14).fill(0),data.readUIntBE(0,3),data.readUInt32BE(3)];
 for(let i=16;i<30;i++){
  let value=SCHEDULE[i-16];
  if(i-2>=14)value+=i===16?(sigma1(words[i-2])^0x000b92c0)>>>0:sigma1(words[i-2]);
  if(i-7>=14)value+=words[i-7];
  if(i-15>=14)value+=i===29?(sigma0(words[i-15])^0x059c0b80)>>>0:sigma0(words[i-15]);
  words.push(value>>>0);
 }
 words.push((sigma1(words[28])+words[23]+sigma0(words[15])+words[14]+0xc9dc06a7-K[14])>>>0);
 expand(words,31);return rounds(STATE,words,14).map((v,i)=>(v+INITIAL[i])>>>0);
}
function digest(data){
 const length=57+data.length,bits=Buffer.alloc(8);bits.writeBigUInt64BE(BigInt(length)*8n);
 const padded=Buffer.concat([data.subarray(7),Buffer.from([128]),Buffer.alloc(((55-length)%64+64)%64),bits]);let state=initial(data.subarray(0,7));
 for(let offset=0;offset<padded.length;offset+=64){const words=Array.from({length:16},(_,i)=>padded.readUInt32BE(offset+i*4));expand(words);const working=rounds(state,words);state=state.map((v,i)=>(v+working[i])>>>0);}
 const result=Buffer.alloc(32);state.forEach((v,i)=>result.writeUInt32BE(v,i*4));return result;
}
function cs64(data,sha){
 const a=(sha.readUInt32LE(0)|1)>>>0,b=(sha.readUInt32LE(4)|1)>>>0,factors=[mul(a,0x82893933),mul(b,0x82893933)],terms=COEFFICIENTS.map(([c],i)=>mul(c,factors[i%2])),offsets=COEFFICIENTS.map(([,o])=>o);
 const padded=Buffer.alloc(Math.ceil((data.length+1)/8)*8);data.copy(padded,1);
 for(let i=0;i<padded.length/4;i++){
  const word=padded.readUInt32LE(i*4);let term=mul(word,i%2?b:a),offset=mul(rol16(word),i%2?0xc31713db:0xef0569fb);
  if(i===0){term+=mul(0xf2f90b1a,factors[0]);offset+=0x0b1a0000;}
  terms.push(term>>>0);offsets.push(offset>>>0);
 }
 let swapAcc=0,swapLast=0,state=0,acc=0;
 for(let i=0;i<terms.length;i+=2){
  const x=terms[i],y=terms[i+1];let q=mul(rol16((offsets[i]+x)>>>0),0x76f50f34);
  swapAcc+=(mul(rol16(q),0xc3efea97)+q)>>>0;
  q=mul(rol16((offsets[i+1]+y)>>>0),0x1881ce3c);swapLast=(mul(rol16(q),0x35bd1ec9)+q)>>>0;swapAcc=(swapAcc+swapLast)>>>0;
  state=(mul(state,a)+x)>>>0;
  for(const factor of[0xcf98b111,0x87085b9f,0x12ceb96d,0x257e1d83])state=mul(rol16(state),factor);
  acc+=state;let t=(mul(state,b)+y)>>>0;t=mul(rol16(t),0xa27416f5);t=mul(rol16(t),0xd38396ff);state=mul(rol16(mul(rol16(t),0x7c932b89)),0xbfa49f69);acc=(acc+state)>>>0;
 }
 const result=Buffer.alloc(8);result.writeUInt32LE((swapLast^state)>>>0,0);result.writeUInt32LE((swapAcc^acc)>>>0,4);return result;
}
export function edgeClientToken(now=Date.now()){
 if(!Number.isFinite(now)||now<0)throw Error('edge-clock');
 const seconds=Math.floor((now/1000+11644473600)/300)*300,data=Buffer.from((BigInt(seconds)*10000000n).toString()+EDGE_PUBLIC_CLIENT,'ascii'),sha=digest(data);
 return cs64(data,sha).toString('hex').toUpperCase()+'-'+sha.toString('hex').toUpperCase();
}
