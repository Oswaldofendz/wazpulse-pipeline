import test from 'node:test';
import assert from 'node:assert/strict';
import twitterText from 'twitter-text';
import {xNewsPrefix,newswireXCopy,withoutSourceFooter} from '../src/x-newswire.js';
import {NOW} from './helpers.js';
const base={title:'Bitcoin network changes',snippet:'',priority:90,published_at:NOW-60000};
test('newswire labels distinguish a fresh fact, update, opinion and old context',()=>{
 assert.equal(xNewsPrefix(base,{now:NOW}),'🚨 JUST IN: ');
 assert.equal(xNewsPrefix({...base,title:'Bitcoin could fall next year'},{now:NOW}),'⚡ INSIGHT: ');
 assert.equal(xNewsPrefix({...base,title:'Binance updates its security policy'},{now:NOW}),'🔥 UPDATE: ');
 assert.equal(xNewsPrefix({...base,published_at:NOW-172800000},{now:NOW}),'⚡ CONTEXT: ');
 assert.equal(xNewsPrefix({...base,title:'China revises Bitcoin rules'},{now:NOW}),'🇨🇳 UPDATE: ');
});
test('an appended source footer disappears while factual attribution and figures remain',()=>{
 const body='Según la presidenta de Tesla, no hay acuerdo con SpaceX. Fuente: CNBC.';
 assert.equal(withoutSourceFooter(body),'Según la presidenta de Tesla, no hay acuerdo con SpaceX.');
 const copy=newswireXCopy(base,'Bitcoin cae un 10%. Fuente: CNBC.',{now:NOW});
 assert.match(copy,/10%/);assert.doesNotMatch(copy,/Fuente:/);assert.ok(twitterText.parseTweet(copy).valid);
 assert.equal(newswireXCopy(base,copy,{now:NOW}),copy);
});
test('overlong copy keeps complete sentences within the weighted X limit',()=>{
 const copy=newswireXCopy(base,'Bitcoin cae un 10%. '+('Detalles documentados sobre la noticia. '.repeat(15)),{now:NOW});
 assert.ok(twitterText.parseTweet(copy).valid);assert.ok(copy.endsWith('.'));assert.match(copy,/10%/);
 assert.equal(newswireXCopy({...base,editorial:{headline:'Bitcoin cambia su política'}},'Una '+('explicación '.repeat(80)),{now:NOW}),'🚨 JUST IN: Bitcoin cambia su política');
});
