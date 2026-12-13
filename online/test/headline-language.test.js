import test from 'node:test';
import assert from 'node:assert/strict';
import {newsSpanish} from '../src/headline-language.js';
import {translateFastHeadline,validTranslation} from '../src/fast-editorial.js';
import {database,NOW} from './helpers.js';
import {store} from '../src/store.js';

test('literal finance repairs require the matching source expression and preserve amounts',()=>{
  assert.equal(newsSpanish('USD1 moves $28 million from hacker wallet','USD1 mueve $28 millones del bolso del atacante.'),'USD1 mueve $28 millones de la cartera digital del atacante.');
  for(const action of ['lawsuit','suit','suing'])assert.equal(newsSpanish('Lawyer weighs '+action+' against tariffs','Una abogada pesa demanda contra los aranceles.'),'Una abogada estudia presentar una demanda contra los aranceles.');
  assert.equal(newsSpanish('Chip names continue recovery','Los nombres de los chips continúan su recuperación.'),'Las empresas de semiconductores continúan su recuperación.');
  assert.equal(newsSpanish('Live updates: Bitcoin nears $60,000','Actualizaciones en tiempo real: Bitcoin ronda los $60,000.'),'Bitcoin ronda los $60,000.');
  assert.equal(newsSpanish('Luxury bag maker reports earnings','El fabricante de bolsos presenta resultados.'),'El fabricante de bolsos presenta resultados.');
  assert.equal(newsSpanish('Updates to live broadcasts','Actualizaciones en tiempo real: nuevas emisiones.'),'Actualizaciones en tiempo real: nuevas emisiones.');
  assert.equal(newsSpanish('Bitcoin Core developers promise quantum fix proposals','Los desarrolladores de Bitcoin Core prometen propuestas de solución para el quantum.'),'Los desarrolladores de Bitcoin Core prometen propuestas de seguridad poscuántica.');
});

test('the translation keeps one budgeted call and rejects altered figures after language repair',async()=>{
  const db=store(database());let calls=0;
  const env={AI:{async run(){calls++;return{response:'El administrador mueve $28 millones del bolso del atacante.'};}}};
  const translated=await translateFastHeadline(env,db,'Administrator moves $28 million from attacker wallet',NOW);
  assert.equal(translated,'El administrador mueve $28 millones de la cartera digital del atacante.');
  env.AI.run=async()=>{calls++;return{response:'El administrador mueve $29 millones del bolso del atacante.'};};
  assert.equal(await translateFastHeadline(env,db,'Administrator moves $28 million from attacker wallet',NOW),translated);
  assert.equal(validTranslation('Administrator moves $28 million from attacker wallet','El administrador mueve $29 millones de la cartera digital del atacante.'),null);
  assert.equal(calls,1);assert.equal((await db.first('SELECT used FROM daily_budget')).used,1);
});
test('a fluent translation with the same figures cannot silently replace a named company',async()=>{const db=store(database()),env={AI:{run:async()=>({response:'Tesla anuncia una nueva misión con Elon Musk'})}};assert.equal(await translateFastHeadline(env,db,'SpaceX announces a new mission with Elon Musk',NOW,{fetcher:async()=>new Response('',{status:503})}),null);env.AI.run=async()=>({response:'SpaceX anuncia una nueva misión con Elon Musk'});assert.equal(await translateFastHeadline(env,db,'SpaceX announces a new mission with Elon Musk',NOW+300001,{fetcher:async()=>new Response('',{status:503})}),'SpaceX anuncia una nueva misión con Elon Musk');});
