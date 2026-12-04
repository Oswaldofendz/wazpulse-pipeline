import test from 'node:test';
import assert from 'node:assert/strict';
import {createPipeline} from '../src/pipeline.js';
import {createChannels} from '../src/channels.js';
import {createImages} from '../src/image-providers.js';
import {minimalUpdate} from '../src/domain.js';
import {visualBrief} from '../src/publication.js';
import {shareXRequest} from '../src/share-x.js';
import {shareTikTokRequest} from '../src/share-tiktok.js';
import {createStorage} from '../src/storage.js';
import {network,telegram,ServiceError} from '../src/io.js';
import {NOW,setup,callback,decodeUpload} from './helpers.js';
const JPEG='/9j/'+'A'.repeat(160),PNG=new Uint8Array([137,80,78,71,13,10,26,10,1,2,3]);
async function fixture(overrides={}) {
  const s=setup({MEDIA_ENABLED:'true',LEGACY_APPROVAL_ENABLED:'false',...overrides});
  const state={events:[],edits:[],keyboards:[],uploads:[],generated:0,rendered:[],instant:NOW,lose:false,loseDraft:false,failButtons:false,failEdits:false};
  const fetcher=async(url,options={})=>{
    options=await decodeUpload(options);
    state.events.push(url.split('/').at(-1));
    if(url.endsWith('/editMessageText')){state.edits.push(JSON.parse(options.body));if(state.failEdits)throw Error('edit response lost');return Response.json({ok:true,result:{message_id:100}});}
    if(url.endsWith('/editMessageReplyMarkup')){
      state.keyboards.push(JSON.parse(options.body));
      if(state.failButtons)throw Error('keyboard response lost');
      return Response.json({ok:true,result:{message_id:JSON.parse(options.body).message_id}});
    }
    if(url.endsWith('/sendMessage')&&state.loseDraft)throw Error('uncertain draft');
    if(url.endsWith('/sendMessage')&&state.loseControl&&JSON.parse(options.body).reply_parameters)throw Error('uncertain control');
    if(url.endsWith('/sendDocument')){
      state.uploads.push(options.body);
      if(state.rateLimited)return Response.json({ok:false,error_code:429,parameters:{retry_after:60}},{status:429});
      if(state.lose)throw Error('lost upload response');
      return Response.json({ok:true,result:{message_id:500+(state.messageOffset||0),document:{file_id:'cover'+(state.messageOffset||'')}}});
    }
    if(url.endsWith('/sendMediaGroup')){
      state.uploads.push(options.body);
      if(state.lose)throw Error('lost album response');
      return Response.json({ok:true,result:JSON.parse(options.body.get('media')).map((_,i)=>({message_id:501+i,document:{file_id:'slide-'+i}}))});
    }
    return s.fetcher(url,options);
  };
  const p=createPipeline(s.env,{fetcher,now:()=>state.instant});
  await p.tick();
  const story=s.db.native.prepare('SELECT * FROM stories').get();
  const channels=createChannels(s.env,{fetcher,now:()=>state.instant,
    generate:async()=>{state.generated++;return state.uniqueImages?JPEG+state.generated+'AAA':JPEG;},render:async(html,dims)=>{
      state.rendered.push({html,dims});
      if(state.onRender)await state.onRender();
      if(state.rendered.length===state.overflowAt)throw new ServiceError('layout-overflow');
      return PNG;
    }});
  const advance=async()=>{state.instant+=30_000;return channels.step();};
  return {...s,p,story,channels,channelState:state,advance,fetcher};
}
function job(s,p='x'){return s.db.native.prepare('SELECT * FROM channel_jobs WHERE platform=?').get(p);}

test('double-image callbacks are accepted only for X text variants',async()=>{const s=await fixture();for(const code of['x','q','h'])assert.ok(minimalUpdate(callback(s.story,{data:'pair'+code+':'+s.story.id})));for(const code of['t','i'])assert.equal(minimalUpdate(callback(s.story,{data:'pair'+code+':'+s.story.id})),null);});
test('operator previews reuse the pair and browser cooldown without sending or selecting a publication',async()=>{const s=await fixture();s.channelState.uniqueImages=true;await s.channels.pick(s.story.id,'x',s.story.message_id);const before=s.channelState.uploads.length;assert.equal((await s.channels.previewPair(s.story.id,0)).state,'preview');const wait=await s.channels.previewPair(s.story.id,1);assert.equal(wait.state,'browser-cooldown');assert.equal(wait.retryAt,s.channelState.instant+25000);assert.equal(s.channelState.rendered.length,1);s.channelState.instant+=30000;assert.equal((await s.channels.previewPair(s.story.id,1)).state,'preview');assert.equal(s.channelState.generated,2);assert.equal(s.channelState.uploads.length,before);assert.equal(job(s).state,'draft');assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM channel_assets').get().n,0);});
test('a double-image production step retains request headroom on the free worker plan',async()=>{const s=await fixture();s.channelState.uniqueImages=true;await s.channels.pick(s.story.id,'x',s.story.message_id);await s.channels.action('pairx',s.story.id,job(s).draft_message);let statements=0;const prepare=s.env.DB.prepare;s.env.DB.prepare=sql=>{statements++;return prepare(sql);};await s.advance();assert.ok(statements+s.channelState.generated+6<=50,'Statements plus generation and browser headroom: '+(statements+s.channelState.generated+6));});

test('X draft offers the existing cover and a double image for each text choice, including refreshed drafts',async()=>{
 const s=await fixture();await s.channels.pick(s.story.id,'x',s.story.message_id);const buttons=s.state.messages.at(-1).reply_markup.inline_keyboard.flat();assert.ok(buttons.some(b=>b.callback_data==='genx:'+s.story.id));assert.ok(buttons.some(b=>b.callback_data==='pairx:'+s.story.id));const before=s.state.messages.length;await s.channels.pick(s.story.id,'x',s.story.message_id);assert.equal(s.state.messages.length,before);assert.ok(s.channelState.edits.at(-1).reply_markup.inline_keyboard.flat().some(b=>b.callback_data==='pairx:'+s.story.id));assert.equal(s.channelState.generated,0);
});
test('two-image X delivery is a single album with a review control and a signed two-file sharing link',async()=>{
 const s=await fixture({WORKER_ORIGIN:'https://test.workers.dev',ADMIN_TOKEN:'test-internal-secret'});s.channelState.uniqueImages=true;await s.channels.pick(s.story.id,'x',s.story.message_id);const draft=job(s).draft_message;
 assert.equal(await s.channels.action('pairx',s.story.id,'wrong'),false);assert.equal(await s.channels.action('pairx',s.story.id,draft),true);await s.channels.action('genx',s.story.id,draft);assert.equal(JSON.parse(s.db.native.prepare('SELECT value FROM runtime WHERE key=?').get('channel_x_format:'+s.story.id).value).kind,'pair');
 assert.equal((await s.advance()).state,'rendered');assert.equal((await s.advance()).state,'rendered');assert.equal((await s.advance()).state,'review');assert.equal(s.channelState.generated,2);assert.equal(s.channelState.uploads.length,1);assert.equal(JSON.parse(s.channelState.uploads[0].get('media')).length,2);assert.ok(s.channelState.rendered.every(r=>r.dims.width===1080&&r.dims.height===1350&&r.html.includes('data-x-pair')));
 const control=JSON.parse(s.db.native.prepare('SELECT value FROM runtime WHERE key=?').get('channel_review_control:'+s.story.id+':x-pair').value);assert.equal(control.state,'sent');assert.equal(control.albumMessage,'502');assert.equal(await s.channels.action('okx',s.story.id,'999999'),false);assert.equal(await s.channels.action('okx',s.story.id,control.messageId),true);assert.equal(job(s).state,'approved');assert.equal(s.channelState.uploads.length,1);
 const buttons=s.channelState.edits.at(-1).reply_markup.inline_keyboard.flat();assert.ok(buttons.some(b=>b.url?.includes('.p.')));assert.equal(s.db.native.prepare("SELECT COUNT(*) AS n FROM channel_assets WHERE platform='x' AND png IS NULL AND length(file_id)>0").get().n,2);
});
test('a lost two-image album response is never retried as another upload or exposed for sharing',async()=>{
 const s=await fixture();s.channelState.uniqueImages=true;await s.channels.pick(s.story.id,'x',s.story.message_id);await s.channels.action('pairx',s.story.id,job(s).draft_message);await s.advance();await s.advance();s.channelState.lose=true;assert.equal((await s.advance()).state,'blocked');await s.advance();assert.equal(s.channelState.uploads.length,1);assert.equal(job(s).delivery,'uncertain');assert.equal(s.db.native.prepare("SELECT COUNT(*) AS n FROM channel_assets WHERE platform='x' AND file_id IS NOT NULL").get().n,0);await s.channels.action('okx',s.story.id,job(s).draft_message);assert.equal(job(s).state,'blocked');assert.equal(job(s).approved_at,null);
});
test('an uncertain double-image control never resends its confirmed album',async()=>{
 const s=await fixture();s.channelState.uniqueImages=true;await s.channels.pick(s.story.id,'x',s.story.message_id);await s.channels.action('pairx',s.story.id,job(s).draft_message);await s.advance();await s.advance();s.channelState.loseControl=true;await s.advance();const control=JSON.parse(s.db.native.prepare('SELECT value FROM runtime WHERE key=?').get('channel_review_control:'+s.story.id+':x-pair').value);assert.equal(control.state,'uncertain');await s.advance();assert.equal(s.channelState.uploads.length,1);assert.equal(job(s).state,'review');
});

test('a legacy quota notice is reconciled automatically without a manual reset or second delivery',async()=>{
 const s=await fixture();await s.channels.pick(s.story.id,'x',s.story.message_id);await s.channels.action('genx',s.story.id,job(s).draft_message);
 s.db.native.prepare("UPDATE channel_jobs SET error='quota-notice',lease_until=? WHERE platform='x'").run(NOW+86400000);
 const result=await s.channels.step();assert.notEqual(result.state,'idle');assert.equal(s.channelState.generated,1);assert.equal(s.channelState.uploads.length,0);
 assert.notEqual(job(s).error,'quota-notice');
  assert.ok(s.channelState.edits.some(e=>e.text.includes('Recuperando imágenes')));
});

test('each rendered mobile frame receives its own generated image, with no placeholder substitution',async()=>{
  const s=await fixture();s.channelState.uniqueImages=true;
  await s.channels.pick(s.story.id,'t',s.story.message_id);
  await s.channels.action('gent',s.story.id,job(s,'tiktok').draft_message);
  for(let i=0;i<3;i++)assert.equal((await s.advance()).state,'rendered');
  const images=s.channelState.rendered.map(r=>/data:image\/jpeg;base64,([^\"]+)/.exec(r.html)[1]);
  assert.deepEqual(images,[1,2,3].map(i=>JPEG+i+'AAA'));assert.equal(s.channelState.generated,3);
  assert.ok(s.channelState.rendered.every(r=>r.html.includes('Ilustración con IA')));
});

test('a changed scene edition pauses a partial album rather than mixing old and new images',async()=>{
  const s=await fixture();
  await s.channels.pick(s.story.id,'t',s.story.message_id);
  await s.channels.action('gent',s.story.id,job(s,'tiktok').draft_message);
  await s.advance();
  const key='channel_social_kit:'+s.story.id+':tiktok';
  const kit=JSON.parse(s.db.native.prepare('SELECT value FROM runtime WHERE key=?').get(key).value);
  kit.visualPlan.version='old-scene-edition';
  s.db.native.prepare('UPDATE runtime SET value=? WHERE key=?').run(JSON.stringify(kit),key);
  assert.equal((await s.advance()).state,'scene-edition-changed');
  assert.equal(job(s,'tiktok').state,'blocked');assert.equal(s.channelState.uploads.length,0);assert.equal(s.channelState.generated,3);
  assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM channel_assets').get().n,1);
});

test('a layout failure identifies the slide and keeps its full draft and saved illustration available',async()=>{
  const s=await fixture();
  await s.channels.pick(s.story.id,'t',s.story.message_id);
  const message=job(s,'tiktok').draft_message;
  await s.channels.action('gent',s.story.id,message);
  s.channelState.overflowAt=2;
  assert.equal((await s.advance()).state,'rendered');
  assert.equal((await s.advance()).state,'blocked');
  assert.equal(job(s,'tiktok').error,'layout-overflow');
  assert.equal(job(s,'tiktok').delivery,'sent');
  const edit=s.channelState.edits.at(-1);
  assert.equal(String(edit.message_id),message);
  assert.match(edit.text,/El texto no cabe en la lámina 2/);
  assert.equal(edit.reply_markup.inline_keyboard[0][0].callback_data,'infot:'+s.story.id);
  assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM carousel_images WHERE parent_id=? AND image=?').get(s.story.id,JPEG).n,3);
  assert.equal((await s.advance()).state,'idle');
  assert.equal(s.channelState.generated,3);
  assert.equal(s.channelState.uploads.length,0);
});

test('mobile news card is short, with three distinct platform buttons and no automatic attachments',async()=>{
  const s=await fixture(),m=s.state.messages[0];
  assert.ok(m.text.length<350);
  assert.doesNotMatch(m.text,/Relevancia|Lectura propuesta|Referencia|reasoning|6 láminas|Original:/);
  for(const code of ['x','i','t'])assert.ok(m.reply_markup.inline_keyboard.flat().some(b=>b.callback_data==='pick'+code+':'+s.story.id));
  await s.p.handleUpdate(callback(s.story,{data:'pickx:'+s.story.id}));
  assert.equal(s.state.messages.length,2);
  assert.match(s.state.messages[1].text,/280 caracteres ponderados/);
  assert.equal(s.channelState.uploads.length,0);
  assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM visual_jobs').get().n,0);
  assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM visual_budget').get().n,0);
});
test('platform callbacks are validated and bound to the owner and exact original/draft message',async()=>{
  const s=await fixture();
  for(const a of ['pickx','picki','pickt','genx','geni','gent','okx','oki','okt','cancelx','infoi'])assert.ok(minimalUpdate(callback(s.story,{data:a+':'+s.story.id})));
  assert.equal(minimalUpdate(callback(s.story,{data:'pickz:'+s.story.id})),null);
  await s.p.handleUpdate(callback(s.story,{data:'pickx:'+s.story.id,from:{id:999}}));
  assert.equal(job(s),undefined);
  assert.equal(await s.channels.pick(s.story.id,'x',999),false);
  await s.channels.pick(s.story.id,'x',s.story.message_id);
  assert.equal(await s.channels.action('genx',s.story.id,999),false);
  assert.equal(await s.channels.action('okx',s.story.id,job(s).draft_message),true);
  assert.equal(job(s).state,'draft');
});
test('X prepares just one PNG and keeps full tweet with weighted count; final approval does not resend it',async()=>{
  const s=await fixture();
  await s.channels.pick(s.story.id,'x',s.story.message_id);
  await s.channels.action('genx',s.story.id,job(s).draft_message);
  for(let i=0;i<4;i++)await s.advance();
  assert.equal(s.channelState.generated,1);
  assert.equal(s.channelState.rendered.length,1);
  assert.equal(s.channelState.uploads.length,1);
  assert.equal(job(s).state,'review');
  assert.match(s.channelState.uploads[0].get('caption'),/Un anuncio que merece contexto\./);
  const message=job(s).draft_message;
  await s.channels.action('okx',s.story.id,message);
  await s.channels.action('okx',s.story.id,message);
  assert.equal(job(s).state,'approved');
  assert.equal(s.channelState.uploads.length,1);
  assert.equal(s.state.messages.length,2);
  assert.ok(s.channelState.edits.at(-1).reply_markup.inline_keyboard[0][0].url.startsWith('https://twitter.com/intent/'));
  assert.equal((await s.advance()).state,'idle');
});

test('X approval and sharing buttons appear below the PNG and accept only the owner and that exact image',async()=>{
  const origin='https://fixture.workers.dev';
  const s=await fixture({WORKER_ORIGIN:origin,ADMIN_TOKEN:'test-only'});
  await s.channels.pick(s.story.id,'x',s.story.message_id);
  await s.channels.action('genx',s.story.id,job(s).draft_message);
  for(let i=0;i<4;i++)await s.advance();
  const asset=s.db.native.prepare("SELECT * FROM channel_assets WHERE platform='x' AND position=0").get();
  const controls=s.channelState.keyboards.at(-1);
  assert.equal(String(controls.message_id),asset.message_id);
  assert.equal(controls.reply_markup.inline_keyboard[0][0].text,'Aprobar y compartir en X');
  assert.equal(controls.reply_markup.inline_keyboard.flat().some(button=>button.url),false);
  const approval=callback(s.story,{data:'okx:'+s.story.id,message:{message_id:Number(asset.message_id),chat:{id:123}}});
  await s.p.handleUpdate({...approval,callback_query:{...approval.callback_query,from:{id:999}}});
  assert.equal(job(s).state,'review');
  assert.equal(await s.channels.action('okx',s.story.id,Number(asset.message_id)+1),false);
  await s.p.handleUpdate(approval);
  assert.equal(job(s).state,'approved');
  assert.equal(job(s).error,null);
  const image=s.channelState.keyboards.at(-1);
  const text=s.channelState.edits.at(-1);
  assert.equal(image.reply_markup.inline_keyboard[0][0].text,'Compartir en Twitter/X');
  assert.match(image.reply_markup.inline_keyboard[0][0].url,/^https:\/\/fixture\.workers\.dev\/share\/x#/);
  assert.deepEqual(image.reply_markup,text.reply_markup);
  assert.equal(s.channelState.uploads.length,1);
});

test('an interrupted X keyboard edit retries only the existing controls and stops after three failures',async()=>{
  const s=await fixture({WORKER_ORIGIN:'https://fixture.workers.dev',ADMIN_TOKEN:'test-only'});
  await s.channels.pick(s.story.id,'x',s.story.message_id);
  await s.channels.action('genx',s.story.id,job(s).draft_message);
  for(let i=0;i<4;i++)await s.advance();
  s.channelState.failButtons=true;
  await s.channels.action('okx',s.story.id,job(s).draft_message);
  assert.equal(job(s).state,'approved');
  assert.equal(job(s).error,'share-edit-pending:1');
  for(let i=0;i<2;i++){s.channelState.instant+=60_000;await s.channels.step();}
  assert.equal(job(s).error,'share-edit-failed');
  s.channelState.instant+=60_000;
  assert.equal((await s.channels.step()).state,'idle');
  assert.equal(s.channelState.uploads.length,1);
  assert.equal(s.channelState.generated,1);
  s.channelState.failButtons=false;
  assert.equal(await s.channels.refreshX(s.story.id),true);
  assert.equal(job(s).error,null);
});

test('Telegram unchanged text and keyboard edits are idempotent while other HTTP 400 errors remain failures',async()=>{
  const env={TELEGRAM_BOT_TOKEN:'test',TELEGRAM_CHAT_ID:'123'};
  const bot=telegram(env,network(async()=>Response.json({ok:false,error_code:400,description:'Bad Request: message is not modified'},{status:400})));
  assert.deepEqual(await bot.edit(5,'Copy',{}),{message_id:5});
  assert.deepEqual(await bot.buttons(5,{inline_keyboard:[]}),{message_id:5});
  const broken=telegram(env,network(async()=>Response.json({ok:false,error_code:400,description:'Bad Request: message to edit not found'},{status:400})));
  await assert.rejects(()=>broken.buttons(5,{inline_keyboard:[]}));
});
test('Instagram and TikTok reuse the same three generated scenes and use their own dimensions',async()=>{
  const s=await fixture({WORKER_ORIGIN:'https://fixture.workers.dev',ADMIN_TOKEN:'test-only'});
  for(const [code,platform,height] of [['i','instagram',1350],['t','tiktok',1920]]) {
    await s.channels.pick(s.story.id,code,s.story.message_id);
    await s.channels.action('gen'+code,s.story.id,job(s,platform).draft_message);
    for(let n=0;n<7;n++)await s.advance();
    assert.equal(job(s,platform).state,'review');
    const upload=s.channelState.uploads.at(-1);
    assert.equal(JSON.parse(upload.get('media')).length,3);
    assert.equal(upload.get('disable_notification'),'true');
    assert.deepEqual(s.channelState.rendered.at(-1).dims,{width:1080,height});
    assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM channel_assets WHERE platform=? AND png IS NOT NULL').get(platform).n,0);
  }
  assert.equal(s.channelState.generated,3);
  assert.equal(s.channelState.uploads.length,2);
  assert.equal(s.state.messages.length,4);
  await s.channels.action('okt',s.story.id,job(s,'tiktok').draft_message);
  const link=s.channelState.edits.at(-1).reply_markup.inline_keyboard[0][0];
  assert.equal(link.text,'Compartir en TikTok');
  assert.match(link.url,/^https:\/\/fixture\.workers\.dev\/share\/tiktok#/);
  assert.equal(s.channelState.uploads.length,2);
});
test('TikTok sharing controls recover by editing the same message and stop after three failures',async()=>{
  const s=await fixture({WORKER_ORIGIN:'https://fixture.workers.dev',ADMIN_TOKEN:'fixture-only'});
  await s.channels.pick(s.story.id,'t',s.story.message_id);
  s.db.native.exec("UPDATE channel_jobs SET state='approved',delivery='sent'");
  for(let n=0;n<3;n++)s.db.native.prepare("INSERT INTO channel_assets(story_id,platform,position,filename,file_id) VALUES(?,'tiktok',?,?,?)").run(s.story.id,n,'fixture-'+n+'.png','file-'+n);
  const count=s.state.messages.length;
  s.channelState.failEdits=true;
  assert.equal(await s.channels.refreshTikTok(s.story.id),false);
  assert.equal(job(s,'tiktok').error,'share-edit-pending:1');
  s.channelState.instant+=60_000;
  assert.equal((await s.channels.step()).state,'share-edit-pending');
  s.channelState.failEdits=false;s.channelState.instant+=60_000;
  assert.equal((await s.channels.step()).state,'approved');
  assert.equal(job(s,'tiktok').error,null);
  assert.equal(s.channelState.edits.at(-1).reply_markup.inline_keyboard[0][0].text,'Compartir en TikTok');
  s.channelState.failEdits=true;
  for(let i=0;i<3;i++)await s.channels.refreshTikTok(s.story.id);
  assert.equal(job(s,'tiktok').error,'share-edit-failed');
  s.channelState.instant+=60_000;assert.equal((await s.channels.step()).state,'idle');
  assert.equal(s.state.messages.length,count);assert.equal(s.channelState.uploads.length,0);
});
test('the chosen X variant is used for review, caption and the signed mobile share link',async()=>{
  const origin='https://fixture.workers.dev';
  const s=await fixture({WORKER_ORIGIN:origin,ADMIN_TOKEN:'test-only'});
  const editorial=JSON.parse(s.story.editorial);
  editorial.headline='El Nasdaq cae un 3% tras los resultados de Nvidia';
  editorial.tweet='La caída marca la sesión de las tecnológicas.';
  s.db.native.prepare('UPDATE stories SET editorial=? WHERE id=?').run(JSON.stringify(editorial),s.story.id);
  await s.p.handleUpdate(callback(s.story,{data:'pickx:'+s.story.id}));
  const draft=s.state.messages.at(-1);
  assert.match(draft.text,/Nvidia/);
  assert.ok(draft.reply_markup.inline_keyboard.flat().some(button=>button.callback_data==='genh:'+s.story.id));
  const message=Number(job(s).draft_message);
  const select=callback(s.story,{data:'genh:'+s.story.id,message:{message_id:message,chat:{id:123}}});
  assert.ok(minimalUpdate(select));
  await s.p.handleUpdate(select);
  await s.channels.action('genq',s.story.id,message);
  for(let i=0;i<4;i++) await s.advance();
  assert.match(s.channelState.uploads[0].get('caption'),/#Nasdaq/);
  assert.match(s.channelState.edits.at(-1).text,/#Nasdaq/);
  await s.channels.action('okx',s.story.id,message);
  const link=s.channelState.edits.at(-1).reply_markup.inline_keyboard[0][0].url;
  const [id,expires,kind,sig]=new URL(link).hash.slice(1).split('.');
  const data=await shareXRequest(new Request(origin+'/share/x/data',{method:'POST',
    body:JSON.stringify({id,expires:Number(expires),kind,sig})}),s.env,{now:()=>s.channelState.instant});
  assert.equal(data.status,200);
  const {text}=await data.json();
  assert.match(text,/El Nasdaq cae un 3% tras los resultados de Nvidia/);
  assert.match(text,/#Nasdaq$/);
  assert.ok(s.channelState.edits.at(-1).text.includes(text));
});
test('repeated platform selection and generation cannot duplicate drafts or images',async()=>{
  const s=await fixture();
  await Promise.all([s.channels.pick(s.story.id,'x',s.story.message_id),s.channels.pick(s.story.id,'x',s.story.message_id)]);
  const message=job(s).draft_message;
  await s.channels.action('genx',s.story.id,message);
  await s.channels.action('genx',s.story.id,message);
  assert.equal(s.state.messages.length,2);
  for(let n=0;n<6;n++)await s.advance();
  assert.equal(s.channelState.uploads.length,1);
});

test('new TikTok market kit is frozen independently of Instagram and legacy snapshots',async()=>{
  const s=await fixture(),e=JSON.parse(s.story.editorial);
  e.marketSnapshot={version:1,at:NOW,trigger:{symbol:'BTC-USD',period:'session',change:-5,direction:-1},rows:[
    {symbol:'BTC-USD',name:'Bitcoin',short:'BTC',price:65000,previous:68421,dayChange:-5,currency:'USD',at:NOW,series:[]}
  ]};
  s.db.native.prepare('UPDATE stories SET editorial=? WHERE id=?').run(JSON.stringify(e),s.story.id);
  await s.channels.pick(s.story.id,'t',s.story.message_id);
  await s.channels.pick(s.story.id,'i',s.story.message_id);
  const read=platform=>JSON.parse(s.db.native.prepare('SELECT value FROM runtime WHERE key=?').get('channel_social_kit:'+s.story.id+':'+platform).value);
  assert.equal(read('tiktok').presentation,'market-story-v2');
  assert.equal(read('tiktok').slides.length,3);
  assert.equal(read('instagram').slides.length,3);
  assert.equal(read('instagram').presentation,'market-story-v2');
  const unchanged=read('tiktok');
  assert.equal(await s.channels.refreshDraft(s.story.id,'instagram').then(r=>r.state),'draft');
  assert.deepEqual(read('tiktok'),unchanged);
});
test('ambiguous single and album uploads retain buffers and never automatically resend',async()=>{
  for(const code of ['x','i']){
    const s=await fixture(),platform=code==='x'?'x':'instagram';
    await s.channels.pick(s.story.id,code,s.story.message_id);
    await s.channels.action('gen'+code,s.story.id,job(s,platform).draft_message);
    s.channelState.lose=true;
    for(let n=0;n<8;n++)await s.advance();
    assert.equal(job(s,platform).state,'blocked');
    assert.equal(job(s,platform).delivery,'uncertain');
    assert.equal(s.channelState.uploads.length,1);
    assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM channel_assets WHERE png IS NOT NULL').get().n,code==='x'?1:3);
  }
});

test('owner can explicitly recover an ambiguous upload once, reusing the saved PNG without new generation',async()=>{
  const s=await fixture();
  await s.channels.pick(s.story.id,'x',s.story.message_id);
  const message=job(s).draft_message;
  await s.channels.action('genx',s.story.id,message);
  s.channelState.lose=true;
  for(let n=0;n<4;n++)await s.advance();
  assert.equal(job(s).delivery,'uncertain');
  assert.match(s.channelState.edits.at(-1).reply_markup.inline_keyboard[0][0].text,/puede duplicarse/);
  assert.equal(await s.channels.action('recoverx',s.story.id,999),false);
  await s.p.handleUpdate(callback(s.story,{data:'recoverx:'+s.story.id,from:{id:999},message:{message_id:Number(message),chat:{id:123}}}));
  assert.equal(job(s).state,'blocked');
  assert.equal(await s.channels.action('recoverx',s.story.id,message),true);
  assert.equal(await s.channels.action('recoverx',s.story.id,message),false);
  s.channelState.lose=false;
  await s.advance();
  assert.equal(job(s).state,'review');
  assert.equal(s.channelState.generated,1);
  assert.equal(s.channelState.rendered.length,1);
  assert.equal(s.channelState.uploads.length,2);
  const image=async form=>new Uint8Array(await form.get('document').arrayBuffer());
  assert.deepEqual(await image(s.channelState.uploads[0]),await image(s.channelState.uploads[1]));
});

test('explicit Telegram rate rejection waits, retries twice, then offers a manual retry without regenerating',async()=>{
  const s=await fixture();
  await s.channels.pick(s.story.id,'x',s.story.message_id);
  await s.channels.action('genx',s.story.id,job(s).draft_message);
  s.channelState.rateLimited=true;
  await s.advance();
  assert.equal((await s.advance()).state,'delivery-deferred');
  assert.equal(s.channelState.uploads.length,1);
  assert.equal((await s.advance()).state,'idle');
  assert.equal((await s.advance()).state,'delivery-deferred');
  assert.equal((await s.advance()).state,'idle');
  assert.equal((await s.advance()).state,'blocked');
  assert.equal(job(s).delivery,'sent');
  assert.equal(s.channelState.uploads.length,3);
  assert.match(s.channelState.edits.at(-1).reply_markup.inline_keyboard[0][0].text,/Reintentar archivo guardado/);
  assert.equal(s.channelState.generated,1);
  assert.equal(s.channelState.rendered.length,1);
});
test('lost draft response and retired generic approve buttons do not trigger the old bundle',async()=>{
  const s=await fixture();
  await s.p.handleUpdate(callback(s.story));
  assert.equal(s.channelState.edits.length,1);
  assert.equal(s.channelState.uploads.length,0);
  s.channelState.loseDraft=true;
  await s.channels.pick(s.story.id,'x',s.story.message_id);
  await s.channels.pick(s.story.id,'x',s.story.message_id);
  assert.equal(job(s).error,'draft-uncertain');
  assert.equal((await s.advance()).state,'idle');
});
test('cancel and pause do not generate or send unrelated formats',async()=>{
  const s=await fixture();
  await s.channels.pick(s.story.id,'x',s.story.message_id);
  await s.channels.action('cancelx',s.story.id,job(s).draft_message);
  await s.channels.action('genx',s.story.id,job(s).draft_message);
  assert.equal((await s.advance()).state,'idle');
  s.env.MEDIA_ENABLED='false';
  assert.equal((await s.advance()).state,'disabled');
  assert.equal(s.channelState.generated,0);
});

test('discarding an X pair reopens a fresh draft and can create one cover without stale images or controls',async()=>{
 const s=await fixture();s.channelState.uniqueImages=true;await s.channels.pick(s.story.id,'x',s.story.message_id);await s.channels.action('pairx',s.story.id,job(s).draft_message);await s.advance();await s.advance();await s.advance();
 const oldDraft=job(s).draft_message,oldControl=JSON.parse(s.db.native.prepare('SELECT value FROM runtime WHERE key=?').get('channel_review_control:'+s.story.id+':x-pair').value);
 await s.channels.action('cancelx',s.story.id,oldControl.messageId);assert.equal(job(s).state,'rejected');
 await s.channels.pick(s.story.id,'x',s.story.message_id);assert.equal(job(s).state,'draft');assert.notEqual(job(s).draft_message,oldDraft);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM channel_assets').get().n,0);assert.equal(await s.channels.action('okx',s.story.id,oldControl.messageId),false);
 const archived=JSON.parse(s.db.native.prepare('SELECT value FROM runtime WHERE key=?').get('channel_x_archive:'+s.story.id+':0').value);assert.equal(archived.assets.length,2);
 s.channelState.messageOffset=1000;await s.channels.action('genx',s.story.id,job(s).draft_message);await s.advance();await s.advance();assert.equal(job(s).state,'review');assert.equal(s.channelState.generated,3);assert.equal(s.channelState.uploads.length,2);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM channel_assets').get().n,1);assert.equal(s.db.native.prepare('SELECT message_id FROM channel_assets').get().message_id,'1500');
});

test('explicitly regenerating a rejected cover spends one new image request while an approved cover is preserved',async()=>{
 const s=await fixture();s.channelState.uniqueImages=true;await s.channels.pick(s.story.id,'x',s.story.message_id);await s.channels.action('genx',s.story.id,job(s).draft_message);await s.advance();await s.advance();const oldDraft=job(s).draft_message;
 await s.channels.action('cancelx',s.story.id,oldDraft);await s.channels.pick(s.story.id,'x',s.story.message_id);s.channelState.messageOffset=1000;assert.equal(await s.channels.action('okx',s.story.id,'500'),false);await s.channels.action('genx',s.story.id,job(s).draft_message);await s.advance();await s.advance();assert.equal(s.channelState.generated,2);assert.equal(job(s).state,'review');
 await s.channels.action('okx',s.story.id,job(s).draft_message);const approved=job(s),assets=s.db.native.prepare('SELECT * FROM channel_assets').all();await s.channels.pick(s.story.id,'x',s.story.message_id);assert.equal(job(s).state,'approved');assert.equal(job(s).draft_message,approved.draft_message);assert.deepEqual(s.db.native.prepare('SELECT * FROM channel_assets').all(),assets);assert.equal(s.channelState.generated,2);
});

test('cancelling while a frame renders cannot resurrect the rejected job or send its file',async()=>{
 const s=await fixture();s.channelState.uniqueImages=true;await s.channels.pick(s.story.id,'x',s.story.message_id);await s.channels.action('genx',s.story.id,job(s).draft_message);
 s.channelState.onRender=async()=>{s.channelState.onRender=null;await s.channels.action('cancelx',s.story.id,job(s).draft_message);};assert.equal((await s.advance()).state,'cancelled');assert.equal(job(s).state,'rejected');assert.equal(s.channelState.uploads.length,0);assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM channel_assets').get().n,0);
 await s.channels.pick(s.story.id,'x',s.story.message_id);assert.equal(job(s).state,'draft');assert.equal(s.channelState.generated,1);
});
test('new channel retention waits for all requested formats and protects ambiguous deliveries',async()=>{
  const s=await fixture();
  await s.channels.pick(s.story.id,'x',s.story.message_id);
  await s.channels.action('genx',s.story.id,job(s).draft_message);
  for(let n=0;n<3;n++)await s.advance();
  const storage=createStorage(s.env,{now:()=>s.channelState.instant,fetcher:s.fetcher});
  await storage.cleanup();
  s.channelState.instant+=31*86_400_000;
  await s.channels.pick(s.story.id,'i',s.story.message_id);
  assert.equal((await storage.cleanup()).releasedChannelBackgrounds,0);
  s.db.native.prepare("UPDATE channel_jobs SET state='review',delivery='uncertain' WHERE platform='instagram'").run();
  assert.equal((await storage.cleanup()).releasedChannelBackgrounds,0);
  s.db.native.prepare("DELETE FROM channel_jobs WHERE platform='instagram'").run();
  assert.equal((await storage.cleanup()).releasedChannelBackgrounds,1);
  assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM channel_assets WHERE file_id IS NOT NULL').get().n,1);
});

async function imageFixture(overrides={}) {
  const s=await fixture({DAILY_VISUAL_LIMIT:'0',HORDE_ENABLED:'true',DAILY_HORDE_LIMIT:'2',...overrides});
  const story={...s.story,editorial:JSON.parse(s.story.editorial)};
  const state={calls:[],done:false,lose:false,instant:NOW};
  const fetcher=async(url,options)=>{
    state.calls.push({url,options});
    if(url.endsWith('/generate/async')){
      if(state.lose)throw Error('lost response');
      return Response.json({id:'12345678-1234-1234-1234-123456789abc'});
    }
    if(url.includes('/generate/check/'))return Response.json({done:state.done,is_possible:true});
    if(url.includes('/generate/status/'))return Response.json({generations:[{img:JPEG,censored:false}]});
    throw Error('unexpected provider');
  };
  const images=createImages(s.env,{fetcher,now:()=>state.instant,generate:async()=>{throw Error('must not use cloudflare');}});
  return {...s,story,providerState:state,images,brief:visualBrief(story)};
}
test('Cloudflare cap opens the free Horde queue once, polls across ticks and persists the same result',async()=>{
  const s=await imageFixture();
  assert.equal((await s.images.next(s.story.id,s.brief)).state,'pending');
  assert.equal((await s.images.next(s.story.id,s.brief)).state,'pending');
  s.providerState.done=true;
  assert.equal((await s.images.next(s.story.id,s.brief)).provider,'horde');
  assert.equal((await s.images.next(s.story.id,s.brief)).image,JPEG);
  assert.equal(s.providerState.calls.filter(c=>c.url.endsWith('/generate/async')).length,1);
  const body=JSON.parse(s.providerState.calls[0].options.body);
  assert.equal(body.params.n,1);assert.equal(body.nsfw,false);assert.equal(body.r2,false);
});
test('Cloudflare is first for news artwork and both quota errors and outages open the backup chain',async()=>{
  for(const failure of [null,Object.assign(Error('429 quota'),{status:429}),Error('service unavailable')]) {
    const s=await imageFixture({DAILY_VISUAL_LIMIT:'3'});
    let calls=0,backups=0;
    const image=createImages(s.env,{fetcher:async url=>{backups++;assert.ok(url.endsWith('/generate/async'));return Response.json({id:'12345678-1234-1234-1234-123456789abc'});},now:()=>NOW,generate:async()=>{calls++;if(failure)throw failure;return JPEG;}});
    assert.equal((await image.next(s.story.id,s.brief)).state,failure?'pending':'ready');
    assert.equal(calls,1);
    assert.equal(backups,failure?1:0);
  }
});
test('lost Horde submission is never repeated; attempts include failures',async()=>{
  const s=await imageFixture();s.providerState.lose=true;
  assert.equal((await s.images.next(s.story.id,s.brief)).state,'daily-limit');
  assert.equal((await s.images.next(s.story.id,s.brief)).state,'daily-limit');
  assert.equal(s.providerState.calls.length,1);
  assert.equal(s.db.native.prepare('SELECT used FROM image_provider_budget').get().used,1);
});
test('Horde is opt-in, has its own hard daily cap, and times out instead of making another request',async()=>{
  for(const overrides of [{HORDE_ENABLED:'false'},{DAILY_HORDE_LIMIT:'0'}]){
    const s=await imageFixture(overrides);
    assert.equal((await s.images.next(s.story.id,s.brief)).state,'daily-limit');
    assert.equal(s.providerState.calls.length,0);
  }
  const s=await imageFixture();
  await s.images.next(s.story.id,s.brief);
  s.providerState.instant+=46*60_000;
  assert.equal((await s.images.next(s.story.id,s.brief)).state,'daily-limit');
  assert.equal(s.providerState.calls.filter(c=>c.url.endsWith('/generate/async')).length,1);
});

test('crypto stories cannot consume Horde quota or submit prompts to that provider',async()=>{
  const s=await imageFixture();
  const brief={...s.brief,sourceTitle:'Binance resumes crypto withdrawals'};
  const result=await s.images.next(s.story.id,brief);
  assert.equal(result.state,'daily-limit');assert.equal(result.reason,'horde-subject-restricted');
  assert.equal(s.providerState.calls.length,0);
  assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM image_provider_budget').get().n,0);
});
test('the Trump/Vance design uses verified portraits with zero AI attempts, even at the cap',async()=>{
  const s=await imageFixture();
  const brief=visualBrief({...s.story,title:'Vance criticizes Trump over Iran war'});
  const result=await s.images.next(s.story.id,brief);
  assert.equal(result.state,'ready');
  assert.equal(result.provider,'official-portraits');
  assert.equal(s.providerState.calls.length,0);
  assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM visual_budget').get().n,0);
  assert.equal(result.brief.mediaCredits.author,'Daniel Torok');
});
test('failed review edit retries only the existing message, never the confirmed image upload',async()=>{
  const s=await fixture();let fail=true;
  const channels=createChannels(s.env,{now:()=>s.channelState.instant,generate:async()=>JPEG,render:async()=>PNG,
    fetcher:async(url,options)=>{
      if(url.endsWith('/editMessageText')&&fail)throw Error('edit response lost');
      return s.fetcher(url,options);
    }});
  await channels.pick(s.story.id,'x',s.story.message_id);
  await channels.action('genx',s.story.id,job(s).draft_message);
  for(let n=0;n<3;n++){s.channelState.instant+=30_000;await channels.step();}
  assert.equal(job(s).state,'review');
  assert.equal(job(s).error,'review-edit-pending');
  assert.equal(s.channelState.uploads.length,1);
  fail=false;
  assert.equal((await channels.step()).state,'review');
  assert.equal(job(s).error,null);
  assert.equal(s.channelState.uploads.length,1);
});

async function readyTikTok(){
  const s=await fixture({WORKER_ORIGIN:'https://fixture.workers.dev',ADMIN_TOKEN:'fixture-only'});
  await s.channels.pick(s.story.id,'t',s.story.message_id);
  await s.channels.action('gent',s.story.id,job(s,'tiktok').draft_message);
  for(let n=0;n<7;n++)await s.advance();
  return s;
}
const readControl=s=>JSON.parse(s.db.native.prepare('SELECT value FROM runtime WHERE key=?').get('channel_review_control:'+s.story.id+':tiktok').value);

test('TikTok puts one silent approval reply after the complete album and sharing uses those exact frozen images',async()=>{
  const s=await readyTikTok(),control=readControl(s),message=s.state.messages.at(-1);
  assert.equal(job(s,'tiktok').state,'review');
  assert.equal(control.state,'sent');assert.equal(message.disable_notification,true);
  assert.equal(message.reply_parameters.message_id,503);
  assert.equal(s.channelState.events.lastIndexOf('sendMessage')>s.channelState.events.lastIndexOf('sendMediaGroup'),true);
  assert.equal(message.reply_markup.inline_keyboard[0][0].text,'Aprobar y compartir en TikTok');
  assert.equal(message.reply_markup.inline_keyboard.flat().some(button=>button.url),false);
  assert.equal(await s.channels.action('okt',s.story.id,'99999'),false);
  assert.equal(await s.channels.action('gent',s.story.id,control.messageId),false);
  await s.p.handleUpdate(callback(s.story,{data:'okt:'+s.story.id,from:{id:999},message:{message_id:Number(control.messageId),chat:{id:123}}}));
  assert.equal(job(s,'tiktok').state,'review');
  await s.p.handleUpdate(callback(s.story,{data:'okt:'+s.story.id,message:{message_id:Number(control.messageId),chat:{id:123}}}));
  assert.equal(job(s,'tiktok').state,'approved');
  const edit=s.channelState.edits.at(-1);assert.equal(String(edit.message_id),control.messageId);
  const link=edit.reply_markup.inline_keyboard[0][0];assert.equal(link.text,'Compartir en TikTok');
  const [id,expires,sig]=new URL(link.url).hash.slice(1).split('.');
  const response=await shareTikTokRequest(new Request('https://fixture.workers.dev/share/tiktok/data',{method:'POST',body:JSON.stringify({id,expires:Number(expires),sig})}),s.env,{now:()=>s.channelState.instant});
  assert.equal(response.status,200);assert.equal((await response.json()).filenames.length,3);
  assert.equal(s.channelState.uploads.length,1);assert.equal(s.state.messages.length,3);
  await s.channels.action('okt',s.story.id,control.messageId);
  assert.equal(readControl(s).messageId,control.messageId);assert.equal(s.state.messages.length,3);
  assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM tiktok_uploads').get().n,0);
});

test('TikTok repairs an older review without approving it, regenerating images or duplicating its control',async()=>{
  const s=await readyTikTok(),first=readControl(s),count=s.state.messages.length;
  const repaired=await s.channels.refreshReview(s.story.id,'tiktok');
  assert.deepEqual(repaired,{state:'review',updated:true,messageId:first.messageId});
  assert.equal(s.state.messages.length,count);assert.equal(job(s,'tiktok').state,'review');
  assert.equal(s.channelState.uploads.length,1);assert.equal(s.channelState.generated,3);
  assert.equal((await s.channels.refreshReview(s.story.id,'x')).updated,false);
  s.db.native.prepare('DELETE FROM runtime WHERE key=?').run('channel_review_control:'+s.story.id+':tiktok');
  const legacy=await s.channels.refreshReview(s.story.id,'tiktok');
  assert.equal(legacy.updated,true);assert.notEqual(legacy.messageId,first.messageId);
  assert.equal(s.state.messages.length,count+1);assert.equal(s.channelState.uploads.length,1);
});

test('ambiguous TikTok control delivery keeps the album and never automatically sends another control',async()=>{
  const s=await fixture({WORKER_ORIGIN:'https://fixture.workers.dev',ADMIN_TOKEN:'fixture-only'});
  await s.channels.pick(s.story.id,'t',s.story.message_id);
  await s.channels.action('gent',s.story.id,job(s,'tiktok').draft_message);s.channelState.loseControl=true;
  for(let n=0;n<7;n++)await s.advance();
  assert.equal(job(s,'tiktok').state,'review');assert.equal(job(s,'tiktok').delivery,'sent');
  assert.equal(job(s,'tiktok').error,'review-control-unconfirmed');assert.equal(readControl(s).state,'uncertain');
  const attempts=s.channelState.events.filter(method=>method==='sendMessage').length;
  for(let n=0;n<3;n++)assert.equal((await s.channels.refreshReview(s.story.id,'tiktok')).updated,false);
  assert.equal(s.channelState.events.filter(method=>method==='sendMessage').length,attempts);
  assert.equal(s.channelState.uploads.length,1);assert.equal((await s.advance()).state,'idle');
  assert.equal(s.channelState.edits.at(-1).reply_markup.inline_keyboard[0][0].text,'Aprobar y compartir en TikTok');
});

test('TikTok control edits retry in place and discard removes the visible approval button',async()=>{
  const s=await readyTikTok(),control=readControl(s),count=s.state.messages.length;
  s.channelState.failEdits=true;assert.equal((await s.channels.refreshReview(s.story.id,'tiktok')).updated,false);
  assert.equal(job(s,'tiktok').error,'review-edit-pending');
  s.channelState.failEdits=false;assert.equal((await s.advance()).state,'review');
  assert.equal(job(s,'tiktok').error,null);assert.equal(s.state.messages.length,count);
  assert.equal(s.channelState.uploads.length,1);
  await s.channels.action('cancelt',s.story.id,control.messageId);
  assert.equal(job(s,'tiktok').state,'rejected');
  assert.equal(String(s.channelState.edits.at(-1).message_id),control.messageId);
  assert.deepEqual(s.channelState.edits.at(-1).reply_markup.inline_keyboard,[]);
  assert.equal(await s.channels.action('okt',s.story.id,control.messageId),false);
});

test('TikTok controls cannot authorize a changed album or appear before delivery confirmation',async()=>{
  const s=await readyTikTok(),control=readControl(s);
  s.db.native.prepare("UPDATE channel_assets SET message_id='99999' WHERE platform='tiktok' AND position=2").run();
  assert.equal(await s.channels.action('okt',s.story.id,control.messageId),false);
  assert.equal(job(s,'tiktok').state,'review');
  s.db.native.prepare("UPDATE channel_jobs SET delivery='uncertain' WHERE platform='tiktok'").run();
  assert.equal((await s.channels.refreshReview(s.story.id,'tiktok')).updated,false);
  assert.equal(await s.channels.action('okt',s.story.id,control.messageId),false);
});

test('repeated clicks on a queued job show saved progress without generating or spamming',async()=>{const s=await fixture();await s.channels.pick(s.story.id,'x',s.story.message_id);await s.channels.action('pairx',s.story.id,job(s).draft_message);s.db.native.prepare("UPDATE channel_jobs SET error='image-wait:provider-unavailable:1/2'").run();const before=s.state.messages.length;await s.channels.pick(s.story.id,'x',s.story.message_id);assert.equal(s.state.messages.length,before+1);assert.match(s.state.messages.at(-1).text,/1\/2/);await s.channels.pick(s.story.id,'x',s.story.message_id);assert.equal(s.state.messages.length,before+1);assert.equal(s.channelState.generated,0);});
test('a correction creates a new revision and cannot overwrite approved or uncertain media',async()=>{const s=await fixture();s.channelState.uniqueImages=true;await s.channels.pick(s.story.id,'x',s.story.message_id);const prior=job(s).draft_message;assert.equal((await s.channels.repairX(s.story.id)).state,'queued');assert.notEqual(job(s).draft_message,prior);assert.equal(s.db.native.prepare('SELECT value FROM runtime WHERE key=?').get('channel_x_revision:'+s.story.id).value,'1');s.db.native.prepare("UPDATE channel_jobs SET state='approved',approved_at=?").run(NOW);assert.equal((await s.channels.repairX(s.story.id)).state,'not-repairable');});

test('an approval arriving during correction cannot lose assets or be reopened',async()=>{const s=await fixture();await s.channels.pick(s.story.id,'x',s.story.message_id);s.db.native.prepare("UPDATE channel_jobs SET state='review'").run();s.db.native.prepare("INSERT INTO channel_assets(story_id,platform,position,filename,file_id,message_id) VALUES(?,'x',0,'kept.jpg','kept-file','321')").run(s.story.id);const batch=s.env.DB.batch;s.env.DB.batch=async statements=>{s.env.DB.batch=batch;s.db.native.prepare("UPDATE channel_jobs SET state='approved',approved_at=?").run(NOW);return batch(statements);};assert.equal((await s.channels.repairX(s.story.id)).state,'not-repairable');assert.equal(job(s).state,'approved');assert.equal(s.db.native.prepare('SELECT file_id FROM channel_assets').get().file_id,'kept-file');assert.equal(s.db.native.prepare('SELECT COUNT(*) AS n FROM runtime WHERE key=?').get('channel_x_revision:'+s.story.id).n,0);});
