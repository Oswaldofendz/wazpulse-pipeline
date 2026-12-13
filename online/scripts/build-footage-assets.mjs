import{mkdirSync,readFileSync,writeFileSync,existsSync}from'node:fs';
import{createHash}from'node:crypto';
import{chromium}from'playwright-core';
import{resourceFootage}from'../assets/resource-footage.js';
import{encodeResourceClip}from'../src/resource-clips.js';
import{VIDEO_LIBRARIES}from'../src/video-render.js';
const dir='public/footage',hash=x=>createHash('sha256').update(x).digest('hex');mkdirSync(dir,{recursive:true});
const manifest=existsSync(dir+'/manifest.json')?JSON.parse(readFileSync(dir+'/manifest.json')):{version:'licensed-footage-assets-v1',resources:{}};
const executablePath=process.env.CHROME_PATH||(process.platform==='win32'?'C:/Program Files/Google/Chrome/Application/chrome.exe':'/usr/bin/google-chrome');
const browser=await chromium.launch({executablePath,headless:true});let failures=0;
try{for(const[key,asset]of Object.entries(resourceFootage)){
 const fingerprint=hash(JSON.stringify({version:'resource-720-v1',asset})),path='/footage/'+key+'-'+fingerprint.slice(0,12)+'.mp4',old=manifest.resources[key];
 if(old?.fingerprint===fingerprint&&existsSync('public'+old.path)&&hash(readFileSync('public'+old.path))===old.sha256){console.log(JSON.stringify({key,state:'unchanged'}));continue;}
 const page=await browser.newPage();try{
  const origin='https://wacapital-resource.invalid/';await page.route('**/*',r=>{const u=r.request().url();if(u===origin)return r.fulfill({contentType:'text/html',body:'<!doctype html>'});return u===asset.url||u===VIDEO_LIBRARIES[0]||u.startsWith('blob:')?r.continue():r.abort();});
  await page.goto(origin);await page.evaluate(async url=>{globalThis.Mediabunny=await import(url)},VIDEO_LIBRARIES[0]);
  const result=await page.evaluate(encodeResourceClip,asset),bytes=Buffer.from(result.base64,'base64');writeFileSync('public'+path,bytes);
  manifest.resources[key]={path,fingerprint,sha256:hash(bytes),bytes:bytes.length,originalFrames:result.originalFrames,duration:asset.duration,source:asset.page,author:asset.author,license:asset.license,licenseUrl:asset.licenseUrl};
  writeFileSync(dir+'/manifest.json',JSON.stringify(manifest,null,2));console.log(JSON.stringify({key,state:'prepared',bytes:bytes.length}));
 }catch(e){failures++;console.log(JSON.stringify({key,state:'unavailable',reason:String(e.message).slice(0,150)}));}finally{await page.close();}
}}finally{await browser.close();}
writeFileSync(dir+'/manifest.json',JSON.stringify(manifest,null,2));console.log(JSON.stringify({prepared:Object.keys(manifest.resources).length,failures}));if(failures)process.exitCode=1;
