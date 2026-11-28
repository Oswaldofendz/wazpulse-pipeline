import{spawnSync}from'node:child_process';
import{loadManagedSecrets}from'./managed-secrets.mjs';
const{HF_SPACES_TOKEN}=loadManagedSecrets();
if(!HF_SPACES_TOKEN)throw Error('Falta conectar la cuenta de Hugging Face.');
const result=spawnSync(process.execPath,['node_modules/wrangler/bin/wrangler.js','secret','put','HF_SPACES_TOKEN','--config','wrangler.local.jsonc'],{input:HF_SPACES_TOKEN,encoding:'utf8',windowsHide:true,env:{...process.env,WRANGLER_SEND_METRICS:'false'}});
if(result.status!==0)throw Error('Cloudflare no confirmó el secreto.');
console.log('Conexión guardada en Cloudflare y protegida por Windows. Clave no mostrada.');
