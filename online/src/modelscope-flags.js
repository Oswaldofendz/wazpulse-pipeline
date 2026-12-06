// Activation is separate from storing a token: the account's free allowance
// and the exact selected models must be checked before production is enabled.
export function modelscopeEnabled(env,kind){
 return env.MODELSCOPE_ENABLED==='true'&&env.MODELSCOPE_FREE_VERIFIED==='true'&&Boolean(env.MODELSCOPE_TOKEN)&&/^[\w.-]+\/[\w.-]{1,100}$/.test(env[kind==='image'?'MODELSCOPE_IMAGE_MODEL':'MODELSCOPE_VIDEO_MODEL']||'');
}
